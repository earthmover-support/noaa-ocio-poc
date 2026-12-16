"""End-to-end codec test: local Icechunk repo, virtual refs into one MOV, read via zarr.

Compares frames read through zarr with frames decoded directly from the MOV with
PyAV (container demux + seek), using the same YUV->RGB conversion on both sides.
"""

import json
import shutil
import sys
import time

import av
import icechunk as ic
import numpy as np
import zarr

from h264_zarr import H264Codec, yuv420_planes, yuv420_to_rgb_bt601_limited

FILE_IDX = int(sys.argv[1]) if len(sys.argv) > 1 else 0
zarr.config.set({"array.rectilinear_chunks": True})

layout = json.load(open("layout.json"))
r = layout[FILE_IDX]
url = f"gs://nmfs_odp_afsc/{r['path']}"
https = f"https://storage.googleapis.com/nmfs_odp_afsc/{r['path']}"
runs = r["runs"]
print(r["path"], r["n_frames"], "frames,", len(runs), "runs")

path = "/private/tmp/claude-501/s/325513012021/scratchpad/trawl-test-repo"
shutil.rmtree(path, ignore_errors=True)
config = ic.RepositoryConfig.default()
config.set_virtual_chunk_container(ic.VirtualChunkContainer("gs://nmfs_odp_afsc/", ic.gcs_store()))
repo = ic.Repository.create(
    ic.local_filesystem_storage(path),
    config=config,
    authorize_virtual_chunk_access={"gs://nmfs_odp_afsc/": ic.Credentials.Gcs(ic.gcs_credentials(anonymous=True))},
)
session = repo.writable_session("main")
store = session.store
root = zarr.group(store)
time_chunks = [n for _, n, _, _ in runs]
arr = root.create_array(
    "video",
    shape=(r["n_frames"], 720, 1280, 3),
    chunks=[time_chunks, [720], [1280], [3]],
    dtype="uint8",
    serializer=H264Codec(avcc=bytes.fromhex(r["avcc"])),
    compressors=None,
    fill_value=0,
    dimension_names=["time", "y", "x", "rgb"],
)
print(json.dumps(arr.metadata.to_dict()["codecs"])[:200])
specs = [
    ic.VirtualChunkSpec(index=[i, 0, 0, 0], location=url, offset=off, length=ln)
    for i, (_, _, off, ln) in enumerate(runs)
]
failed = store.set_virtual_refs("video", specs)
assert failed is None, failed
root.create_array(
    "luma",
    shape=(r["n_frames"], 720, 1280),
    chunks=[time_chunks, [720], [1280]],
    dtype="uint8",
    serializer=H264Codec(avcc=bytes.fromhex(r["avcc"]), output="y"),
    compressors=None,
    fill_value=0,
    dimension_names=["time", "y", "x"],
)
luma_specs = [
    ic.VirtualChunkSpec(index=[i, 0, 0], location=url, offset=off, length=ln)
    for i, (_, _, off, ln) in enumerate(runs)
]
assert store.set_virtual_refs("luma", luma_specs) is None
session.commit("test")

# read back
ro = zarr.open_group(repo.readonly_session("main").store, mode="r")
v = ro["video"]
t0 = time.perf_counter()
one = v[1000]
t1 = time.perf_counter()
sec = v[3000:3030]
t2 = time.perf_counter()
print(f"one frame {t1 - t0:.2f}s, one second (30 frames) {t2 - t1:.2f}s")


# reference: sequential decode of the whole stream from a local copy of the MOV
LOCAL = sys.argv[2] if len(sys.argv) > 2 else None
n = r["n_frames"]
last_run_start = runs[-1][0]
rgb_idx = {0, 1, 29, 30, 44, 45, 59, 1000, 3015, 3029, n // 2, last_run_start - 1, last_run_start, n - 1}
lu = ro["luma"]
ok = True
n_checked = 0
t0 = time.perf_counter()
with av.open(LOCAL) as c:
    s = c.streams.video[0]
    s.thread_type = "AUTO"
    frames = c.decode(s)
    for ci, (first, cnt, _, _) in enumerate(runs):
        got_y = lu[first : first + cnt]
        for k in range(cnt):
            f = next(frames)
            assert round(f.pts / 1000) == first + k, (f.pts, first + k)
            y, cb, cr = yuv420_planes(f)
            if not np.array_equal(got_y[k], y):
                ok = False
                print("Y MISMATCH at frame", first + k)
            if first + k in rgb_idx:
                eq = np.array_equal(v[first + k], yuv420_to_rgb_bt601_limited(y, cb, cr))
                ok &= eq
                print(f"rgb frame {first + k:6d}: {'OK' if eq else 'MISMATCH'}")
            n_checked += 1
    try:
        extra = sum(1 for _ in frames)
    except av.error.FFmpegError as e:
        extra = f"decode error ({e.__class__.__name__})"
    print("reference frames after the last complete run:", extra)
print(f"luma compared on {n_checked}/{n} frames in {time.perf_counter() - t0:.0f}s")
assert np.array_equal(v[1000], one) and np.array_equal(sec[15], v[3015])
print("ALL MATCH" if ok else "FAILURES")
