"""Step 3: build noaa-ocio-poc/trawl-camera-video with virtual refs into the AFSC MOV files.

One group per tow (tow16, tow18, tow20):
  video          (time, y, x, rgb) uint8, h264 codec, one chunk per 30-frame run (uneven chunk grid)
  time           per-frame timestamp (DVR clock)
  source_file    MOV file name per frame, e.g. REC_0005.MOV
  frame_in_file  0-based frame index within that file (matches the detection CSVs' frame column)

The recorder repeats the last complete second (one 30-frame run) of each file as the first
second of the next file (byte-identical, checked at all 49 boundaries). The repeat at the
start of every file after the first in a tow is skipped, so each frame appears once and
time is strictly increasing; frame_in_file keeps the original in-file numbering.

Reads layout.json (from check_layout.py). Usage:  uv run python build_repo.py [create|write|verify|update_attrs]
"""

from __future__ import annotations

import datetime as dt
import json
import sys

import arraylake as al
import icechunk as ic
import numpy as np
import obstore
import pandas as pd
import xarray as xr
import zarr

from h264_zarr import H264Codec
from movparse import store as gcs_store

ORG = "noaa-ocio-poc"
NAME = "trawl-camera-video"
REPO = f"{ORG}/{NAME}"
NICK = "nmfs-odp-afsc"
URI = "gs://nmfs_odp_afsc"
PREFIX = f"{URI}/"
SRC = "RACE/MACE/salmon_pollock_object_detection/tow_data/videos"
TOWS = ("tow16", "tow18", "tow20")
FPS = 30
DOI = "https://doi.org/10.1093/icesjms/fsaf168"
DESCRIPTION = "AFSC MACE in-trawl camera video, Alaska pollock fishery 2019 (virtual references to gs://nmfs_odp_afsc)"

CODEC_URL = "https://github.com/earth-mover/h264-zarr"
CODEC_PIP = 'pip install "h264-zarr @ git+https://github.com/earth-mover/h264-zarr@v0.1.0"'
DECODING = (
    f"video arrays use the decode-only Zarr v3 'h264' codec ({CODEC_URL}) and an uneven chunk grid. "
    f"To read them: {CODEC_PIP}, then zarr.config.set({{'array.rectilinear_chunks': True}})"
)

zarr.config.set({"array.rectilinear_chunks": True})
layout = json.load(open("layout.json"))


def files_for(tow: str) -> list[dict]:
    return sorted((r for r in layout if f"/{tow}/" in r["path"]), key=lambda r: r["path"])


def file_end(r: dict) -> dt.datetime:
    # mvhd creation_time is written when the file is closed (whole seconds)
    return dt.datetime.fromisoformat(r["creation_time"]).replace(tzinfo=None)


def file_starts(files: list[dict]) -> list[dt.datetime]:
    """The DVR starts a new file every 600 s exactly (checked on the burned-in clock: no drift
    over a tow). Anchor on the first file's close time minus its indexed duration, then step
    600 s. Each file's own close time must agree to within 1.5 s."""
    t0 = file_end(files[0]) - dt.timedelta(seconds=files[0]["n_frames_indexed"] / FPS)
    starts = [t0 + dt.timedelta(seconds=600 * j) for j in range(len(files))]
    for r, s0 in zip(files, starts):
        implied = file_end(r) - dt.timedelta(seconds=r["n_frames_indexed"] / FPS)
        assert abs((implied - s0).total_seconds()) < 1.5, (r["path"], implied, s0)
    return starts


def create(client: al.Client) -> None:
    if NICK not in {b.nickname for b in client.list_bucket_configs(ORG)}:
        client.create_bucket_config(org=ORG, nickname=NICK, uri=URI, auth_config={"method": "anonymous"})
        client.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=NICK, subprefix="", public=True)
        print("created bucket config", NICK)
    if NAME in {r.name for r in client.list_repos(ORG)}:
        print("repo exists", REPO)
        return
    client.create_repo(name=REPO, description=DESCRIPTION, authorize_virtual_chunk_access={PREFIX: NICK})
    print("created", REPO)


def write(client: al.Client) -> None:
    repo = client.get_repo(REPO)
    session = repo.writable_session("main")
    store = session.store
    root = zarr.open_group(store, mode="a")
    root.attrs.update(
        {
            "title": "AFSC MACE in-trawl camera video: Alaska pollock fishery, 2019",
            "summary": (
                "Camera video recorded inside trawl nets in the Alaska commercial pollock fishery, used by the "
                "AFSC Midwater Assessment and Conservation Engineering (MACE) program to train and evaluate "
                "salmon and pollock object detectors (Wilson et al. 2025). Each frame is a virtual chunk "
                "reference into the original H.264 MOV files: nothing is copied."
            ),
            "institution": "NOAA Fisheries Alaska Fisheries Science Center (AFSC), MACE program",
            "source": f"{URI}/{SRC}/",
            "references": DOI,
            "license": "Public domain (NOAA); listed as CC0",
            "decoding": DECODING,
            "codec_url": CODEC_URL,
            "history": f"{dt.date.today()}: virtual ingest of 52 MOV files from moov sample tables",
        }
    )
    for tow in TOWS:
        files = files_for(tow)
        avcc = {r["avcc"] for r in files}
        assert len(avcc) == 1
        times, names, idx, edges, specs = [], [], [], [], []
        starts = file_starts(files)
        for j, r in enumerate(files):
            runs = r["runs"] if j == 0 else r["runs"][1:]  # skip the repeated second
            start = np.datetime64(starts[j], "ns")
            k = np.arange(runs[0][0], r["n_frames"])
            times.append(start + np.round(k * 1e9 / FPS).astype("timedelta64[ns]"))
            names.append(np.full(len(k), r["path"].split("/")[-1]))
            idx.append(k.astype(np.int32))
            for first, n, off, ln in runs:
                specs.append((f"{URI}/{r['path']}", off, ln))
                edges.append(n)
        n_total = sum(edges)
        assert n_total == sum(r["n_frames"] for r in files) - 30 * (len(files) - 1)
        t = np.concatenate(times)
        assert (np.diff(t) > np.timedelta64(0, "ns")).all(), "time not strictly increasing"

        ds = xr.Dataset(
            coords={
                "time": ("time", t),
                "source_file": ("time", np.concatenate(names).astype(object)),
                "frame_in_file": ("time", np.concatenate(idx)),
            }
        )
        ds.time.attrs.update(
            long_name="frame time (DVR clock)",
            comment="Recorder clock; time zone not confirmed (UTC or ship-local). File starts accurate to ~1 s.",
        )
        ds.source_file.attrs["long_name"] = "source MOV file in " + f"{URI}/{SRC}/{tow}/"
        ds.frame_in_file.attrs["long_name"] = "0-based frame index within source_file (detection CSV 'frame')"
        if tow in root:
            del root[tow]
        ds.to_zarr(
            store,
            group=tow,
            mode="w",
            zarr_format=3,
            consolidated=False,
            encoding={"time": {"units": "nanoseconds since 2019-06-01T00:00:00", "dtype": "int64"}},
        )
        g = zarr.open_group(store, path=tow, mode="a")
        video = g.create_array(
            "video",
            shape=(n_total, 720, 1280, 3),
            chunks=[edges, [720], [1280], [3]],
            dtype="uint8",
            serializer=H264Codec(avcc=bytes.fromhex(avcc.pop()), output="rgb"),
            compressors=None,
            fill_value=0,
            dimension_names=["time", "y", "x", "rgb"],
            attributes={
                "long_name": "in-trawl camera video frame, RGB",
                "color": "Decoded from H.264 4:2:0; BT.601 limited-range YUV->RGB, nearest chroma upsampling",
                "frame_rate_hz": FPS,
            },
        )
        failed = store.set_virtual_refs(
            f"{tow}/video",
            [
                ic.VirtualChunkSpec(index=[i, 0, 0, 0], location=loc, offset=off, length=ln)
                for i, (loc, off, ln) in enumerate(specs)
            ],
        )
        assert failed is None, failed
        g.attrs.update(
            {
                "tow": int(tow[3:]),
                "n_files": len(files),
                "files": [
                    {
                        "file": r["path"].split("/")[-1],
                        "url": f"{URI}/{r['path']}",
                        "start": starts[j].isoformat(),
                        "n_frames": r["n_frames"],
                        "first_frame_used": 0 if j == 0 else 30,
                        "frames_indexed_not_in_file": r["n_frames_missing"],
                    }
                    for j, r in enumerate(files)
                ],
                "note": "frames 0-29 of each file after the first repeat the previous file's last second and are skipped",
            }
        )
        print(f"{tow}: {len(files)} files, {n_total:,} frames, {len(specs):,} chunks, "
              f"{str(ds.time.values[0])[:19]} to {str(ds.time.values[-1])[:19]}")
    print("commit", session.commit("Virtual ingest of tows 16, 18 and 20 (52 MOV files, h264 codec); "
                                   "skip the 1 s repeated at the start of each file"))


def verify(client: al.Client) -> None:
    repo = client.get_repo(REPO)
    session = repo.readonly_session("main")
    st = gcs_store()
    import time

    for tow in TOWS:
        ds = xr.open_zarr(session.store, group=tow, consolidated=False, chunks=None)
        files = files_for(tow)
        assert ds.sizes["time"] == sum(r["n_frames"] for r in files) - 30 * (len(files) - 1)
        assert (np.diff(ds.time.values) > np.timedelta64(0, "ns")).all()
        # first file's last frame, second file's first used frame, a mid-tow frame, the tow's last frame
        f0 = files[0]["n_frames"]
        for i in (0, 15, f0 - 1, f0, ds.sizes["time"] // 2, ds.sizes["time"] - 1):
            name = str(ds.source_file.values[i])
            k = int(ds.frame_in_file.values[i])
            r = next(x for x in files if x["path"].endswith(f"/{name}"))
            first, n, off, ln = next(run for run in r["runs"] if run[0] <= k < run[0] + run[1])
            ref = H264Codec(avcc=bytes.fromhex(r["avcc"])).decode_chunk(
                bytes(obstore.get_range(st, r["path"], start=off, length=ln)), (n, 720, 1280, 3)
            )[k - first]
            t0 = time.perf_counter()
            got = ds.video[i].values
            dt_ = time.perf_counter() - t0
            print(f"{tow} frame {i:7d} ({name} #{k:5d}, {str(ds.time.values[i])[:23]}): "
                  f"{'OK' if np.array_equal(got, ref) else 'MISMATCH'} {dt_:.2f}s")
        t0 = time.perf_counter()
        ds.video[3000:3030].values
        print(f"{tow}: one second of video {time.perf_counter() - t0:.2f}s")


def update_attrs(client: al.Client) -> None:
    """Refresh the root attrs that point readers at the codec, without rewriting the arrays."""
    session = client.get_repo(REPO).writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    root.attrs.update({"decoding": DECODING, "codec_url": CODEC_URL})
    print("commit", session.commit("Link the h264 codec (github.com/earth-mover/h264-zarr) from the root attrs"))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "verify"
    client = al.Client()
    {"create": create, "write": write, "verify": verify, "update_attrs": update_attrs}[cmd](client)
