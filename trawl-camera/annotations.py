"""Manual annotations and AI detections for the AFSC MACE trawl-camera dataset, into Arraylake Iceberg namespace
`video_monitoring`: the "AI + manual analysis" layer of the Ocean Video Monitoring use case, alongside the video
itself in the Icechunk repo noaa-ocio-poc/trawl-camera-video.

Source: gs://nmfs_odp_afsc/RACE/MACE/salmon_pollock_object_detection/ (Wilson et al. 2025,
https://doi.org/10.1093/icesjms/fsaf168).

Tables (full refresh):
- `mace_annotations`: manual (human, CVAT) bounding boxes from the 184 annotated clips' custom COCO JSONs, one row per
  box: clip, frame, category (Pollock, Salmon, Herring, ...), box in pixels, area, track id and the CVAT attributes
  (clustered, poor visibility, occluded, rotation, keyframe). `annotation_id` and `track_id` are unique only within a
  clip (key: clip + id). The clips come from 2019-2020 tows; they are separate
  from the three full tow videos in the Icechunk repo.
- `mace_frames`: one row per annotated frame (1280x720 PNG): clip, frame, CVAT image tags ("Fish Low", "Low Light", ...),
  number of boxes, and the PNG's path (the JSON's `file_name` URLs say `/data/`; the files are under `/annotated_data/`).
- `mace_tow_detections`: YOLO11n detections (the study's best multi-class model) on every frame of the 52 full tow
  videos, as published: the model's top 100 candidate boxes per frame, most with near-zero confidence, so filter on
  `confidence`. Box corners are normalised 0-1 (x1, y1, x2, y2). Joined to the video repo: `video_index` is the
  frame's position along `time` in group `tow<NN>` of noaa-ocio-poc/trawl-camera-video, and `video_time` its DVR
  clock time. Frames the repo drops (each file's first second, which repeats the previous file's last second; a few
  phantom trailing frames) have null `video_index`. Partitioned by tow. One append per video file.

Usage:  uv run --project ../fisheries python annotations.py [setup|manual|detections|check]
        `setup` (namespace) and `manual` run locally; `detections` (~90M rows from 7.5 GB of CSV) on Coiled.
"""

from __future__ import annotations

import io
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import obstore as obs
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import zarr
from arraylake import Client
from obstore.store import GCSStore
from pyiceberg.exceptions import NoSuchTableError

ORG, NS = "noaa-ocio-poc", "video_monitoring"
BASE = "RACE/MACE/salmon_pollock_object_detection/"
SRC = GCSStore("nmfs_odp_afsc", skip_signature=True)
CLIP_RE = re.compile(r"(\d{4})_t(\d+)_vid(\d+)_(\d+)_(\d+)")


def catalog():
    c = Client()
    if NS not in {n.name for n in c.list_iceberg_namespaces(ORG)}:
        c.create_iceberg_namespace(ORG, NS, description="Ocean video monitoring: AFSC trawl-camera manual annotations "
                                                         "and AI (YOLO) detections; video in repo trawl-camera-video",
                                   metadata={"use_case": "ocean_video_monitoring"})
    return c.get_iceberg(ORG)


def arrow(df: pd.DataFrame) -> pa.Table:
    t = pa.Table.from_pandas(df, preserve_index=False)
    return t.cast(pa.schema([f.with_type(pa.timestamp("us")) if pa.types.is_timestamp(f.type)
                             else f.with_type(pa.string()) if pa.types.is_large_string(f.type) or pa.types.is_null(f.type)
                             else f for f in t.schema])).replace_schema_metadata(None)


def replace(cat, name: str, t: pa.Table, comment: str, partition: str | None = None):
    ident = (NS, name)
    try:
        cat.drop_table(ident)
    except NoSuchTableError:
        pass
    tbl = cat.create_table(ident, schema=t.schema, properties={"comment": comment, "write.parquet.compression-codec": "zstd"})
    if partition:
        with tbl.update_spec() as upd:
            upd.add_identity(partition)
        tbl = cat.load_table(ident)
    if t.num_rows:
        tbl.append(t)
    return tbl


def manual() -> None:
    jsons = [o["path"] for b in obs.list(SRC, prefix=BASE + "annotated_data/") for o in b if o["path"].endswith(".json")]
    print(f"{len(jsons)} annotation files")

    def one(path):
        clip = path.split("/")[-2]
        y, tow, vid, f0, f1 = map(int, CLIP_RE.fullmatch(clip).groups())
        j = json.loads(bytes(obs.get(SRC, path).bytes()))
        cats = {c["id"]: c["name"] for c in j["categories"]}
        frames, boxes = [], []
        for im in j["images"]:
            name = im["file_name"].split("/")[-1]
            idx = int(re.search(r"(\d+)", name).group(1))
            frames.append(dict(clip=clip, year=y, tow=tow, video=vid, clip_start_frame=f0, clip_end_frame=f1,
                               image_id=im["id"], frame_in_clip=idx, source_video_frame=f0 + idx,
                               width=im["width"], height=im["height"], cvat_tags=",".join(im.get("cvat_tags") or []) or None,
                               png_path=f"gs://nmfs_odp_afsc/{BASE}annotated_data/{clip}/frames/{name}"))
        fmap = {f["image_id"]: f for f in frames}
        for a in j["annotations"]:
            f = fmap[a["image_id"]]
            at = a.get("attributes") or {}
            x, yb, w, h = a["bbox"]
            boxes.append(dict(clip=clip, year=y, tow=tow, video=vid, frame_in_clip=f["frame_in_clip"],
                              source_video_frame=f["source_video_frame"], annotation_id=a["id"],
                              category=cats.get(a["category_id"]), x=x, y=yb, width=w, height=h, area=a.get("area"),
                              track_id=at.get("track_id"), clustered=at.get("clustered"),
                              poor_visibility=at.get("poor visibility"), occluded=at.get("occluded"),
                              rotation=at.get("rotation"), keyframe=at.get("keyframe")))
        return frames, boxes

    with ThreadPoolExecutor(16) as ex:
        parts = list(ex.map(one, jsons))
    frames = pd.DataFrame([f for p in parts for f in p[0]])
    boxes = pd.DataFrame([b for p in parts for b in p[1]])
    frames = frames.merge(boxes.groupby(["clip", "frame_in_clip"]).size().rename("n_boxes").reset_index(),
                          on=["clip", "frame_in_clip"], how="left").fillna({"n_boxes": 0}).astype({"n_boxes": "int64"})
    # COCO ids are numbered per clip export: the keys are (clip, frame_in_clip) and (clip, annotation_id)
    assert not frames.duplicated(["clip", "frame_in_clip"]).any() and not boxes.duplicated(["clip", "annotation_id"]).any()
    cat = catalog()
    replace(cat, "mace_frames", arrow(frames), "AFSC MACE trawl-camera annotated frames (184 clips), CVAT tags")
    replace(cat, "mace_annotations", arrow(boxes), "AFSC MACE trawl-camera manual bounding boxes (COCO/CVAT), one row per box")
    print(f"wrote {len(frames):,} frames and {len(boxes):,} boxes; categories {boxes.category.value_counts().to_dict()}")


def frame_index(tow: str) -> pd.DataFrame:
    zarr.config.set({"array.rectilinear_chunks": True})
    st = Client().get_repo(f"{ORG}/trawl-camera-video").readonly_session("main").store
    g = lambda a: zarr.open_array(st, path=f"{tow}/{a}", mode="r")[:]  # noqa: E731
    return pd.DataFrame({"source_file": g("source_file").tolist(), "frame": g("frame_in_file"),
                         "video_index": np.arange(len(g("time")), dtype="int64"),
                         "video_time": pd.Timestamp("2019-06-01") + pd.to_timedelta(g("time"), unit="ns")})


DET_SCHEMA = pa.schema([("frame", pa.int64()), ("time_s", pa.float64()), ("class", pa.string()),
                        ("confidence", pa.float64()), ("x1", pa.float64()), ("y1", pa.float64()),
                        ("x2", pa.float64()), ("y2", pa.float64())])


def detections() -> None:
    files = sorted(o["path"] for b in obs.list(SRC, prefix=BASE + "tow_data/1_best_detections/") for o in b
                   if o["path"].endswith(".csv"))
    print(f"{len(files)} detection files", flush=True)
    index = {}
    tbl = None
    for i, path in enumerate(files):
        t0 = time.time()
        tow = path.split("/")[-2]                                   # tow16
        src_file = path.split("/")[-1].split("_", 1)[1].replace(".csv", ".MOV")  # T16_REC_0001.csv -> REC_0001.MOV
        if tow not in index:
            index[tow] = frame_index(tow)
        raw = pcsv.read_csv(io.BytesIO(bytes(obs.get(SRC, path).bytes())),
                            read_options=pcsv.ReadOptions(column_names=DET_SCHEMA.names),
                            convert_options=pcsv.ConvertOptions(column_types=DET_SCHEMA))
        df = raw.to_pandas()
        df.insert(0, "tow", int(tow[3:]))
        df.insert(1, "source_file", src_file)
        idx = index[tow][index[tow].source_file == src_file]
        df = df.merge(idx[["frame", "video_index", "video_time"]], on="frame", how="left")
        df["video_index"] = df["video_index"].astype("Int64")
        df["video_time"] = df["video_time"].dt.round("us")  # 1/30 s frame times: Iceberg stores microseconds
        df = df.rename(columns={"frame": "frame_in_file", "class": "category"})
        t = arrow(df)
        for attempt in range(4):
            try:
                cat = catalog()  # fresh vended credentials each file (they expire after ~1 h)
                if tbl is None and i == 0:
                    tbl = replace(cat, "mace_tow_detections", t.slice(0, 0),
                                  "AFSC MACE YOLO11n detections on every frame of the 52 tow videos (top 100 boxes "
                                  "per frame, as published); joined to trawl-camera-video frames", partition="tow")
                cat.load_table((NS, "mace_tow_detections")).append(t, snapshot_properties={"source_file": path})
                break
            except OSError as e:
                if attempt == 3:
                    raise
                print(f"  retry {path}: {str(e)[:80]}", flush=True)
        print(f"  {i + 1}/{len(files)} {tow}/{src_file}: {len(df):,} rows, "
              f"{df.video_index.notna().mean():.1%} joined to video, {time.time() - t0:.0f}s", flush=True)


def check() -> None:
    cat = catalog()
    a = cat.load_table((NS, "mace_annotations")).scan().to_pandas()
    f = cat.load_table((NS, "mace_frames")).scan().to_pandas()
    print(f"manual: {f["clip"].nunique()} clips, {len(f):,} frames, {len(a):,} boxes, "
          f"{a.drop_duplicates(['clip', 'track_id']).shape[0]:,} tracked fish")
    print("  boxes by category:", a.category.value_counts().to_dict())
    d = cat.load_table((NS, "mace_tow_detections"))
    snap = d.current_snapshot()
    print(f"detections: {snap.summary['total-records'] if snap else 0} rows")
    hi = d.scan(row_filter="confidence >= 0.5", selected_fields=("tow", "category", "video_index")).to_pandas()
    print("  confident (>=0.5) detections by tow and category:\n" + hi.groupby(["tow", "category"]).size().to_string())
    print(f"  {hi.video_index.notna().mean():.2%} of confident detections joined to a video frame")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    {"setup": catalog, "manual": manual, "detections": detections, "check": check}[cmd]()
