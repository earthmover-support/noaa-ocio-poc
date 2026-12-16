"""Step 1: check the MOV layout of all 52 tow videos (moov only). Writes layout.json."""

import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import obstore

from movparse import PREFIX, read_movie, store, video_runs

st = store()
paths = sorted(
    o["path"]
    for batch in obstore.list(st, prefix=PREFIX + "tow_data/videos/")
    for o in batch
    if o["path"].upper().endswith(".MOV")
)
print(len(paths), "files")


def check(path):
    m = read_movie(path, st)
    v = m.video
    runs = video_runs(m)
    all_runs = video_runs(m, complete_only=False)
    n_valid = sum(n for _, n, _, _ in runs)
    assert all_runs[: len(runs)] == runs, "dropped run is not trailing"
    sync = v.sync_mask()
    deltas = {d for _, d in v.stts}
    return {
        "path": path,
        "size": m.size,
        "creation_time": m.creation_time.isoformat(),
        "n_frames_indexed": int(len(v.stsz)),
        "n_frames": n_valid,
        "n_frames_missing": int(len(v.stsz)) - n_valid,
        "mdat": [m.mdat_offset, m.mdat_end],
        "timescale": v.timescale,
        "sample_deltas": sorted(deltas),
        "duration_s": v.duration / v.timescale,
        "width": v.width,
        "height": v.height,
        "codec": v.codec,
        "avcc": v.avcc.hex(),
        "elst": v.elst,
        "ctts": v.ctts is not None,
        "n_tracks": len(m.tracks),
        "track_handlers": [t.handler for t in m.tracks],
        "runs_start_on_sync": bool(all(sync[s] for s, *_ in runs)),
        "run_lengths": dict(Counter(n for _, n, *_ in runs)),
        "last_run": runs[-1][1],
        "gop": sorted({int(x) for x in np.diff(v.stss)}) if v.stss is not None else None,
        "runs": runs,
    }


with ThreadPoolExecutor(16) as ex:
    results = list(ex.map(check, paths))

json.dump(results, open("layout.json", "w"), indent=1, default=str)

for key in ["codec", "avcc", "width", "height", "timescale", "sample_deltas", "elst", "ctts", "track_handlers", "gop"]:
    vals = Counter(json.dumps(r[key], default=str) for r in results)
    print(f"{key:16s}", dict(vals))
print("all runs start on sync:", all(r["runs_start_on_sync"] for r in results))
print("run lengths (non-final):", Counter(n for r in results for n, c in r["run_lengths"].items() for _ in range(c)))
print("final runs:", Counter(r["last_run"] for r in results))
print("frames per tow:")
for tow in ("tow16", "tow18", "tow20"):
    rs = [r for r in results if f"/{tow}/" in r["path"]]
    print(f"  {tow}: {len(rs)} files, {sum(r['n_frames'] for r in rs)} frames")
print("total frames:", sum(r["n_frames"] for r in results), "indexed:", sum(r["n_frames_indexed"] for r in results))
print("missing trailing frames per file:", Counter(r["n_frames_missing"] for r in results))
contig = all(
    all(rr[2] + rr[3] <= nxt[2] for rr, nxt in zip(r["runs"], r["runs"][1:])) for r in results
)
print("runs strictly increasing, non-overlapping:", contig)
