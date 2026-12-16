import arraylake as al, xarray as xr, pandas as pd, numpy as np
from mcmipf import _is_aborted_scan, _scan_start_token
repo = al.Client().get_repo("noaa-ocio-poc/goes19")
t = pd.DatetimeIndex(xr.open_zarr(repo.readonly_session("main").store, chunks=None).indexes["t"])
f = pd.read_parquet("month_files.parquet"); f = f[f.start >= "2026-11-18T20:20"].copy()
f["tok"] = f.path.map(_scan_start_token); f["aborted"] = f.path.map(_is_aborted_scan)
f["dup_tok"] = f.tok.duplicated(keep=False)
# match each file to nearest store t after its scan start (t = scan midpoint, ~5 min later for M6)
pos = t.searchsorted(f.start); nxt = t[np.minimum(pos, len(t)-1)]
f["gap_to_t_min"] = (nxt.values - f.start.values) / np.timedelta64(1, "m")
f["claimed"] = pd.Series(pos).duplicated(keep="first").values  # another file already maps to this t
print(f[(f["mode"] == "M4") | f.aborted | f.dup_tok | f.claimed | (f.gap_to_t_min > 9)][["path", "mode", "size", "aborted", "dup_tok", "gap_to_t_min"]].to_string())
