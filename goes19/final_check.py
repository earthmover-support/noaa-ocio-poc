import time, arraylake as al, xarray as xr, numpy as np, pandas as pd
t0 = time.time()
repo = al.Client().get_repo("noaa-ocio-poc/goes19")
ds = xr.open_zarr(repo.readonly_session("main").store, chunks=None)
print(f"opened in {time.time()-t0:.1f}s"); print(dict(ds.sizes))
t = ds.indexes["t"]
print("t:", t[0], "->", t[-1], "monotonic", t.is_monotonic_increasing, "unique", t.is_unique)
d = pd.Series(t).diff().dt.total_seconds().div(60).round(1).value_counts(); print("intervals (min):", d.to_dict())
files = pd.read_parquet("month_files.parquet"); exp = files[files.start >= "2026-11-18T20:20"]
print("expected files (bucket listing):", len(exp), "| in store:", ds.sizes["t"])
print("CMI vars:", sum(v.startswith("CMI_") for v in ds.data_vars), "DQF vars:", sum(v.startswith("DQF_") for v in ds.data_vars))
t1 = time.time(); v = ds["CMI_C13"].isel(t=-1).values
print(f"full-disk CMI_C13 last scan read in {time.time()-t1:.1f}s; BT range {np.nanmin(v):.1f}-{np.nanmax(v):.1f} K, NaN frac {np.isnan(v).mean():.3f}")
