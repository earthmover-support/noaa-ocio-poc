import arraylake as al, xarray as xr, numpy as np
repo = al.Client().get_repo("noaa-ocio-poc/goes19")
for c in list(repo.ancestry(branch="main"))[:3]: print(c.id, c.written_at, c.message)
ds = xr.open_zarr(repo.readonly_session("main").store, chunks=None)
print(dict(ds.sizes)); t = ds.indexes["t"]; print(t[0], t[-1], t.is_monotonic_increasing, t.is_unique)
v = ds["CMI_C13"].isel(t=-1, y=slice(2700, 2720), x=slice(2700, 2720)).values
print("C13 BT sample (K):", np.nanmin(v), np.nanmax(v))
