"""Open one COG of each product virtually and compare against rasterio."""
import sys
import traceback

import numpy as np
import obstore
import rasterio
import xarray as xr
from obspec_utils.registry import ObjectStoreRegistry
from virtual_tiff import VirtualTIFF
from virtualizarr import open_virtual_dataset

BUCKET = "noaa-deep-sea-minerals"
store = obstore.store.GCSStore(BUCKET, skip_signature=True)
registry = ObjectStoreRegistry({f"gs://{BUCKET}": store})


def first_tif(prefix: str) -> str:
    for batch in obstore.list(store, prefix=prefix, chunk_size=500):
        for o in batch:
            if o["path"].endswith(".tif"):
                return o["path"]
    raise RuntimeError(prefix)


for product in sys.argv[1:] or ["mb_cog/", "sasi_4cm_flt_cog/", "cathx_cog/"]:
    path = first_tif(f"data_products/{product}")
    url = f"gs://{BUCKET}/{path}"
    print(f"== {product} {path}")
    try:
        vds = open_virtual_dataset(url, registry=registry, parser=VirtualTIFF(ifd=0))
        print("  vars", {k: (v.shape, str(v.dtype)) for k, v in vds.variables.items()})
        with rasterio.Env(GS_NO_SIGN_REQUEST="YES"):
            with rasterio.open(f"/vsigs/{BUCKET}/{path}") as src:
                win = rasterio.windows.Window(0, 0, min(512, src.width), min(512, src.height))
                ref = src.read(window=win)
                print("  rasterio", src.count, src.dtypes[0], src.crs, src.transform[:6])
        # decode the same window through the virtual references
        import icechunk as ic
        storage = ic.in_memory_storage()
        cfg = ic.RepositoryConfig.default()
        cfg.set_virtual_chunk_container(ic.VirtualChunkContainer(f"gs://{BUCKET}/", ic.gcs_store()))
        repo = ic.Repository.create(storage, cfg, authorize_virtual_chunk_access={f"gs://{BUCKET}/": ic.Credentials.Gcs(ic.gcs_credentials(anonymous=True))})
        s = repo.writable_session("main")
        vds.vz.to_icechunk(s.store)
        s.commit("probe")
        got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False, mask_and_scale=False)
        var = list(got.data_vars)[0]
        arr = got[var].isel(y=slice(0, win.height), x=slice(0, win.width)).values
        refc = ref[0] if arr.ndim == 2 else (ref if arr.shape[0] == ref.shape[0] else np.moveaxis(ref, 0, -1))
        print("  virtual", arr.shape, "match:", np.array_equal(arr, refc, equal_nan=True), "ndiff", int((arr != refc).sum()), "attrs", dict(got[var].attrs), got[var].encoding.get("fill_value"))
    except Exception as e:
        print("  FAILED:", type(e).__name__, e)
        traceback.print_exc(limit=3, file=sys.stdout)
