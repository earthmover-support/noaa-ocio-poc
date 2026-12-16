"""Virtual ingest of NOAA deep-sea minerals COGs (gs://noaa-deep-sea-minerals/data_products) into
noaa-ocio-poc/deep-sea-minerals. Layout A: one group per source COG, `/<product>/<line>/<file stem>`.

Subset (2026-12-16, capped near 1,000 groups until Icechunk 3 data collections): all multibeam bathymetry, plus
CathX camera strips and SAS sonar strips for survey blocks 02 and 03 (973 files). Extend by editing `select()`.

Each group holds one virtual array read in place from the COG (virtual-tiff >= 0.5.1, IFD 0 = full resolution):
`depth` (mb, float32 m), `intensity` (SAS, float32 dB) or `rgba` (CathX, uint8, dims band/y/x), plus x/y
pixel-centre coordinates (UTM metres) built from the GeoTIFF tie point/pixel scale (PixelIsPoint vs PixelIsArea
honoured) and a CF `spatial_ref` coordinate. The source GeoTIFF tags stay as variable attributes.
Commits every 50 files; groups already present are skipped, so a rerun resumes.

Usage:
  uv run python ingest.py setup                 # locally, with a user login: bucket config, access policy, repo
  uv run python ingest.py plan|ingest|check     # ingest on Coiled:
  uv run coiled run --name dsm-ingest --region us-central1 --vm-type t2a-standard-16 \\
      --env ARRAYLAKE_TOKEN="$(cat ~/.arraylake/noaa-ocio-poc-ingest.key)" --file ingest.py -- python ingest.py ingest
"""

from __future__ import annotations

import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import obstore
import xarray as xr
import zarr
from arraylake import Client
from obspec_utils.registry import ObjectStoreRegistry
from pyproj import CRS
from virtual_tiff import VirtualTIFF
from virtualizarr import open_virtual_dataset

warnings.filterwarnings("ignore")
ORG, REPO, BUCKET = "noaa-ocio-poc", "deep-sea-minerals", "noaa-deep-sea-minerals"
STORE = obstore.store.GCSStore(BUCKET, skip_signature=True)
VAR = {"mb_cog": "depth", "sasi_4cm_flt_cog": "intensity", "cathx_cog": "rgba"}
BLOCKS = ("02", "03")


def select() -> dict[str, str]:
    """group path -> object path for the chosen subset."""
    out = {}
    for batch in obstore.list(STORE, prefix="data_products/", chunk_size=1000):
        for o in batch:
            p = o["path"]
            if not p.endswith(".tif"):
                continue
            _, product, line, name = p.split("/")
            if product == "mb_cog" or line.startswith(BLOCKS):
                out[f"{product}/{line}/{name.removesuffix('.tif')}"] = p
    return out


def setup() -> None:
    c = Client()
    if BUCKET not in {b.nickname for b in c.list_bucket_configs(ORG)}:
        c.create_bucket_config(org=ORG, nickname=BUCKET, uri=f"gs://{BUCKET}", auth_config={"method": "anonymous"})
        print("created bucket config", BUCKET)
    c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=BUCKET, subprefix="", public=True)
    if REPO not in {r.name for r in c.list_repos(ORG)}:
        c.create_repo(f"{ORG}/{REPO}", authorize_virtual_chunk_access={f"gs://{BUCKET}/": BUCKET},
                      description="NOAA Marine Critical Minerals survey OPR-T900-KR-26 (east of American Samoa): multibeam bathymetry, "
                                  "SAS sonar and CathX seafloor imagery COGs, virtual references to gs://noaa-deep-sea-minerals")
        print("created repo", REPO)


def build(group: str, path: str) -> xr.Dataset:
    product = group.split("/")[0]
    reg = ObjectStoreRegistry({f"gs://{BUCKET}": STORE})
    vds = open_virtual_dataset(f"gs://{BUCKET}/{path}", registry=reg, parser=VirtualTIFF(ifd=0))
    vds = vds.rename({"0": VAR[product]})
    da = vds[VAR[product]]
    a = da.attrs
    sx, sy = a["model_pixel_scale"][:2]
    tx, ty = a["model_tiepoint"][3:5]
    half = 0.5 if a.get("raster_type", 1) == 1 else 0.0  # PixelIsArea: tie point is the pixel corner
    nx, ny = da.sizes["x"], da.sizes["y"]
    x = tx + (np.arange(nx) + half) * sx
    y = ty - (np.arange(ny) + half) * sy
    crs = CRS.from_epsg(int(a["projected_type"]))
    vds = vds.assign_coords(
        x=("x", x, {"standard_name": "projection_x_coordinate", "units": "m", "axis": "X"}),
        y=("y", y, {"standard_name": "projection_y_coordinate", "units": "m", "axis": "Y"}),
        spatial_ref=((), np.int32(0), {**crs.to_cf(), "spatial_ref": crs.to_wkt(), "GeoTransform":
                     f"{x[0] - sx / 2} {sx} 0 {y[0] + sy / 2} 0 {-sy}"}),
    )
    if "band" in da.dims or da.ndim == 3:
        vds = vds.rename_dims({da.dims[0]: "band"}) if da.dims[0] != "band" else vds
        vds = vds.assign_coords(band=("band", ["red", "green", "blue", "alpha"][: vds.sizes["band"]]))
    vds[VAR[product]].attrs.update({"grid_mapping": "spatial_ref", "source": f"gs://{BUCKET}/{path}"})
    vds.attrs.update({"product": product, "survey_line": group.split("/")[1], "source_file": path,
                      "epsg": int(a["projected_type"])})
    return vds


def existing(repo) -> set[str]:
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return set()
    return {p for p, v in root.members(max_depth=3) if isinstance(v, zarr.Group) and p.count("/") == 2}


def ingest(batch_size: int = 50) -> None:
    repo = Client().get_repo(f"{ORG}/{REPO}")
    todo = sorted(set(select().items()) - {(g, p) for g, p in select().items() if g in existing(repo)})
    print(f"{len(todo)} files to ingest", flush=True)
    with ThreadPoolExecutor(32) as ex:
        for i in range(0, len(todo), batch_size):
            batch = todo[i:i + batch_size]
            t0 = time.time()
            built = list(ex.map(lambda gp: (gp[0], build(*gp)), batch))
            session = repo.writable_session("main")
            root = zarr.open_group(session.store, mode="a")
            root.attrs.setdefault("description", "NOAA Marine Critical Minerals survey OPR-T900-KR-26: one group per COG")
            for g, vds in built:
                vds.vz.to_icechunk(session.store, group=g)
            session.commit(f"Add {len(built)} COGs ({batch[0][0]} .. {batch[-1][0]})")
            print(f"  {i + len(batch)}/{len(todo)} in {time.time() - t0:.0f}s", flush=True)


def check(n: int = 6) -> None:
    import rasterio
    from rasterio.windows import Window

    repo = Client().get_repo(f"{ORG}/{REPO}")
    groups = sorted(existing(repo))
    sel = select()
    print(f"{len(groups)}/{len(sel)} groups present")
    rng = np.random.default_rng(0)
    picks = [g for prod in VAR for g in rng.permutation([g for g in groups if g.startswith(prod)])[: n // 3].tolist()]
    store = repo.readonly_session("main").store
    for g in picks:
        ds = xr.open_zarr(store, group=g, consolidated=False, mask_and_scale=False)
        v = VAR[g.split("/")[0]]
        with rasterio.Env(GS_NO_SIGN_REQUEST="YES"), rasterio.open(f"/vsigs/{BUCKET}/{sel[g]}") as src:
            r0, c0 = src.height // 2, src.width // 2
            win = Window(c0, r0, min(300, src.width - c0), min(300, src.height - r0))
            ref = src.read(window=win)
            xs, ys = src.xy(r0, c0)
        got = ds[v].isel(y=slice(r0, r0 + win.height), x=slice(c0, c0 + win.width)).values
        ref = ref[0] if got.ndim == 2 else ref
        print(f"  {g}: {v}{tuple(ds[v].shape)} equal={np.array_equal(got, ref)} "
              f"x/y centre ok={np.isclose(float(ds.x[c0]), xs) and np.isclose(float(ds.y[r0]), ys)}")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "plan"
    if cmd == "plan":
        s = select()
        from collections import Counter
        print(len(s), "groups", Counter(g.split("/")[0] for g in s))
    else:
        {"setup": setup, "ingest": ingest, "check": check}[cmd]()
