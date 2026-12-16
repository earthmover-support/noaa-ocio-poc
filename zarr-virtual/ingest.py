"""Virtual Icechunk repos over NOAA's own Zarr stores on NODD (Tier 2 breadth).

Each source Zarr store becomes one group in an Arraylake repo, holding virtual references to the store's existing
chunk objects (VirtualiZarr `ZarrParser`). No data is copied; reads go to NOAA's bucket. The stores are kept as
separate groups instead of being concatenated, because their chunk grids don't line up across stores (e.g. AORC years
of 8,016/8,760/8,784 hours with 144-hour chunks).

| repo | source | groups |
|---|---|---|
| noaa-aorc-1km | s3://noaa-nws-aorc-v1-1-1km/<year>.zarr | one per year, 1979-2025 |
| noaa-nwm-retrospective-3-0 | s3://noaa-nwm-retrospective-3-0-pds/<region>/zarr/[forcing/]<name>.zarr | <region>/<name> |
| noaa-gdp-drifters | s3://noaa-oar-hourly-gdp-pds/{latest/gdp-v2.01.1,experimental/gdp6h_ragged_may25}.zarr | hourly, 6hourly |
| noaa-wcsd-echograms | s3://noaa-wcsd-zarr-pds/level_2/<ship>/<cruise>/EK60/<store>.zarr | <ship>/<store> (usually the cruise id) |

One commit per group; groups already in the repo are skipped, so a rerun resumes.

Usage:  uv run python ingest.py <repo> [plan|ingest|check] [max_groups]
        uv run python ingest.py <repo> delete <group>

Run on Coiled (us-east-1, next to the data), as for goes19:
    uv run --with coiled coiled run --region us-east-1 --vm-type m7g.2xlarge \\
        --env ARRAYLAKE_TOKEN="$(cat ~/.arraylake/noaa-ocio-poc-ingest.key)" --file ingest.py -- python ingest.py <repo> ingest
"""

from __future__ import annotations

import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor

import icechunk as ic
import numpy as np
import obstore as obs
import xarray as xr
import zarr
from arraylake import Client
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import S3Store
from virtualizarr import open_virtual_dataset
from virtualizarr.parsers import ZarrParser

warnings.filterwarnings("ignore")
ORG = "noaa-ocio-poc"
REGION = "us-east-1"


def s3(bucket: str) -> S3Store:
    return S3Store(bucket, region=REGION, skip_signature=True)


def dirs(bucket: str, prefix: str) -> list[str]:
    return obs.list_with_delimiter(s3(bucket), prefix=prefix)["common_prefixes"]


def aorc_groups(bucket: str) -> dict[str, str]:
    return {p.removesuffix(".zarr"): p for p in dirs(bucket, "") if p.endswith(".zarr")}


def nwm_groups(bucket: str) -> dict[str, str]:
    out = {}
    for region in [r for r in dirs(bucket, "") if not r.endswith(".html")]:
        for p in dirs(bucket, f"{region}/zarr/"):
            if p.endswith(".zarr"):
                out[f"{region}/{p.split('/')[-1].removesuffix('.zarr')}"] = p
            elif p.endswith("/forcing"):
                out.update({f"{region}/forcing_{q.split('/')[-1].removesuffix('.zarr')}": q
                            for q in dirs(bucket, p + "/") if q.endswith(".zarr")})
    return out


def wcsd_groups(bucket: str) -> dict[str, str]:
    cruises = [c for ship in dirs(bucket, "level_2/") for c in dirs(bucket, ship + "/")]
    with ThreadPoolExecutor(16) as ex:
        stores = [s for ss in ex.map(lambda c: [x for sensor in dirs(bucket, c + "/") for x in dirs(bucket, sensor + "/")],
                                     cruises) for s in ss]
    # keyed by store name, not cruise: some cruises have more than one store (HB1906 and HB1906B)
    return {f"{p.split('/')[1]}/{p.split('/')[-1].removesuffix('.zarr')}": p for p in stores if p.endswith(".zarr")}


DATASETS = {
    "noaa-aorc-1km": dict(
        bucket="noaa-nws-aorc-v1-1-1km", discover=aorc_groups,
        description="NOAA AORC v1.1 1 km hourly CONUS forcing analysis, 1979-present (virtual refs to NOAA's Zarr stores, one group per year)"),
    "noaa-nwm-retrospective-3-0": dict(
        bucket="noaa-nwm-retrospective-3-0-pds", discover=nwm_groups,
        description="NOAA National Water Model v3.0 retrospective, 1979-2023 (virtual refs to NOAA's Zarr stores, one group per region/output)"),
    "noaa-gdp-drifters": dict(
        bucket="noaa-oar-hourly-gdp-pds",
        discover=lambda b: {"hourly": "latest/gdp-v2.01.1.zarr", "6hourly": "experimental/gdp6h_ragged_may25.zarr"},
        description="NOAA AOML Global Drifter Program: hourly (v2.01.1) and 6-hourly ragged-array trajectories "
                    "(virtual refs to NOAA's Zarr stores)"),
    "noaa-wcsd-echograms": dict(
        bucket="noaa-wcsd-zarr-pds", discover=wcsd_groups,
        description="NOAA NCEI water-column sonar Level 2 EK60 echograms (virtual refs to NOAA's Zarr stores, one group per ship/cruise)"),
}


def ensure_repo(c: Client, name: str):
    bucket = DATASETS[name]["bucket"]
    if name in {r.name for r in c.list_repos(ORG)}:
        # set up already; org settings need a user login (the ingest API key used on Coiled can't change them)
        return c.get_repo(f"{ORG}/{name}")
    if bucket not in {b.nickname for b in c.list_bucket_configs(ORG)}:
        c.create_bucket_config(org=ORG, nickname=bucket, uri=f"s3://{bucket}", region_name=REGION,
                               auth_config={"method": "anonymous"})
        print("created bucket config", bucket)
    c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=bucket, subprefix="", public=True)
    if name not in {r.name for r in c.list_repos(ORG)}:
        c.create_repo(f"{ORG}/{name}", description=DATASETS[name]["description"],
                      authorize_virtual_chunk_access={f"s3://{bucket}/": bucket})
        print("created repo", name)
    return c.get_repo(f"{ORG}/{name}")


def existing_groups(repo) -> set[str]:
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except zarr.errors.GroupNotFoundError:  # new repo: nothing written yet
        return set()
    return {p for p, v in root.members(max_depth=None) if isinstance(v, zarr.Group)}


def parse(bucket: str, path: str):
    reg = ObjectStoreRegistry({f"s3://{bucket}": s3(bucket)})
    return open_virtual_dataset(f"s3://{bucket}/{path}", registry=reg, parser=ZarrParser(), loadable_variables=[])


def ingest(c: Client, name: str, limit: int | None) -> None:
    bucket = DATASETS[name]["bucket"]
    repo = ensure_repo(c, name)
    groups = DATASETS[name]["discover"](bucket)
    have = existing_groups(repo)
    todo = [(g, p) for g, p in sorted(groups.items()) if g not in have][:limit]
    print(f"{name}: {len(groups)} source stores, {len(have & set(groups))} done, {len(todo)} to ingest now")
    with ThreadPoolExecutor(4) as ex:  # parse ahead in threads, write and commit one group at a time
        futures = [(g, p, ex.submit(parse, bucket, p)) for g, p in todo]
        for g, p, fut in futures:
            t0 = time.time()
            try:
                vds = fut.result()
            except Exception as e:  # noqa: BLE001
                print(f"  SKIP {g}: parse failed: {type(e).__name__}: {str(e)[:200]}")
                continue
            session = repo.writable_session("main")
            root = zarr.open_group(session.store, mode="a")
            if "description" not in root.attrs:
                root.attrs.update({"description": DATASETS[name]["description"], "source": f"s3://{bucket}"})
            vds.vz.to_icechunk(session.store, group=g)
            session.commit(f"Add {g}: virtual references to s3://{bucket}/{p}")
            print(f"  {g}: {len(vds.variables)} arrays, {time.time() - t0:.1f}s")


def check(c: Client, name: str) -> None:
    """For a few groups, compare a chunk read through Arraylake with the same chunk read from NOAA's store."""
    bucket = DATASETS[name]["bucket"]
    repo = c.get_repo(f"{ORG}/{name}")
    groups = DATASETS[name]["discover"](bucket)
    have = sorted(existing_groups(repo) & set(groups))
    print(f"{name}: {len(have)}/{len(groups)} groups present")
    for g in [have[0], have[len(have) // 2], have[-1]] if have else []:
        ours = xr.open_zarr(repo.readonly_session("main").store, group=g, consolidated=False, chunks=None,
                            decode_times=False)
        src = xr.open_zarr(zarr.storage.ObjectStore(s3(bucket), read_only=True), group=groups[g], consolidated=False,
                           chunks=None, decode_times=False)
        numeric = [k for k in ours.data_vars if np.issubdtype(ours[k].dtype, np.number)]
        v = max(numeric, key=lambda k: (ours[k].ndim, ours[k].size))
        enc = src[v].encoding.get("preferred_chunks") or {}
        sel = {d: slice(0, enc.get(d, 64)) for d in ours[v].dims}
        a, b = ours[v].isel(sel).values, src[v].isel(sel).values
        print(f"  {g}: {v}{tuple(ours[v].shape)} first chunk equal={np.array_equal(a, b, equal_nan=True)} "
              f"mean={np.nanmean(a.astype('f8')) if a.size else 'empty'}")


if __name__ == "__main__":
    repo_name, cmd = sys.argv[1], (sys.argv[2] if len(sys.argv) > 2 else "plan")
    lim = int(sys.argv[3]) if cmd == "ingest" and len(sys.argv) > 3 else None
    client = Client()
    if cmd == "plan":
        gs = DATASETS[repo_name]["discover"](DATASETS[repo_name]["bucket"])
        print(len(gs), "groups:", list(gs.items())[:8], "...")
    elif cmd == "setup":  # repo, bucket config and access policy only (run locally, with a user login)
        ensure_repo(client, repo_name)
    elif cmd == "ingest":
        ingest(client, repo_name, lim)
    elif cmd == "check":
        check(client, repo_name)
    elif cmd == "delete":  # remove one group (e.g. one written under the wrong key) so ingest re-adds it
        session = client.get_repo(f"{ORG}/{repo_name}").writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        if sys.argv[3] in root:
            del root[sys.argv[3]]
            session.commit(f"Remove {sys.argv[3]} (re-ingested under corrected keys)")
            print("deleted", sys.argv[3])
