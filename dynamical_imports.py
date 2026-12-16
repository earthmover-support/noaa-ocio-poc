"""Import every NOAA dataset that dynamical.org publishes on the Earthmover marketplace, and list each on our exchange.

dynamical.org's Icechunk stores sit in anonymously readable S3 buckets (us-west-2), so each one is imported read-only
as our own repo (no subscription, no copy) and follows the publisher's updates. Virtual stores reference NOAA's NODD
buckets (us-east-1); those get anonymous bucket configs with a public virtual chunk access policy.
Listings reuse the source marketplace listing's name, description, readme, license and cover (cover copied to our
static bucket), under a credit header, exactly as `exchange_subscription_listings.py` does.

Earlier imports by `exchange_subscription_listings.py` (HRRR 48h virtual, MRMS hourly) are skipped here.

Usage:  uv run --project deep-sea-mining python dynamical_imports.py [check|import|list]
Cover upload needs AWS SSO: aws sso login --profile AdministratorAccess-842143331303
"""

from __future__ import annotations

import asyncio
import json
import sys

from arraylake import Client
from arraylake.api_utils import ArraylakeHttpClient

from exchange_subscription_listings import API, EXCHANGE_ID, ORG, copy_cover, slugify

# dynamical.org store bucket for each NOAA source bucket the virtual stores reference
NOAA_SOURCES = ["noaa-gfs-bdp-pds", "noaa-gefs-pds", "noaa-hrrr-bdp-pds", "noaa-rtma-pds", "noaa-urma-pds",
                "noaa-rrfs-ops-pds"]

# repo name (= dynamical dataset id) -> (store bucket, version, NOAA source bucket or None, categories)
STORES = {
    "noaa-gfs-analysis": ("dynamical-noaa-gfs", "v0.1.0", None, ["weather"]),
    "noaa-gfs-analysis-virtual": ("dynamical-noaa-gfs", "v0.1.0", "noaa-gfs-bdp-pds", ["weather"]),
    "noaa-gfs-forecast": ("dynamical-noaa-gfs", "v0.2.7", None, ["weather"]),
    "noaa-gfs-forecast-virtual": ("dynamical-noaa-gfs", "v0.1.0", "noaa-gfs-bdp-pds", ["weather"]),
    "noaa-gefs-analysis": ("dynamical-noaa-gefs", "v0.1.2", None, ["weather"]),
    "noaa-gefs-analysis-0-25-degree-virtual": ("dynamical-noaa-gefs", "v0.1.0", "noaa-gefs-pds", ["weather"]),
    "noaa-gefs-forecast-10-day-0-25-degree-virtual": ("dynamical-noaa-gefs", "v0.1.0", "noaa-gefs-pds", ["weather"]),
    "noaa-gefs-forecast-16-day-0-5-degree-virtual": ("dynamical-noaa-gefs", "v0.1.0", "noaa-gefs-pds", ["weather"]),
    "noaa-gefs-forecast-35-day": ("dynamical-noaa-gefs", "v0.2.0", None, ["weather", "climate"]),
    "noaa-gefs-forecast-35-day-0-5-degree-virtual": ("dynamical-noaa-gefs", "v0.1.0", "noaa-gefs-pds", ["weather", "climate"]),
    "noaa-hrrr-analysis": ("dynamical-noaa-hrrr", "v0.2.0", None, ["weather"]),
    "noaa-hrrr-analysis-virtual": ("dynamical-noaa-hrrr", "v0.1.0", "noaa-hrrr-bdp-pds", ["weather"]),
    "noaa-hrrr-forecast-18-hour-virtual": ("dynamical-noaa-hrrr", "v0.1.0", "noaa-hrrr-bdp-pds", ["weather"]),
    "noaa-hrrr-forecast-48-hour": ("dynamical-noaa-hrrr", "v0.1.0", None, ["weather"]),
    "noaa-rtma-analysis-virtual": ("dynamical-noaa-rtma", "v0.1.0", "noaa-rtma-pds", ["weather"]),
    "noaa-rtma-ru-analysis-virtual": ("dynamical-noaa-rtma", "v0.1.0", "noaa-rtma-pds", ["weather"]),
    "noaa-urma-analysis-virtual": ("dynamical-noaa-urma", "v0.1.0", "noaa-urma-pds", ["weather"]),
    "noaa-rrfs-forecast-18-hour-virtual": ("dynamical-noaa-rrfs", "v0.1.0", "noaa-rrfs-ops-pds", ["weather"]),
    "noaa-rrfs-forecast-84-hour-virtual": ("dynamical-noaa-rrfs", "v0.1.0", "noaa-rrfs-ops-pds", ["weather"]),
    "noaa-rrfs-forecast-sub-hourly-virtual": ("dynamical-noaa-rrfs", "v0.1.0", "noaa-rrfs-ops-pds", ["weather"]),
    "noaa-rrfs-ens-forecast-virtual": ("dynamical-noaa-rrfs-ens", "v0.1.0", "noaa-rrfs-ops-pds", ["weather"]),
    "noaa-refs-forecast-3-hourly-virtual": ("dynamical-noaa-refs", "v0.1.0", "noaa-rrfs-ops-pds", ["weather"]),
    "noaa-refs-forecast-hourly-virtual": ("dynamical-noaa-refs", "v0.1.0", "noaa-rrfs-ops-pds", ["weather"]),
}


def prefix(name: str) -> str:
    return f"{name}/{STORES[name][1]}.icechunk"


async def source_listings(http: ArraylakeHttpClient) -> dict[str, dict]:
    """dynamical's marketplace listings, keyed by our repo name (the listing slug is the dataset id)."""
    out = {}
    page = 1
    while True:
        r = (await http._request("GET", "/exchanges/earthmover/marketplace/listings",
                                 params={"org": "dynamical", "page": page, "size": 100})).json()
        for it in r["items"]:
            if it["org"] == "dynamical" and slugify(it["listing_name"]) in STORES:
                out[slugify(it["listing_name"])] = it
        if page >= r.get("pages", 1):
            return out
        page += 1


def ensure_bucket_configs(c: Client) -> None:
    have = {b.nickname for b in c.list_bucket_configs(ORG)}
    wanted = [(b, "us-west-2", False) for b in sorted({s[0] for s in STORES.values()})]
    wanted += [(b, "us-east-1", True) for b in NOAA_SOURCES]
    for nick, region, virtual_source in wanted:
        if nick not in have:
            c.create_bucket_config(org=ORG, nickname=nick, uri=f"s3://{nick}", region_name=region,
                                   auth_config={"method": "anonymous"})
            print("created bucket config", nick)
        if virtual_source:
            c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=nick, subprefix="", public=True)


def do_import(c: Client) -> None:
    ensure_bucket_configs(c)
    repos = {r.name for r in c.list_repos(ORG)}
    for name, (bucket, version, source, _) in STORES.items():
        if name in repos:
            print("exists", name)
            continue
        vca = {f"s3://{source}/": source} if source else None
        c.import_repo(f"{ORG}/{name}", bucket, prefix(name), authorize_virtual_chunk_access=vca,
                      description=f"dynamical.org {name} {version} (Icechunk store, imported read-only)")
        print("imported", name)


def check(c: Client) -> None:
    """Open each imported repo with xarray and read one value of its first data variable at the latest time."""
    import xarray as xr

    for name in STORES:
        try:
            ds = xr.open_zarr(c.get_repo(f"{ORG}/{name}").readonly_session("main").store, consolidated=False, chunks=None)
            var = next(v for v in ds.data_vars if ds[v].ndim >= 2)
            sel = {d: -1 for d in ds[var].dims}
            for d in ("latitude", "longitude", "x", "y"):
                if d in sel:
                    sel[d] = ds.sizes[d] // 2
            val = ds[var].isel(sel).values
            tdim = next((d for d in ("init_time", "time") if d in ds.coords), None)
            last = str(ds[tdim].values[-1])[:16] if tdim else "?"
            print(f"ok   {name:48} {len(ds.data_vars):3} vars  last {tdim}={last}  {var}={val}")
        except Exception as e:  # noqa: BLE001
            print(f"FAIL {name:48} {type(e).__name__}: {str(e)[:200]}")


async def do_list(c: Client) -> None:
    http = ArraylakeHttpClient(API)
    have = {l["slug"] for l in (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json()}
    sources = await source_listings(http)
    repos = {r.name: r for r in c.list_repos(ORG)}
    for name, (bucket, version, source, categories) in STORES.items():
        src = sources.get(name)
        if src is None:
            print("no source listing for", name)
            continue
        src = (await http._request("GET", f"/exchange-listings/{src['id']}")).json()
        title = src["listing_name"].strip()
        slug = slugify(title)
        if slug in have:
            print("exists:", slug)
            continue
        store = f"s3://{bucket}/{prefix(name)}"
        virtual = f" Chunks are read in place from NOAA's `s3://{source}` bucket." if source else ""
        credit = (
            f"> **Published by {src.get('org_display_name') or src['org']}** as "
            f"[{title}](https://app.earthmover.io/marketplace/{src['id']}) on the Earthmover marketplace. "
            f"This listing points at the publisher's public Icechunk store `{store}`, imported read-only as "
            f"`{ORG}/{name}`, so it updates whenever the publisher updates it.{virtual} "
            f"The description below is the publisher's.\n\n"
        )
        thumb = copy_cover(src["thumbnail_url"], slug) if src.get("thumbnail_url") else None
        body = {
            "status": "published", "listing_name": title, "slug": slug, "description": src["description"],
            "repo_readme": credit + (src.get("repo_readme") or ""), "license_text": src.get("license_text"),
            "thumbnail_url": thumb, "repo_id": str(repos[name].id), "dataset_kind": "icechunk",
            "exchange_id": EXCHANGE_ID, "pricing_model": "free", "categories": categories,
            "subscriber_can_list_objects": True,
        }
        resp = await http._request("POST", f"/orgs/{ORG}/exchange-listings", content=json.dumps(body),
                                   headers={"Content-Type": "application/json"})
        print(resp.status_code, slug, resp.text[:300] if resp.status_code >= 300 else resp.json().get("id"))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    client = Client()
    {"import": lambda: do_import(client), "check": lambda: check(client),
     "list": lambda: asyncio.run(do_list(client))}[cmd]()
