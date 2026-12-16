"""Import NOAA CEFI regional MOM6-COBALT Icechunk repos from NODD, render covers, and list them on our exchange.

NOAA's Changing Ecosystems and Fisheries Initiative (CEFI) publishes its regional ocean and ecosystem model output on
NODD (`s3://noaa-oar-cefi-regional-mom6-pds`, us-east-1, anonymous). The bucket's `arraylake/` prefix already holds
nine Icechunk repos, each with `native` (model grid) and `regrid` (regular lat/lon) groups split by output frequency.
Their chunks are virtual references to the netCDF files in the same bucket. We import each read-only as our own repo
(no copy) and list it with a readme generated from the store's own metadata plus a sea-surface-temperature cover.

Usage:  uv run --project ../deep-sea-mining --with cartopy --with matplotlib python import_cefi.py [import|check|covers|list]
Cover upload needs AWS SSO: aws sso login --profile AdministratorAccess-842143331303
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path

import xarray as xr
import zarr
from arraylake import Client
from arraylake.api_utils import ArraylakeHttpClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from exchange_subscription_listings import API, AWS_PROFILE, EXCHANGE_ID, ORG, STATIC_BUCKET, STATIC_URL  # noqa: E402

BUCKET = "noaa-oar-cefi-regional-mom6-pds"
COVERS = Path(__file__).parent / "covers"

DOMAINS = {
    "nwa12": "Northwest Atlantic (NWA12, 1/12°)",
    "nep10k": "Northeast Pacific (NEP10k, 10 km)",
    "hic6k": "Hawaiian Islands / Pacific Islands (HIC6k, 6 km)",
}
RUNS = {
    "hindcast": "Hindcast: the model forced by observed atmosphere and boundary conditions, reconstructing past ocean state.",
    "seasonal_forecast": "Real-time seasonal forecasts: 10-member ensembles, 12 monthly lead times from each initialization.",
    "seasonal_reforecast": "Seasonal reforecasts: the seasonal forecast system re-run over past decades, used to calibrate "
                           "and skill-assess the real-time forecasts.",
    "decadal_forecast": "Decadal forecasts: 10-member ensembles initialized each January, run out 10 years.",
    "multi_decadal_outlook": "Multi-decadal outlook: projections to 2100 under several climate scenarios.",
}

# our repo name -> (NODD prefix under arraylake/, domain key, run key, categories)
REPOS = {
    "cefi-nwa12-hindcast": ("wkze6hw7_nwa12_hindcast", "nwa12", "hindcast", ["oceanography", "ecology"]),
    "cefi-nwa12-seasonal-forecast": ("d77lkluf_nwa12_seasonal_forecast", "nwa12", "seasonal_forecast", ["oceanography", "ecology"]),
    "cefi-nwa12-seasonal-reforecast": ("sc8i5guz_nwa12_seasonal_reforecast", "nwa12", "seasonal_reforecast", ["oceanography"]),
    "cefi-nwa12-decadal-forecast": ("0ct06m03_nwa12_decadal_forecast", "nwa12", "decadal_forecast", ["oceanography", "climate"]),
    "cefi-nwa12-multi-decadal-outlook": ("sy5lq6rv_nwa12_multi_decadal_outlook", "nwa12", "multi_decadal_outlook", ["oceanography", "climate"]),
    "cefi-nep10k-hindcast": ("wuu59z65_cefi_nep_hindcast_daily", "nep10k", "hindcast", ["oceanography", "ecology"]),
    "cefi-nep10k-seasonal-forecast": ("xg7rd4rc_nep10k_seasonal_forecast", "nep10k", "seasonal_forecast", ["oceanography"]),
    "cefi-nep10k-seasonal-reforecast": ("zp1key62_nep10k_seasonal_reforecast", "nep10k", "seasonal_reforecast", ["oceanography"]),
    "cefi-hic6k-hindcast": ("fzrew0lz_hic6k_hindcast", "hic6k", "hindcast", ["oceanography", "ecology"]),
}


def title(name: str) -> str:
    _, dom, run, _ = REPOS[name]
    return f"NOAA CEFI {DOMAINS[dom].split(' (')[0]} {run.replace('_', ' ')} (MOM6-COBALT)".replace("  ", " ")


def store(c: Client, name: str):
    return c.get_repo(f"{ORG}/{name}").readonly_session("main").store


def groups(st) -> list[str]:
    g = zarr.open_group(st, mode="r")
    return [f"{a}/{b}" for a in ("regrid", "native") if a in g for b in g[a].group_keys() if b != "static"]


def do_import(c: Client) -> None:
    if BUCKET not in {b.nickname for b in c.list_bucket_configs(ORG)}:
        c.create_bucket_config(org=ORG, nickname=BUCKET, uri=f"s3://{BUCKET}", region_name="us-east-1",
                               auth_config={"method": "anonymous"})
        print("created bucket config", BUCKET)
    c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=BUCKET, subprefix="", public=True)
    have = {r.name for r in c.list_repos(ORG)}
    for name, (pfx, *_rest) in REPOS.items():
        if name in have:
            print("exists", name)
            continue
        c.import_repo(f"{ORG}/{name}", BUCKET, f"arraylake/{pfx}", description=f"{title(name)} (NODD Icechunk repo, imported read-only)",
                      authorize_virtual_chunk_access={f"s3://{BUCKET}/": BUCKET})
        print("imported", name)


def sst_field(c: Client, name: str):
    """A 2-D sea-surface temperature field: the latest time, first member/step/scenario."""
    st = store(c, name)
    grp = next(g for g in groups(st) if g.startswith("regrid") and "tos" in zarr.open_group(st, mode="r")[g])
    ds = xr.open_zarr(st, group=grp, consolidated=False, chunks=None)
    sel = {d: 0 for d in ds["tos"].dims if d not in ("lat", "lon")}
    if "time" in sel:
        sel["time"] = -1
    if "scenario" in sel:
        sel["scenario"] = -1
    da = ds["tos"].isel(sel)
    when = str(ds["time"].values[-1])[:10] if "time" in ds else ""
    return da, grp, when


def check(c: Client) -> None:
    for name in REPOS:
        try:
            da, grp, when = sst_field(c, name)
            v = da.values
            print(f"ok   {name:34} {grp:15} {when}  SST {float(xr.DataArray(v).min()):.1f}..{float(xr.DataArray(v).max()):.1f} degC")
        except Exception as e:  # noqa: BLE001
            print(f"FAIL {name}: {type(e).__name__}: {str(e)[:200]}")


def covers(c: Client) -> None:
    import cartopy.crs as ccrs
    import cartopy.feature as cfeature
    import matplotlib.pyplot as plt

    COVERS.mkdir(exist_ok=True)
    for name in REPOS:
        da, _, when = sst_field(c, name)
        lon360 = da["lon"] % 360
        lon180 = ((da["lon"] + 180) % 360) - 180
        # domains that cross the dateline (e.g. HIC6k) are drawn centred on 180 degrees
        central = 180 if float(lon180.max() - lon180.min()) > 300 else 0
        lon = lon360 - 180 if central else lon180
        da = da.assign_coords(lon=lon).sortby("lon")
        proj = ccrs.PlateCarree(central_longitude=central)
        fig = plt.figure(figsize=(8, 6), dpi=150, facecolor="#d9d4c7")  # 4:3, like the listing cards
        ax = fig.add_axes([0, 0, 1, 1], projection=proj)
        ax.set_extent([float(da.lon.min()), float(da.lon.max()), float(da.lat.min()), float(da.lat.max())], crs=proj)
        ax.set_adjustable("datalim")  # fill the frame
        ax.axis("off")
        # regrid/* is a regular lat/lon grid, so imshow (no cartopy cell wrapping, which mis-colours some cells)
        da.plot.imshow(ax=ax, x="lon", y="lat", cmap="RdYlBu_r", robust=True, center=False, add_colorbar=False, transform=proj,
                       origin="lower", interpolation="nearest")
        ax.add_feature(cfeature.LAND.with_scale("50m"), facecolor="#d9d4c7", zorder=2)
        ax.add_feature(cfeature.COASTLINE.with_scale("50m"), linewidth=0.4, zorder=3)
        ax.set_title("")
        if False:  # covers carry no text (user preference); caption kept for reference
          ax.text(0.01, 0.02, f"{title(name)}\nsea-surface temperature, {when}", transform=ax.transAxes, fontsize=8,
                color="black", zorder=4, bbox=dict(facecolor="white", alpha=0.7, edgecolor="none"))
        out = COVERS / f"{name}.png"
        fig.savefig(out, facecolor=fig.get_facecolor())
        plt.close(fig)
        print("rendered", out)


def readme(c: Client, name: str) -> str:
    pfx, dom, run, _ = REPOS[name]
    st = store(c, name)
    rows = []
    for grp in groups(st):
        ds = xr.open_zarr(st, group=grp, consolidated=False, chunks=None)
        t = ds["time"].values if "time" in ds else None
        span = f"{str(t.min())[:10]} to {str(t.max())[:10]} ({len(t)} times)" if t is not None else ""
        dims = ", ".join(f"{k} {v}" for k, v in ds.sizes.items() if k not in ("nv", "bnds"))
        rows.append(f"| `{grp}` | {len(ds.data_vars)} | {span} | {dims} |")
        attrs = ds.attrs
    doi = attrs.get("cefi_data_doi")
    return "\n".join([
        f"NOAA **Changing Ecosystems and Fisheries Initiative (CEFI)** regional ocean model output for the "
        f"**{DOMAINS[dom]}** domain, from MOM6 coupled to the COBALT biogeochemistry model "
        f"(physics, carbonate chemistry, oxygen, nutrients, plankton, fisheries-relevant indicators).",
        "",
        RUNS[run],
        "",
        "| | |", "|---|---|",
        f"| Source | NOAA Open Data Dissemination, `s3://{BUCKET}` (OAR/GFDL with NMFS) |",
        f"| Store | NOAA's own Icechunk repo `s3://{BUCKET}/arraylake/{pfx}`, imported read-only as `{ORG}/{name}` |",
        f"| Ingestion | Virtual references: chunks are read in place from the CEFI netCDF files in the same bucket |",
        f"| Experiment | `{attrs.get('cefi_experiment_name', '?')}`, release `{attrs.get('cefi_release', '?')}` |",
        *( [f"| Data DOI | https://doi.org/{doi} |"] if doi and doi != "N/A" else [] ),
        "| Portal | https://psl.noaa.gov/cefi_portal/ |",
        "",
        "Each output frequency is a group. `regrid/*` is on a regular latitude/longitude grid; `native/*` is on the "
        "model's curvilinear grid (with `native/static` holding grid geometry and bathymetry).",
        "",
        "| Group | Variables | Time | Dimensions |", "|---|---|---|---|", *rows,
        "",
        "```python",
        "import xarray as xr",
        "from arraylake import Client",
        f'repo = Client().get_repo("{ORG}/{name}")',
        f'ds = xr.open_zarr(repo.readonly_session("main").store, group="{groups(st)[0]}", consolidated=False)',
        "```",
    ])


def upload(path: Path) -> str:
    subprocess.run(["aws", "s3", "cp", str(path), f"{STATIC_BUCKET}/{path.name}", "--profile", AWS_PROFILE,
                    "--content-type", "image/png", "--cache-control", "public, max-age=86400", "--only-show-errors"],
                   check=True)
    return f"{STATIC_URL}/{path.name}"


async def do_list(c: Client) -> None:
    http = ArraylakeHttpClient(API)
    existing = (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json()
    license_text = next(l for l in existing if l["slug"] == "trawl-surveys")["license_text"]
    have = {l["slug"] for l in existing}
    repos = {r.name: r for r in c.list_repos(ORG)}
    for name, (_, dom, run, categories) in REPOS.items():
        if name in have:
            print("exists:", name)
            continue
        body = {
            "status": "published", "listing_name": title(name), "slug": name,
            "description": f"NOAA CEFI regional MOM6-COBALT ocean and ecosystem {run.replace('_', ' ')}, "
                           f"{DOMAINS[dom]} (NOAA's Icechunk repo on NODD, virtual references)",
            "repo_readme": readme(c, name), "license_text": license_text,
            "thumbnail_url": upload(COVERS / f"{name}.png"), "repo_id": str(repos[name].id),
            "dataset_kind": "icechunk", "exchange_id": EXCHANGE_ID, "pricing_model": "free",
            "categories": categories, "subscriber_can_list_objects": True,
        }
        r = await http._request("POST", f"/orgs/{ORG}/exchange-listings", content=json.dumps(body),
                                headers={"Content-Type": "application/json"})
        print(r.status_code, name, r.text[:300] if r.status_code >= 300 else r.json().get("id"))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    client = Client()
    {"import": lambda: do_import(client), "check": lambda: check(client), "covers": lambda: covers(client),
     "list": lambda: asyncio.run(do_list(client))}[cmd]()
