"""Exchange listings (with rendered covers) for the Tier 2/3 breadth datasets.

Icechunk repos (virtual refs to NOAA's own Zarr, `zarr-virtual/ingest.py`): noaa-aorc-1km, noaa-nwm-retrospective-3-0,
noaa-wcsd-echograms, noaa-gdp-drifters. Iceberg namespaces (`observations/`): station_observations, severe_weather,
upper_air. Covers are drawn from the data itself and uploaded to the static bucket; readmes include a generated
summary (groups or tables with sizes). Published, free, CC0 (license text from the "trawl-surveys" listing).

Usage:  uv run --project zarr-virtual --with cartopy --with matplotlib --with "pyiceberg[pyarrow,pyiceberg-core]" \
            python breadth_listings.py [cover|list] [slug ...]
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import xarray as xr
import zarr
from arraylake import Client
from arraylake.api_utils import ArraylakeHttpClient

from exchange_subscription_listings import API, AWS_PROFILE, EXCHANGE_ID, ORG, STATIC_BUCKET, STATIC_URL

COVERS = Path(__file__).parent / "covers"
client = Client()


def repo_store(name: str):
    return client.get_repo(f"{ORG}/{name}").readonly_session("main").store


def iceberg(ns: str, table: str):
    return client.get_iceberg(ORG).load_table((ns, table))


def figure(dark: bool = False):
    import matplotlib.pyplot as plt

    fig = plt.figure(figsize=(8, 6), dpi=150, facecolor="#0b1020" if dark else "white")  # 4:3, like the listing cards
    return plt, fig


def map_axes(fig, extent, dark=False, central=0):
    import cartopy.crs as ccrs
    import cartopy.feature as cfeature

    ax = fig.add_axes([0, 0, 1, 1], projection=ccrs.PlateCarree(central_longitude=central))
    ax.set_extent(extent, crs=ccrs.PlateCarree())
    ax.set_adjustable("datalim")  # grow the map to fill the frame instead of letterboxing
    ax.add_feature(cfeature.LAND.with_scale("50m"), facecolor="#1c2333" if dark else "#e6e2d6", zorder=0)
    ax.add_feature(cfeature.OCEAN.with_scale("50m"), facecolor="#0b1020" if dark else "#f7f9fb", zorder=0)
    ax.add_feature(cfeature.COASTLINE.with_scale("50m"), linewidth=0.3, edgecolor="#55607a" if dark else "#777", zorder=1)
    ax.axis("off")
    return ax, ccrs.PlateCarree()


def label(ax, text, dark=False):
    """Covers carry no text (user preference, 2026-12-16): captions are kept in the code as documentation only."""
    return
    ax.text(0.01, 0.02, text, transform=ax.transAxes, fontsize=8, color="white" if dark else "black", zorder=10,
            bbox=dict(facecolor="#0b1020" if dark else "white", alpha=0.6, edgecolor="none"))


def save(plt, fig, slug):
    COVERS.mkdir(exist_ok=True)
    out = COVERS / f"{slug}.png"
    fig.savefig(out, facecolor=fig.get_facecolor())  # whole 4:3 figure, no tight crop
    plt.close(fig)
    print("rendered", out)


# ---------------------------------------------------------------- covers

def cover_aorc(slug):
    ds = xr.open_zarr(repo_store("noaa-aorc-1km"), group="2024", consolidated=False, chunks=None)
    t = 24 * 197 + 20  # 2024-07-16 20Z: afternoon heat over the western US
    da = ds["TMP_2maboveground"].isel(time=t, latitude=slice(1792, 3328), longitude=slice(256, 2304))
    plt, fig = figure()
    ax, pc = map_axes(fig, [float(da.longitude.min()), float(da.longitude.max()), float(da.latitude.min()),
                            float(da.latitude.max())])
    da.plot.imshow(ax=ax, transform=pc, cmap="inferno", robust=True, add_colorbar=False, origin="lower")
    ax.set_title("")
    label(ax, f"NOAA AORC 1 km 2 m temperature, {str(ds.time.values[t])[:13]}Z")
    save(plt, fig, slug)


def cover_nwm(slug):
    ds = xr.open_zarr(repo_store("noaa-nwm-retrospective-3-0"), group="CONUS/chrtout", consolidated=False, chunks=None)
    lat, lon, order = ds["latitude"].values, ds["longitude"].values, ds["order"].values
    keep = order >= 3
    plt, fig = figure(dark=True)
    ax, pc = map_axes(fig, [-125, -66.5, 24, 50], dark=True)
    ax.scatter(lon[keep], lat[keep], s=(order[keep] - 2) ** 1.6 * 0.02, c=order[keep], cmap="GnBu", vmin=2, vmax=10,
               linewidths=0, transform=pc, rasterized=True)
    label(ax, f"NOAA National Water Model v3.0: {keep.sum():,} CONUS river reaches of stream order 3+", dark=True)
    save(plt, fig, slug)


def cover_wcsd(slug):
    g = "Henry_B._Bigelow/HB0707"
    ds = xr.open_zarr(repo_store("noaa-wcsd-echograms"), group=g, consolidated=False, chunks=None)
    sv = ds["Sv"].isel(frequency=0, depth=slice(0, 1500), time=slice(20000, 40000))
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1])
    img = sv.values[:, ::4]
    img = img[~np.all(np.isnan(img), axis=1)]  # drop depths below the deepest sample
    ax.imshow(img, aspect="auto", cmap="viridis", vmin=-80, vmax=-30, interpolation="nearest")
    ax.axis("off")
    label(ax, f"NOAA NCEI water-column sonar: EK60 echogram, {g.replace('_', ' ').replace('/', ' cruise ')}, "
              f"{int(ds.frequency.values[0] / 1000)} kHz", dark=True)
    save(plt, fig, slug)


def cover_gdp(slug):
    ds = xr.open_zarr(repo_store("noaa-gdp-drifters"), group="6hourly", consolidated=False, chunks=None)
    lat, lon = ds["lat"].values, ds["lon"].values
    step = 5
    plt, fig = figure(dark=True)
    ax, pc = map_axes(fig, [-180, 180, -75, 80], dark=True)
    ax.scatter(lon[::step], lat[::step], s=0.02, c="#5ec8ff", alpha=0.25, linewidths=0, transform=pc, rasterized=True)
    label(ax, f"NOAA Global Drifter Program: {len(lat):,} six-hourly drifter positions", dark=True)
    save(plt, fig, slug)


def cover_ghcn(slug):
    st = iceberg("station_observations", "ghcn_daily_inventory").scan(row_filter="element == 'PRCP'").to_pandas()
    st["years"] = st.last_year - st.first_year + 1
    st = st.sort_values("years")
    plt, fig = figure(dark=True)
    ax, pc = map_axes(fig, [-180, 180, -60, 80], dark=True)
    ax.scatter(st.longitude, st.latitude, s=0.4, c=st.years, cmap="plasma", vmin=1, vmax=120, linewidths=0,
               transform=pc, rasterized=True)
    label(ax, f"NOAA GHCN-Daily: {len(st):,} precipitation stations, coloured by years of record", dark=True)
    save(plt, fig, slug)


def cover_severe(slug):
    df = iceberg("severe_weather", "ibtracs").scan(row_filter="season >= 1980",
                                                  selected_fields=("sid", "lat", "lon", "usa_wind", "wmo_wind")).to_pandas()
    df["wind"] = df.usa_wind.fillna(df.wmo_wind)
    plt, fig = figure(dark=True)
    ax, pc = map_axes(fig, [-180, 180, -60, 65], dark=True)
    df["lon"] = ((df.lon + 180) % 360) - 180
    xs, ys = [], []
    for _, tr in df.groupby("sid"):  # one polyline per storm, broken where it crosses the dateline
        x, y = tr.lon.to_numpy(), tr.lat.to_numpy()
        jump = np.where(np.abs(np.diff(x)) > 180)[0] + 1
        xs += [np.insert(x, jump, np.nan), [np.nan]]
        ys += [np.insert(y, jump, np.nan), [np.nan]]
    ax.plot(np.concatenate(xs), np.concatenate(ys), color="#ffb347", linewidth=0.15, alpha=0.35, transform=pc)
    strong = df[df.wind >= 96]  # category 3+
    ax.scatter(strong.lon, strong.lat, s=0.3, c="#ff3b3b", linewidths=0, transform=pc, rasterized=True)
    label(ax, f"IBTrACS: {df.sid.nunique():,} tropical cyclone tracks since 1980 (red: major hurricane strength)", dark=True)
    save(plt, fig, slug)


def cover_igra(slug):
    snd = iceberg("upper_air", "igra_soundings").scan(selected_fields=("station", "latitude", "longitude")).to_pandas()
    agg = snd.groupby("station").agg(lat=("latitude", "median"), lon=("longitude", "median"), n=("station", "size"))
    plt, fig = figure(dark=True)
    ax, pc = map_axes(fig, [-180, 180, -80, 85], dark=True)
    ax.scatter(agg.lon, agg.lat, s=np.clip(agg.n / 40, 1, 40), c="#7cf0c4", alpha=0.7, linewidths=0, transform=pc)
    label(ax, f"NOAA IGRA: {len(snd):,} radiosonde launches from {len(agg)} stations in 2026", dark=True)
    save(plt, fig, slug)


def cover_deepdata(slug):
    occ = iceberg("isa_deepdata", "occurrences").scan(
        selected_fields=("decimalLatitude", "decimalLongitude", "contractor")).to_pandas()
    occ = occ.drop_duplicates()
    plt, fig = figure(dark=True)
    ax, pc = map_axes(fig, [-160, -110, 2, 22], dark=True)
    top = occ.contractor.value_counts().index[:10]
    cmap = plt.get_cmap("tab10")
    for i, c in enumerate(top):
        d = occ[occ.contractor == c]
        ax.scatter(d.decimalLongitude, d.decimalLatitude, s=14, color=cmap(i), alpha=0.8, linewidths=0, transform=pc,
                   label=c[:38])
    label(ax, "ISA DeepData: seabed exploration contractors' biological sampling sites, Clarion-Clipperton Zone", dark=True)
    save(plt, fig, slug)


def cover_video_monitoring(slug):
    import io

    import matplotlib.image as mpimg
    import obstore
    from matplotlib.patches import Rectangle

    a = iceberg("video_monitoring", "mace_annotations").scan().to_pandas()
    f = iceberg("video_monitoring", "mace_frames").scan().to_pandas()
    per = a.groupby(["clip", "frame_in_clip"]).category.agg(salmon=lambda c: (c == "Salmon").sum(), n="size")
    best = per[per.n <= 20].sort_values(["salmon", "n"], ascending=False).index[0]  # most salmon, uncluttered
    fr = f[(f["clip"] == best[0]) & (f.frame_in_clip == best[1])].iloc[0]  # f.clip is DataFrame.clip()
    store = obstore.store.GCSStore("nmfs_odp_afsc", skip_signature=True)
    img = mpimg.imread(io.BytesIO(bytes(obstore.get(store, fr.png_path.split("nmfs_odp_afsc/")[1]).bytes())), format="png")
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1])
    img = img[:-48, 160:-160]  # drop the DVR clock burned into the bottom-left, crop to ~4:3
    for _, b in a[(a["clip"] == best[0]) & (a.frame_in_clip == best[1])].iterrows():
        col = "#ff4d6d" if b.category == "Salmon" else "#5ec8ff"
        ax.add_patch(Rectangle((b.x - 160, b.y), b.width, b.height, fill=False, edgecolor=col, linewidth=1.5))
    ax.imshow(img, aspect="auto")
    ax.set_xlim(0, img.shape[1])
    ax.set_ylim(img.shape[0], 0)
    ax.axis("off")
    label(ax, f"AFSC trawl camera, manual annotations: salmon (red) and pollock (blue), clip {best[0]}", dark=True)
    save(plt, fig, slug)


def cover_deep_sea(slug):
    from concurrent.futures import ThreadPoolExecutor

    import cartopy.crs as ccrs
    import cartopy.feature as cfeature
    import virtual_tiff  # noqa: F401  registers the TIFF codecs with zarr (no entry point)
    from matplotlib.patches import Polygon
    from pyproj import Transformer

    st = repo_store("deep-sea-minerals")
    root = zarr.open_group(st, mode="r")
    var = {"mb_cog": "depth", "sasi_4cm_flt_cog": "intensity", "cathx_cog": "rgba"}
    paths = [f"{p}/{l}/{f}/{v}" for p, v in var.items() for l in root[p].group_keys() for f in root[f"{p}/{l}"].group_keys()]

    def footprint(path):  # lon/lat corners from the GeoTIFF tie point, pixel scale and shape (metadata only)
        a = zarr.open_array(st, path=path, mode="r")
        (sx, sy), (tx, ty) = a.attrs["model_pixel_scale"][:2], a.attrs["model_tiepoint"][3:5]
        ny, nx = a.shape[-2:]
        to = Transformer.from_crs(int(a.attrs["projected_type"]), 4326, always_xy=True)
        xs, ys = [tx, tx + nx * sx, tx + nx * sx, tx], [ty, ty, ty - ny * sy, ty - ny * sy]
        return path.split("/")[0], np.column_stack(to.transform(xs, ys))

    with ThreadPoolExecutor(32) as ex:
        polys = list(ex.map(footprint, paths))
    allpts = np.vstack([p for _, p in polys])
    lon0, lon1, lat0, lat1 = allpts[:, 0].min(), allpts[:, 0].max(), allpts[:, 1].min(), allpts[:, 1].max()
    pc = ccrs.PlateCarree()
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1], projection=pc)
    ax.set_extent([lon0 - 0.2, lon1 + 0.2, lat0 - 0.2, lat1 + 0.2], crs=pc)
    ax.set_adjustable("datalim")  # fill the 4:3 frame
    ax.add_feature(cfeature.OCEAN.with_scale("10m"), facecolor="#0b1020")
    ax.add_feature(cfeature.LAND.with_scale("10m"), facecolor="#3a4560", zorder=2)
    ax.axis("off")
    style = {"mb_cog": ("#5ec8ff", 0.35, 0.5), "sasi_4cm_flt_cog": ("#ffb347", 0.7, 0.8), "cathx_cog": ("#ff4d6d", 1.0, 1.6)}
    for prod in ["mb_cog", "sasi_4cm_flt_cog", "cathx_cog"]:
        col, alpha, lw = style[prod]
        for k, p in polys:
            if k == prod:
                ax.add_patch(Polygon(p, closed=True, facecolor=col, edgecolor=col, alpha=alpha, linewidth=lw,
                                     transform=pc, zorder=3))
    save(plt, fig, slug)


def deep_sea_summary() -> str:
    root = zarr.open_group(repo_store("deep-sea-minerals"), mode="r")
    rows = []
    names = {"mb_cog": "Multibeam bathymetry, `depth` (m, float32, 0.5 m)",
             "sasi_4cm_flt_cog": "Synthetic aperture sonar, `intensity` (dB, float32, 4 cm)",
             "cathx_cog": "CathX seafloor camera strips, `rgba` (uint8, band/y/x, 4.5 mm)"}
    for prod, desc in names.items():
        lines = sorted(root[prod].group_keys())
        n = sum(len(list(root[f"{prod}/{l}"].group_keys())) for l in lines)
        rows.append(f"| `{prod}` | {desc} | {len(lines)} ({', '.join(lines[:6])}{', ...' if len(lines) > 6 else ''}) | {n} |")
    return "\n".join(["| Product | Contents | Survey lines | Groups |", "|---|---|---|---|", *rows])


def cover_spear(slug):
    import cartopy.crs as ccrs

    ds = xr.open_zarr(repo_store("gfdl-spear-large-ensembles"), group="historical/day", consolidated=False, chunks=None,
                         decode_times=False)  # julian calendar: no need for cftime here
    pr = ds["pr"].isel(member_id=0, time=-200) * 86400  # mm/day
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1], projection=ccrs.Robinson(central_longitude=200))
    ax.set_global()
    ax.set_facecolor("#0b1020")
    pr.where(pr > 0.3).plot.pcolormesh(ax=ax, x="lon", y="lat", transform=ccrs.PlateCarree(), cmap="cool", vmin=0.3,
                                       vmax=40, norm=__import__("matplotlib.colors", fromlist=["LogNorm"]).LogNorm(0.3, 40),
                                       add_colorbar=False, rasterized=True)
    ax.coastlines(linewidth=0.3, color="#8892aa")
    ax.set_title("")
    ax.spines["geo"].set_visible(False)
    fig.patch.set_alpha(1)
    save(plt, fig, slug)


def cover_nexrad(slug):
    st = repo_store("nexrad-klot")
    root = zarr.open_group(st, mode="r")
    best = None
    for vcp in root.group_keys():
        z = root[f"{vcp}/sweep_0/DBZH"]
        for t in range(0, z.shape[0], max(1, z.shape[0] // 12)):
            v = z[t]
            score = np.nanmean(v > 25)
            if best is None or score > best[0]:
                best = (score, vcp, t)
    _, vcp, t = best
    g = root[f"{vcp}/sweep_0"]
    v = g["DBZH"][t]
    az = np.deg2rad(g["azimuth"][:])
    rng = g["range"][:] / 1000
    r, a = np.meshgrid(rng, az)
    x, y = r * np.sin(a), r * np.cos(a)
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_facecolor("#0b1020")
    ax.pcolormesh(x, y, np.where(v > 5, v, np.nan), cmap="turbo", vmin=5, vmax=60, shading="auto", rasterized=True)
    lim = rng.max() * 0.75
    ax.set_xlim(-lim * 4 / 3, lim * 4 / 3)
    ax.set_ylim(-lim, lim)
    ax.set_aspect("equal")
    ax.axis("off")
    save(plt, fig, slug)


def cover_sanctsound(slug):
    g = zarr.open_group(repo_store("sanctsound"), mode="r")["CI01_01/sound_levels"]
    psd = g["psd"][:]
    f = g["frequency_psd"][:]
    keep = (f >= 20) & (f <= 20000)
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1])
    spec = psd[:, keep] - np.nanmedian(psd[:, keep], axis=0)  # dB above each frequency's median: shows the events
    ax.pcolormesh(np.arange(psd.shape[0]), f[keep], spec.T, cmap="magma", vmin=-3, vmax=15, shading="auto",
                  rasterized=True)
    ax.set_yscale("log")
    ax.axis("off")
    save(plt, fig, slug)


def cover_gk2a(slug):
    ds = xr.open_zarr(repo_store("gk2a-ami-full-disk"), group="2km", consolidated=False, chunks=None, mask_and_scale=False)
    dn = ds["ir105"].sel(time="2026-12-10T03:00").values.astype("f4")  # midday over East Asia
    dn[dn >= 16383] = np.nan  # fill / off-disk
    lo, hi = np.nanpercentile(dn, [2, 99.7])
    img = np.clip((dn - lo) / (hi - lo), 0, 1)  # gain < 0: high DN = cold cloud tops = bright
    plt, fig = figure(dark=True)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_facecolor("#000000")
    fig.patch.set_facecolor("#000000")
    ax.imshow(img, cmap="bone", interpolation="antialiased")
    n = img.shape[0]
    ax.set_xlim(-n * 1 / 6, n * 7 / 6)  # centre the disk in the 4:3 frame
    ax.axis("off")
    save(plt, fig, slug)


# ---------------------------------------------------------------- readmes

def repo_summary(name: str) -> str:
    root = zarr.open_group(repo_store(name), mode="r")
    rows = []
    for path, g in sorted(root.members(max_depth=None)):
        if not isinstance(g, zarr.Group) or any(isinstance(v, zarr.Group) for _, v in g.members()):
            continue
        arrays = list(g.array_keys())
        if not arrays:
            continue
        big = max((g[a] for a in arrays), key=lambda a: a.size)
        rows.append(f"| `{path}` | {len(arrays)} | `{big.name.split('/')[-1]}` {tuple(big.shape)} |")
    return "\n".join(["| Group | Arrays | Largest array |", "|---|---|---|", *rows])


def table_summary(ns: str) -> str:
    cat = client.get_iceberg(ORG)
    rows = []
    for _, t in sorted(cat.list_tables(ns)):
        tbl = cat.load_table((ns, t))
        snap = tbl.current_snapshot()
        n = int(snap.summary["total-records"]) if snap and snap.summary and "total-records" in snap.summary.additional_properties else None
        rows.append(f"| `{ns}.{t}` | {n:,} | {len(tbl.schema().fields)} | {tbl.properties.get('comment', '')} |")
    return "\n".join(["| Table | Rows | Columns | Description |", "|---|---|---|---|", *rows])


VIRTUAL_NOTE = ("Ingestion: **virtual references** (VirtualiZarr `ZarrParser`): every chunk is read in place from "
                "NOAA's own Zarr store on NODD; nothing was copied. Each source store is one group.")

LISTINGS = {
    "noaa-aorc-1km": dict(
        kind="icechunk", repo="noaa-aorc-1km", cover=cover_aorc, categories=["weather", "hydrology"],
        name="NOAA AORC 1 km Hourly Forcing, 1979–present",
        description="Analysis of Record for Calibration: 1 km hourly CONUS precipitation, temperature, humidity, "
                    "wind, radiation and pressure (virtual refs to NOAA's Zarr on NODD)",
        intro="NOAA NWS Office of Water Prediction **Analysis of Record for Calibration (AORC) v1.1**: gridded hourly "
              "near-surface weather over CONUS at ~1 km (4201 x 8401), the forcing used to calibrate the National "
              "Water Model. Eight variables: precipitation, 2 m temperature and specific humidity, 10 m winds, "
              "surface pressure, downward short- and long-wave radiation.\n\n"
              "| | |\n|---|---|\n| Source | `s3://noaa-nws-aorc-v1-1-1km/<year>.zarr` (NODD) |\n"
              f"| Ingestion | {VIRTUAL_NOTE} One group per year (chunk grids don't align across years). |"),
    "noaa-nwm-retrospective-3-0": dict(
        kind="icechunk", repo="noaa-nwm-retrospective-3-0", cover=cover_nwm, categories=["hydrology"],
        name="NOAA National Water Model v3.0 Retrospective",
        description="44 years (1979–2023) of hourly NWM v3.0 streamflow, land surface, groundwater, lake and forcing "
                    "output for CONUS, Alaska, Hawaii and Puerto Rico (virtual refs to NOAA's Zarr on NODD)",
        intro="NOAA **National Water Model v3.0 retrospective** simulation: hourly hydrologic model output for 2.7 "
              "million CONUS river reaches plus 1 km land-surface and 250 m routing grids, and the same for Alaska, "
              "Hawaii and Puerto Rico.\n\n"
              "| | |\n|---|---|\n| Source | `s3://noaa-nwm-retrospective-3-0-pds/<region>/zarr/` (NODD, NWS OWP) |\n"
              f"| Ingestion | {VIRTUAL_NOTE} Groups are `<region>/<output>` (chrtout = channel routing/streamflow, "
              "ldasout = land surface, gwout = groundwater, lakeout = reservoirs, rtout = terrain routing, "
              "forcing_* = meteorological forcing). |"),
    "noaa-wcsd-echograms": dict(
        kind="icechunk", repo="noaa-wcsd-echograms", cover=cover_wcsd, categories=["oceanography", "ecology"],
        name="NOAA Water-Column Sonar Echograms (EK60, Level 2)",
        description="Calibrated Sv echograms from 68 NOAA fisheries survey cruises on 7 ships (virtual refs to "
                    "NOAA NCEI's Zarr on NODD)",
        intro="NOAA NCEI **Water-Column Sonar Data**: Simrad EK60 split-beam echosounder data from NOAA fisheries "
              "acoustic surveys, processed (by the echofish pipeline) into calibrated volume backscattering strength "
              "(Sv, dB) on a depth x time x frequency grid, with position, bottom depth and ship speed.\n\n"
              "| | |\n|---|---|\n| Source | `s3://noaa-wcsd-zarr-pds/level_2/<ship>/<cruise>/EK60/` (NODD) |\n"
              f"| Ingestion | {VIRTUAL_NOTE} Groups are `<ship>/<cruise>`. |"),
    "noaa-gdp-drifters": dict(
        kind="icechunk", repo="noaa-gdp-drifters", cover=cover_gdp, categories=["oceanography"],
        name="NOAA Global Drifter Program Trajectories",
        description="Hourly (197M obs, v2.01.1) and 6-hourly (49M obs) surface drifter positions, velocities and SST "
                    "as ragged arrays (virtual refs to NOAA AOML's Zarr on NODD)",
        intro="NOAA AOML **Global Drifter Program**: positions, near-surface velocities and sea-surface temperature "
              "from ~20,000 satellite-tracked surface drifting buoys since 1979, with uncertainty estimates. Stored as "
              "contiguous ragged arrays: `traj`-dimensioned per-drifter metadata and `obs`-dimensioned observations, "
              "linked by `rowsize` (see [CloudDrift](https://clouddrift.org)).\n\n"
              "| | |\n|---|---|\n| Source | `s3://noaa-oar-hourly-gdp-pds` (NODD): `latest/gdp-v2.01.1.zarr`, "
              "`experimental/gdp6h_ragged_may25.zarr` |\n"
              f"| Ingestion | {VIRTUAL_NOTE} |"),
    "isa-deepdata": dict(
        kind="iceberg", namespace="isa_deepdata", cover=cover_deepdata, categories=["oceanography", "ecology"],
        name="ISA DeepData: Deep-Sea Mining Contractor Environmental Data",
        description="201,000 biological and environmental records that 15 seabed-mining exploration contractors "
                    "reported to the International Seabed Authority (2004–2024, Clarion-Clipperton Zone), as Iceberg tables",
        license_text=("Creative Commons Attribution 4.0 International (CC BY 4.0), as published by the International "
                      "Seabed Authority through OBIS (individual records state CC BY 3.0 IGO). Reuse requires "
                      "attribution: cite each dataset's `citation` from `isa_deepdata.datasets`, e.g. \"Nauru Ocean "
                      "Resources Inc., (2022). NORIPMN12022 Env Template BIO. Available: DeepData, International "
                      "Seabed Authority https://data.isa.org.jm/\". Access is also subject to the ISA website terms of "
                      "use: https://www.isa.org.jm/authority/term-and-conditions-use-international-seabed-authority-website"),
        intro="**DeepData** is the International Seabed Authority's database of the environmental data that deep-sea "
              "mining exploration contractors must report under their ISA contracts: companies such as Nauru Ocean "
              "Resources (The Metals Company), UK Seabed Resources, Tonga Offshore Mining and Global Sea Mineral "
              "Resources, and state agencies from Germany (BGR), France (IFREMER), China, Korea, Japan and Russia. "
              "This is the *industry and international partner* data that sits alongside NOAA's own survey data "
              "(see the deep-sea-minerals repo) for the Deep Sea Mining use case.\n\n"
              "The public biological and environmental records are loaded from DeepData's publication on OBIS "
              "(the [OBIS ISA node](https://obis.org/node/9d2d95be-32eb-4d81-8911-32cb8bc641c8)): 153 datasets, "
              "201,323 occurrence records of 931 species (2,860 taxa) from 2004 to 2024, nearly all in the "
              "Clarion-Clipperton Zone at ~4,000–5,000 m. Geological (nodule) data in DeepData is largely "
              "confidential and not included.\n\n"
              "- `datasets`: contractor, title, record count, licence, **citation** (required for attribution), abstract, footprint\n"
              "- `occurrences`: taxon, position, depth, date, sampling protocol, OBIS QC flags; partitioned by contractor\n"
              "- `measurements`: extended measurements attached to records (abundance, size, sediment/water properties)\n\n"
              "Known issues (Rabone et al. 2023, *Database*): duplicated datasets, missing unique identifiers and "
              "taxonomic quality problems in the source; records are loaded as published."),
    "trawl-camera-annotations": dict(
        kind="iceberg", namespace="video_monitoring", cover=cover_video_monitoring, categories=["oceanography", "ecology"],
        name="Alaska Pollock Trawl Camera: Manual Annotations and AI Detections",
        description="Human-drawn salmon/pollock bounding boxes on 17,000 trawl-camera frames and YOLO11n detections "
                    "on every frame of 8.5 h of tow video, joined to the video repo, as Iceberg tables",
        intro="The analysis layer for the **Alaska Pollock Trawl Camera Video** listing (Icechunk repo "
              "`noaa-ocio-poc/trawl-camera-video`): NOAA AFSC's Midwater Assessment and Conservation Engineering "
              "program filmed inside pollock trawls to detect salmon bycatch automatically "
              "([Wilson et al. 2025](https://doi.org/10.1093/icesjms/fsaf168)).\n\n"
              "- **Manual analysis**: `mace_annotations` holds every human-drawn box (CVAT, COCO format) from 184 "
              "annotated clips: category, pixel box, track id, and the annotators' clustered / poor-visibility / "
              "occluded / keyframe flags; `mace_frames` holds the 16,998 annotated frames with their image tags "
              "and PNG paths. `annotation_id` and `track_id` are unique within a clip.\n"
              "- **AI analysis**: `mace_tow_detections` holds the study's best model's (YOLO11n) output on every frame "
              "of the 52 full tow videos, as published: the top 100 candidate boxes per frame, so filter on "
              "`confidence`. `video_index` and `video_time` locate each detection's frame in the video repo "
              "(group `tow<NN>`, dimension `time`); frames the repo drops (each file's repeated first second) have "
              "null `video_index`.\n\n"
              "Source: `gs://nmfs_odp_afsc/RACE/MACE/salmon_pollock_object_detection/` (NOAA NODD).\n\n"
              "```python\n"
              "from arraylake import Client\n"
              "cat = Client().get_iceberg(\"noaa-ocio-poc\")\n"
              "salmon = cat.load_table((\"video_monitoring\", \"mace_tow_detections\")).scan(\n"
              "    row_filter=\"tow == 16 and category == 'Salmon' and confidence >= 0.5\").to_pandas()\n"
              "```"),
    "deep-sea-minerals": dict(
        kind="icechunk", repo="deep-sea-minerals", cover=cover_deep_sea, categories=["oceanography", "earth_observation"],
        summary=deep_sea_summary,
        name="NOAA Deep-Sea Minerals Survey: Bathymetry, Sonar and Seafloor Imagery",
        description="NOAA's 2026 critical-minerals seafloor survey east of American Samoa: multibeam bathymetry, synthetic "
                    "aperture sonar and CathX seafloor camera strips, 973 COGs read in place (virtual references)",
        intro="NOAA **Marine Critical Minerals** survey OPR-T900-KR-26 (H14280/H14281) in the South Pacific "
              "east of American Samoa (~12–17°S, 165–169°W; mostly UTM zone 3S), ~5,000–5,700 m deep: the seafloor "
              "data products NOAA published on NODD "
              "(`gs://noaa-deep-sea-minerals/data_products`) as Cloud-Optimized GeoTIFFs.\n\n"
              "| | |\n|---|---|\n"
              "| Ingestion | **Virtual references** ([virtual-tiff](https://github.com/virtual-zarr/virtual-tiff) "
              ">= 0.5.1): every 512x512 tile is read in place from NOAA's COGs; nothing was copied |\n"
              "| Layout | One group per source COG, `/<product>/<survey line>/<file>`, full resolution (overviews omitted) |\n"
              "| Coordinates | `x`, `y` pixel centres in UTM metres and a CF `spatial_ref` (EPSG:32703, a few files 32702); "
              "source GeoTIFF tags kept as attributes |\n"
              "| Scope | All bathymetry, plus sonar and imagery for survey blocks 02 and 03 (973 of ~9,300 COGs). "
              "The full survey is a collection of thousands of arrays: a natural fit for Icechunk 3 "
              "[data collections](https://www.earthmover.io/blog/icechunk-data-collections-preview) |\n\n"
              "Reading needs virtual-tiff installed **and imported** (importing it registers the codecs that decode "
              "the TIFF tiles): `pip install \"virtual-tiff>=0.5.1\"`, then\n\n"
              "```python\nimport virtual_tiff  # registers the codecs\nimport xarray as xr\nfrom arraylake import Client\n"
              "repo = Client().get_repo(\"noaa-ocio-poc/deep-sea-minerals\")\n"
              "ds = xr.open_zarr(repo.readonly_session(\"main\").store, "
              "group=\"cathx_cog/02a/H14280_CathxC-02a2001c-00\", consolidated=False)\n```\n\nFor the industry/international side of deep-sea mining, contractors' reported environmental data from the international seabed (Clarion-Clipperton Zone, a different region) is in the **ISA DeepData** listing."),
    "gk2a-ami-full-disk": dict(
        kind="icechunk", repo="gk2a-ami-full-disk", cover=cover_gk2a, categories=["weather", "earth_observation"],
        name="GK-2A AMI Full Disk Imagery (Korea, KMA)",
        description="All 16 bands of Korea's GK-2A geostationary imager over East Asia and the West Pacific, every 10 min, "
                    "2026-11-15 to 2026-12-14 (international partner data via NOAA NODD, virtual references)",
        intro="**GEO-KOMPSAT-2A (GK-2A)** is the Korea Meteorological Administration's geostationary weather satellite "
              "at 128.2°E. Its Advanced Meteorological Imager (AMI) is the same class of instrument as GOES ABI. This "
              "repo holds the Level 1B full-disk imagery produced by KMA's National Meteorological Satellite Center and "
              "redistributed by NOAA's Open Data Dissemination program: **international partner data, processed "
              "externally**, laid out like the `goes19` repo so the two satellites can be used side by side.\n\n"
              "| | |\n|---|---|\n"
              "| Source | `s3://noaa-gk2a-pds/AMI/L1B/FD/` (NODD), one netCDF4 file per band per 10-minute scan |\n"
              "| Period | 2026-11-15 00:00 to 2026-12-14 23:50 UTC: 4,255 scans (the 65 missing are scheduled 06:00/23:50 "
              "housekeeping slots), 68,080 files, 4.04 TB |\n"
              "| Ingestion | **Virtual references**: chunks are read in place from NOAA's bucket. Six scans that KMA "
              "wrote as single uncompressed blocks are stored natively in the same arrays, so the cube has no gaps |\n"
              "| Layout | Groups `2km` (12 bands), `1km` (vi004, vi005, vi008), `500m` (vi006); each `(time, y, x)` |\n"
              "| Values | Raw counts (uint16, fill 65535). Radiance = `<band>_dn_to_radiance_gain` x DN + "
              "`<band>_dn_to_radiance_offset` (per scan); emissive bands also carry `<band>_teff_to_tbb_c0..c2` |\n"
              "| Coordinates | `x`, `y` fixed-grid scan angles (rad) and a CF `geostationary` grid mapping `gk2a_projection` |\n"
              "| Validation | pandera schemas on every file and batch, codec/attribute checks, and 31 sampled windows "
              "bit-exact against the source files |"),
    "ghcn-daily": dict(
        kind="iceberg", namespace="station_observations", cover=cover_ghcn, categories=["weather", "climate"],
        name="GHCN-Daily Station Observations",
        description="~3 billion daily max/min temperature, precipitation, snow and other values from 130,000 "
                    "weather stations worldwide, 1750–present, as Iceberg tables",
        intro="NOAA NCEI **Global Historical Climatology Network – Daily (GHCN-Daily)**: daily land surface station "
              "observations from ~130,000 stations in 180 countries. Values are in the source units (tenths of "
              "degC, tenths of mm, mm). `ghcn_daily` is partitioned by year and element (TMAX, TMIN, PRCP, SNOW, "
              "SNWD and ~60 others); quality flags (`q_flag`) are kept as published.\n\n"
              "Source: `s3://noaa-ghcn-pds/parquet/by_year` and the station/inventory text files (NODD)."),
    "severe-weather": dict(
        kind="iceberg", namespace="severe_weather", cover=cover_severe, categories=["weather", "climate"],
        name="NOAA Storm Events and IBTrACS Hurricane Tracks",
        description="Every US storm event since 1950 (2M events with deaths, injuries and damage) and every tropical "
                    "cyclone track point on record (IBTrACS), as Iceberg tables",
        intro="Two NOAA NCEI severe-weather records:\n\n"
              "- **Storm Events Database** (1950–present): tornadoes, hail, flash floods, hurricanes and ~50 other "
              "event types in the US, with deaths, injuries, damage, narratives and locations. Latest NCEI issue of "
              "each year. Times are local standard time.\n"
              "- **IBTrACS v04r01**: every 3-hourly best-track point of every tropical cyclone worldwide (1842–present) "
              "with each agency's position, wind and pressure estimates. Partitioned by basin."),
    "radiosonde-soundings-igra": dict(
        kind="iceberg", namespace="upper_air", cover=cover_igra, categories=["weather"],
        name="IGRA Radiosonde Soundings, 2026",
        description="Every 2026 weather-balloon sounding in NOAA's Integrated Global Radiosonde Archive: launches and "
                    "every reported level (pressure, height, temperature, humidity, wind), as Iceberg tables",
        intro="NOAA NCEI **Integrated Global Radiosonde Archive (IGRA) v2.2**: quality-controlled radiosonde and "
              "pilot-balloon observations, year to date (all stations reporting in 2026). `igra_levels` converts the "
              "source's fixed-width integers to physical units; -9999/-8888 become null, the A/B climatology QC "
              "flags are kept. Partitioned by month. The full period of record (1905–present) uses the same loader.\n\n"
              "Source: https://www.ncei.noaa.gov/data/integrated-global-radiosonde-archive/ (`data-y2d`)."),
}


def upload(path: Path) -> str:
    subprocess.run(["aws", "s3", "cp", str(path), f"{STATIC_BUCKET}/{path.name}", "--profile", AWS_PROFILE,
                    "--content-type", "image/png", "--cache-control", "public, max-age=86400", "--only-show-errors"], check=True)
    return f"{STATIC_URL}/{path.name}"


async def do_list(slugs) -> None:
    http = ArraylakeHttpClient(API)
    existing = (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json()
    license_text = next(l for l in existing if l["slug"] == "trawl-surveys")["license_text"]
    have = {l["slug"] for l in existing}
    repos = {r.name: r for r in client.list_repos(ORG)}
    namespaces = {n.name: n for n in client.list_iceberg_namespaces(ORG)}
    for slug in slugs:
        spec = LISTINGS[slug]
        if slug in have:
            print("exists:", slug)
            continue
        if spec["kind"] == "icechunk":
            target = {"repo_id": str(repos[spec["repo"]].id)}
            summary = spec["summary"]() if "summary" in spec else repo_summary(spec["repo"])
        else:
            target = {"iceberg_namespace_id": str(namespaces[spec["namespace"]].id)}
            summary = table_summary(spec["namespace"])
        body = {
            "status": "published", "listing_name": spec["name"], "slug": slug, "description": spec["description"],
            "repo_readme": spec["intro"] + "\n\n" + summary, "license_text": spec.get("license_text", license_text),
            "thumbnail_url": upload(COVERS / f"{slug}.png"), **target, "dataset_kind": spec["kind"],
            "exchange_id": EXCHANGE_ID, "pricing_model": "free", "categories": spec["categories"],
            "subscriber_can_list_objects": True,
        }
        r = await http._request("POST", f"/orgs/{ORG}/exchange-listings", content=json.dumps(body),
                                headers={"Content-Type": "application/json"})
        print(r.status_code, slug, r.text[:300] if r.status_code >= 300 else r.json().get("id"))


COVER_ONLY = {"gfdl-spear-large-ensembles": cover_spear, "nexrad-klot-chicago-weather-radar": cover_nexrad,
              "sanctsound": cover_sanctsound}


async def refresh(slugs, suffix="-v2") -> None:
    """Upload rendered covers under a new name (the CDN caches for a day) and point each listing at it."""
    http = ArraylakeHttpClient(API)
    ids = {l["slug"]: l["id"] for l in (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json()}
    for slug in slugs:
        src = COVERS / f"{slug}.png"
        dst = COVERS / f"{slug}{suffix}.png"
        dst.write_bytes(src.read_bytes())
        url = upload(dst)
        r = await http._request("PATCH", f"/orgs/{ORG}/exchange-listings/{ids[slug]}",
                                content=json.dumps({"thumbnail_url": url}), headers={"Content-Type": "application/json"})
        print(r.status_code, slug, url)


if __name__ == "__main__":
    cmd, slugs = sys.argv[1], sys.argv[2:] or list(LISTINGS)
    if cmd == "refresh":
        asyncio.run(refresh(slugs))
        sys.exit()
    if cmd == "cover":
        for s in slugs:
            (LISTINGS[s]["cover"] if s in LISTINGS else COVER_ONLY[s])(s)
    else:
        asyncio.run(do_list(slugs))
