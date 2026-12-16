"""GK-2A AMI L1B full-disk virtual ingest (NODD s3://noaa-gk2a-pds) into noaa-ocio-poc/gk2a-ami-full-disk.

Same shape as the GOES-19 pipeline (`../goes19/mcmipf.py`): inventory -> per-file raw validation (pandera schema,
codecs, attributes) -> preprocess into a cleaned per-band dataset -> per-group assembly per scan time -> cleaned-schema
validation -> batched append to Icechunk with one commit per batch and auto-resume -> sampled round-trip verification.
See INGESTION_REQUIREMENTS.md for the decisions.
"""

from __future__ import annotations

import datetime as dt
import io
import re
import time as _time
from collections import defaultdict
from typing import Any

import numpy as np
import obstore as obs
import pandas as pd
import pandera.xarray as pa
import xarray as xr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import S3Store
from virtualizarr import open_virtual_dataset
from virtualizarr.manifests import ChunkManifest, ManifestArray
from virtualizarr.parsers import HDFParser

BUCKET = "noaa-gk2a-pds"
PREFIX = "AMI/L1B/FD/"
GROUPS: dict[str, list[str]] = {
    "2km": ["ir087", "ir096", "ir105", "ir112", "ir123", "ir133", "nr013", "nr016", "sw038", "wv063", "wv069", "wv073"],
    "1km": ["vi004", "vi005", "vi008"],
    "500m": ["vi006"],
}
RES_CODE = {"2km": "020", "1km": "010", "500m": "005"}
SIZE = {"2km": 5500, "1km": 11000, "500m": 22000}
BAND_GROUP = {b: g for g, bs in GROUPS.items() for b in bs}
EMISSIVE = {"ir087", "ir096", "ir105", "ir112", "ir123", "ir133", "sw038", "wv063", "wv069", "wv073"}
CHUNK = 1375
FILL = 65535
FNAME_RE = re.compile(r"gk2a_ami_le1b_(?P<band>[a-z]{2}\d{3})_fd(?P<res>\d{3})ge_(?P<time>\d{12})\.nc$")
# GEOS projection constants (identical in every file; checked per file)
SUB_LON_RAD = 2.2375121
SAT_HEIGHT = 42164000.0
R_EQ, R_POL = 6378137.0, 6356752.3


def store() -> S3Store:
    return S3Store(BUCKET, region="us-east-1", skip_signature=True)


def registry() -> ObjectStoreRegistry:
    return ObjectStoreRegistry({f"s3://{BUCKET}": store()})


# =============================================================================
# Inventory
# =============================================================================
def inventory(start: dt.datetime, end: dt.datetime) -> pd.DataFrame:
    """Every full-disk file with start <= scan time <= end: columns time, band, group, url, size."""
    s = store()
    rows = []
    day = start.date()
    while day <= end.date():
        for b in obs.list(s, prefix=f"{PREFIX}{day:%Y%m}/{day:%d}/", chunk_size=1000):
            for o in b:
                m = FNAME_RE.search(o["path"])
                if not m:
                    continue
                t = dt.datetime.strptime(m["time"], "%Y%m%d%H%M")
                if start <= t <= end and m["band"] in BAND_GROUP:
                    if RES_CODE[BAND_GROUP[m["band"]]] != m["res"]:
                        raise ValueError(f"{o['path']}: band {m['band']} at unexpected resolution code {m['res']}")
                    rows.append((t, m["band"], BAND_GROUP[m["band"]], f"s3://{BUCKET}/{o['path']}", o["size"]))
        day += dt.timedelta(days=1)
    df = pd.DataFrame(rows, columns=["time", "band", "group", "url", "size"]).sort_values(["time", "band"])
    if df.duplicated(["time", "band"]).any():
        raise ValueError("duplicate (time, band) files in inventory")
    return df.reset_index(drop=True)


# =============================================================================
# Raw validation
# =============================================================================
class AMIValidationError(ValueError):
    def __init__(self, url: str, msg: str):
        super().__init__(f"{url}: {msg}")
        self.url = url


def raw_schema(group: str) -> pa.DatasetSchema:
    n = SIZE[group]
    return pa.DatasetSchema(
        data_vars={"image_pixel_values": pa.DataVar(dtype=np.uint16, dims=("dim_image_y", "dim_image_x"),
                                                     array_type=ManifestArray, nullable=True)},  # no data materialization
        sizes={"dim_image_y": n, "dim_image_x": n},
        strict=True,
    )


def _scalar(v: Any) -> Any:
    a = np.asarray(v)
    return a.item() if a.size == 1 else a


def is_contiguous_uncompressed(da: xr.DataArray) -> bool:
    """A few scans (6 of 4,255 in Nov-Dec 2026) store the image as one contiguous, uncompressed HDF5 dataset."""
    md = da.data.metadata
    return tuple(md.chunks) == tuple(da.shape) and [type(c).__name__ for c in md.codecs] == ["BytesCodec"]


def check_codecs(url: str, da: xr.DataArray) -> None:
    md = da.data.metadata
    codecs = [type(c).__name__ for c in md.codecs]
    problems = []
    if tuple(md.chunks) != (CHUNK, CHUNK):
        problems.append(f"chunks {md.chunks} != {(CHUNK, CHUNK)}")
    if codecs != ["BytesCodec", "Zlib"]:
        problems.append(f"codecs {codecs} != ['BytesCodec', 'Zlib']")
    else:
        if getattr(md.codecs[0], "endian", None) not in ("little", getattr(md.codecs[0].endian, "value", None)) and \
                getattr(getattr(md.codecs[0], "endian", None), "value", None) != "little":
            problems.append(f"endian {md.codecs[0].endian!r}")
        if dict(md.codecs[1].codec_config).get("level") != 1:
            problems.append(f"zlib config {md.codecs[1].codec_config}")
    if int(md.fill_value) != FILL:
        problems.append(f"fill {md.fill_value} != {FILL}")
    if problems:
        raise AMIValidationError(url, "; ".join(problems))


def check_attrs(url: str, attrs: dict, band: str, group: str, t: dt.datetime) -> None:
    n = SIZE[group]
    fname = url.rsplit("/", 1)[1]
    expect = {
        "satellite_name": "GK-2A", "instrument_name": "AMI", "observation_mode": "FD", "projection_type": "GEOS",
        "file_name": fname, "mission_reference_time": t.strftime("%Y%m%d_%H%M00"),
        "number_of_columns": n, "number_of_lines": n,
    }
    problems = [f"{k}={_scalar(attrs.get(k))!r} != {v!r}" for k, v in expect.items() if _scalar(attrs.get(k)) != v]
    close = {"sub_longitude": SUB_LON_RAD, "nominal_satellite_height": SAT_HEIGHT, "earth_equatorial_radius": R_EQ,
             "earth_polar_radius": R_POL, "coff": n / 2 + 0.5, "loff": n / 2 + 0.5}
    problems += [f"{k}={_scalar(attrs.get(k))!r} != {v!r}" for k, v in close.items()
                 if attrs.get(k) is None or not np.isclose(_scalar(attrs[k]), v)]
    needed = ["DN_to_Radiance_Gain", "DN_to_Radiance_Offset", "cfac", "lfac"]
    if band in EMISSIVE:
        needed += ["Teff_to_Tbb_c0", "Teff_to_Tbb_c1", "Teff_to_Tbb_c2"]
    problems += [f"missing attr {k}" for k in needed if k not in attrs]
    if problems:
        raise AMIValidationError(url, "; ".join(problems))


# =============================================================================
# Preprocess (one file -> cleaned single-band, single-time dataset)
# =============================================================================
def scan_angles(attrs: dict, n: int) -> tuple[np.ndarray, np.ndarray]:
    """Pixel-centre fixed-grid scan angles (radians) from the CGMS normalized-geostationary-projection constants."""
    idx = np.arange(1, n + 1, dtype=np.float64)  # 1-based column/line numbers
    x = np.deg2rad((idx - _scalar(attrs["coff"])) * 2 ** 16 / _scalar(attrs["cfac"]))
    y = np.deg2rad((idx - _scalar(attrs["loff"])) * 2 ** 16 / _scalar(attrs["lfac"]))
    return x, y


def projection_attrs() -> dict:
    return {
        "grid_mapping_name": "geostationary", "perspective_point_height": SAT_HEIGHT - R_EQ,
        "semi_major_axis": R_EQ, "semi_minor_axis": R_POL, "longitude_of_projection_origin": float(np.rad2deg(SUB_LON_RAD)),
        "latitude_of_projection_origin": 0.0, "sweep_angle_axis": "x",
        "long_name": "GK-2A AMI fixed grid projection",
    }


def open_raw(url: str) -> tuple[xr.Dataset, dict]:
    vds = open_virtual_dataset(url, registry=registry(), parser=HDFParser(), loadable_variables=[])
    attrs = dict(vds.attrs)
    return vds[["image_pixel_values"]], attrs


def preprocess(url: str, band: str, group: str, t: dt.datetime) -> xr.Dataset:
    vds, attrs = open_raw(url)
    try:
        raw_schema(group).validate(vds, lazy=True)
    except Exception as e:  # noqa: BLE001  pandera SchemaErrors
        raise AMIValidationError(url, f"raw schema: {e}") from e
    native = is_contiguous_uncompressed(vds["image_pixel_values"])
    if not native:
        check_codecs(url, vds["image_pixel_values"])
    check_attrs(url, attrs, band, group, t)
    n = SIZE[group]
    x, y = scan_angles(attrs, n)
    img = vds["image_pixel_values"].rename({"dim_image_y": "y", "dim_image_x": "x"})
    per_scan = {"DIMENSION_LIST", "_FillValue", "max_pixel_value", "min_pixel_value", "average_pixel_value",
                "stddev_pixel_value", "number_of_error_pixels", "detector_side"}  # scan-specific: not cube attrs
    var_attrs = {k: _scalar(v) for k, v in img.attrs.items() if k not in per_scan}
    var_attrs.update({
        "long_name": f"GK-2A AMI {band.upper()} raw detector counts (DN)", "units": "1", "grid_mapping": "gk2a_projection",
        "channel_center_wavelength_um": float(_scalar(attrs["channel_center_wavelength"])),
        "channel_spatial_resolution_km": float(_scalar(attrs["channel_spatial_resolution"])),
        "radiance": f"{band}_dn_to_radiance_gain * DN + {band}_dn_to_radiance_offset",
    })
    img.attrs = var_attrs
    data_vars: dict[str, Any] = {band: img}
    cal = {"dn_to_radiance_gain": "DN_to_Radiance_Gain", "dn_to_radiance_offset": "DN_to_Radiance_Offset"}
    if band in EMISSIVE:
        cal.update({"teff_to_tbb_c0": "Teff_to_Tbb_c0", "teff_to_tbb_c1": "Teff_to_Tbb_c1",
                    "teff_to_tbb_c2": "Teff_to_Tbb_c2"})
    for short, key in cal.items():
        data_vars[f"{band}_{short}"] = xr.DataArray(np.float64(_scalar(attrs[key])),
                                                     attrs={"long_name": f"{band.upper()} {key} (from file attributes)"})
    ds = xr.Dataset(data_vars, coords={
        "x": ("x", x, {"units": "rad", "axis": "X", "long_name": "GK-2A fixed grid projection x-coordinate (scan angle)",
                       "standard_name": "projection_x_coordinate"}),
        "y": ("y", y, {"units": "rad", "axis": "Y", "long_name": "GK-2A fixed grid projection y-coordinate (scan angle)",
                       "standard_name": "projection_y_coordinate"}),
        "gk2a_projection": ((), np.int32(0), projection_attrs()),
    })
    ts = np.datetime64(t, "ns")
    out = xr.Dataset({k: v.expand_dims({"time": [ts]}, axis=0) for k, v in ds.data_vars.items()}, coords=ds.coords)
    out["time"].attrs.update({"long_name": "nominal scan time (mission_reference_time, UTC)", "standard_name": "time",
                              "axis": "T"})
    if native:  # virtual chunks can't be used (different chunk grid/codecs): assemble() swaps in a placeholder and
        out.attrs["native_source"] = url  # ingest() writes the pixels natively into it
    return out


def parse_one(row: tuple) -> tuple[str, str, np.datetime64, xr.Dataset | str]:
    """Dask task. Returns the cleaned dataset, or an error string (so one bad file can be reported, not lost)."""
    t, band, group, url = row
    for attempt in range(4):
        try:
            return group, band, np.datetime64(t, "ns"), preprocess(url, band, group, t)
        except AMIValidationError as e:
            return group, band, np.datetime64(t, "ns"), f"VALIDATION {e}"
        except Exception as e:  # noqa: BLE001  transient S3 errors: retry
            if attempt == 3:
                return group, band, np.datetime64(t, "ns"), f"ERROR {url}: {type(e).__name__}: {e}"
            _time.sleep(2 ** attempt)


# =============================================================================
# Group assembly + cleaned schema
# =============================================================================
def fill_like(template: xr.DataArray) -> xr.DataArray:
    """Fill-only virtual array shaped like ``template`` (every chunk path empty -> reads fill_value 65535)."""
    md = template.data.metadata
    grid = tuple(int(np.ceil(s / c)) for s, c in zip(template.shape, md.chunks))
    manifest = ChunkManifest.from_arrays(paths=np.full(grid, "", dtype=np.dtypes.StringDType()),
                                         offsets=np.zeros(grid, dtype=np.uint64), lengths=np.zeros(grid, dtype=np.uint64))
    return template.copy(data=ManifestArray(metadata=md, chunkmanifest=manifest))


def assemble(group: str, parts: dict[np.datetime64, dict[str, xr.Dataset]]
             ) -> tuple[xr.Dataset, list[str], list[tuple[np.datetime64, str, str]]]:
    """One (time, y, x) dataset for ``group`` from {time: {band: cleaned ds}}; absent bands become fill arrays.
    Bands flagged ``native_source`` (contiguous uncompressed files) also become fill placeholders and are returned as
    (time, band, url) for a native write."""
    filled = []
    natives: list[tuple[np.datetime64, str, str]] = []
    templates = {b: ds[b] for bands in parts.values() for b, ds in bands.items() if "native_source" not in ds.attrs}
    if not templates:
        raise ValueError(f"{group}: no standard-layout file in batch to use as a template")
    for ts, bands in parts.items():
        for b, ds in list(bands.items()):
            if "native_source" in ds.attrs:
                natives.append((ts, b, ds.attrs["native_source"]))
                tmpl = templates.get(b, next(iter(templates.values())))
                placeholder = fill_like(tmpl).assign_coords(time=ds["time"]).assign_attrs(ds[b].attrs)
                new = ds.copy()
                new[b] = placeholder
                new.attrs = {}
                bands[b] = new
    per_time = []
    for ts in sorted(parts):
        bands = parts[ts]
        template_band, template = next(iter(bands.items()))
        pieces = []
        for b in GROUPS[group]:
            if b in bands:
                pieces.append(bands[b])
                continue
            filled.append(f"{pd.Timestamp(ts):%Y-%m-%d %H:%M} {b}")
            ds = xr.Dataset({b: fill_like(template[template_band]).assign_attrs(long_name=f"GK-2A AMI {b.upper()} (missing)")},
                            coords=template.coords)
            for short in (["dn_to_radiance_gain", "dn_to_radiance_offset"]
                          + (["teff_to_tbb_c0", "teff_to_tbb_c1", "teff_to_tbb_c2"] if b in EMISSIVE else [])):
                ds[f"{b}_{short}"] = xr.DataArray(np.full(1, np.nan), dims="time")
            pieces.append(ds)
        per_time.append(xr.merge(pieces, compat="override", combine_attrs="drop_conflicts"))
    out = xr.concat(per_time, dim="time", coords="minimal", compat="override", combine_attrs="drop_conflicts")
    return out, filled, natives


def cleaned_schema(group: str) -> pa.DatasetSchema:
    n = SIZE[group]
    data_vars: dict[str, pa.DataVar] = {}
    for b in GROUPS[group]:
        # nullable=True: otherwise pandera materializes isnull() over the whole virtual cube (192 GiB for a 3-day
        # 500m batch). Integer DN can't be null; missing data is the fill value 65535.
        data_vars[b] = pa.DataVar(dtype=np.uint16, dims=("time", "y", "x"), array_type=ManifestArray, nullable=True)
        for short in (["dn_to_radiance_gain", "dn_to_radiance_offset"]
                      + (["teff_to_tbb_c0", "teff_to_tbb_c1", "teff_to_tbb_c2"] if b in EMISSIVE else [])):
            data_vars[f"{b}_{short}"] = pa.DataVar(dtype=np.float64, dims=("time",), array_type=np.ndarray, nullable=True)
    return pa.DatasetSchema(
        data_vars=data_vars,
        coords={"x": pa.Coordinate(dtype=np.float64, dimension=True, indexed=True),
                "y": pa.Coordinate(dtype=np.float64, dimension=True, indexed=True),
                "time": pa.Coordinate(dtype=np.dtype("datetime64[ns]"), dimension=True, indexed=True)},
        sizes={"x": n, "y": n},
        strict=True, strict_coords=False,
    )


# =============================================================================
# Ingest
# =============================================================================
ROOT_ATTRS = {
    "title": "GK-2A AMI Level 1B full-disk imagery (virtual Zarr)",
    "institution": "KMA National Meteorological Satellite Center (NMSC); redistributed by NOAA NODD",
    "source": f"s3://{BUCKET}/{PREFIX}",
    "platform": "GEO-KOMPSAT-2A (GK-2A), 128.2E",
    "instrument": "Advanced Meteorological Imager (AMI)",
    "references": "https://nmsc.kma.go.kr/enhome/html/base/cmm/selectPage.do?page=satellite.gk2a.intro",
    "comment": "Raw counts; radiance = gain * DN + offset per band and scan time (see <band>_dn_to_radiance_*). "
               "Brightness temperature for emissive bands: Planck inversion with light_speed, Planck_constant_h, "
               "Boltzmann_constant_k and the channel wavelength, then Tbb = c0 + c1*Teff + c2*Teff^2.",
    "light_speed": 2.99792458e8, "Planck_constant_h": 6.62606957e-34, "Boltzmann_constant_k": 1.3806488e-23,
}


def last_time(repo, branch: str) -> np.datetime64 | None:
    try:
        ds = xr.open_zarr(repo.readonly_session(branch).store, group="2km", consolidated=False, chunks=None)
    except Exception:  # noqa: BLE001  group not written yet
        return None
    idx = ds.indexes["time"]
    if not (idx.is_monotonic_increasing and idx.is_unique):
        raise ValueError("existing time index is not strictly increasing: repair before resuming")
    return np.datetime64(ds["time"].values[-1], "ns")


def ingest(repo, inv: pd.DataFrame, dask_client, *, branch: str = "main", batch_days: int = 3,
           verify_every: int = 1, max_batches: int | None = None) -> None:
    import zarr

    done = last_time(repo, branch)
    if done is not None:
        inv = inv[inv.time > pd.Timestamp(done)]
        print(f"resuming after {pd.Timestamp(done)}", flush=True)
    days = sorted(inv.time.dt.normalize().unique())
    batches = [days[i:i + batch_days] for i in range(0, len(days), batch_days)][:max_batches]
    print(f"{len(inv):,} files, {len(days)} days, {len(batches)} batches", flush=True)
    for bi, batch in enumerate(batches):
        t0 = _time.time()
        sub = inv[inv.time.dt.normalize().isin(batch)]
        rows = list(sub[["time", "band", "group", "url"]].itertuples(index=False, name=None))
        results = dask_client.gather(dask_client.map(parse_one, rows, pure=False))
        errors = [r[3] for r in results if isinstance(r[3], str)]
        if errors:
            raise RuntimeError(f"{len(errors)} files failed in batch {bi}:\n  " + "\n  ".join(errors[:20]))
        parts: dict[str, dict] = defaultdict(lambda: defaultdict(dict))
        for group, band, ts, ds in results:
            parts[group][ts][band] = ds
        t1 = _time.time()
        session = repo.writable_session(branch)
        root = zarr.open_group(session.store, mode="a")
        if "title" not in root.attrs:
            root.attrs.update(ROOT_ATTRS)
        summary = []
        native_written: list = []
        for group in GROUPS:
            if not parts[group]:
                continue
            ds, filled, natives = assemble(group, parts[group])
            cleaned_schema(group).validate(ds, lazy=True)
            exists = group in root
            if exists:
                prev = last_time(repo, branch)
                if prev is not None and ds.time.values[0] <= prev:
                    raise ValueError(f"{group}: batch starts {ds.time.values[0]} at or before existing end {prev}")
            n_before = zarr.open_array(session.store, path=f"{group}/time", mode="r").shape[0] if exists else 0
            ds.vz.to_icechunk(session.store, group=group, append_dim="time" if exists else None)
            batch_times = list(ds.time.values)
            for ts, b, url in natives:  # write the contiguous-uncompressed scans natively into their placeholders
                arr = zarr.open_array(session.store, path=f"{group}/{b}", mode="a")
                arr[n_before + batch_times.index(ts)] = read_source_dn(url)
                native_written.append((ts, group, b, url))
            if natives:
                print(f"  {group}: wrote {len(natives)} band-scans natively "
                      f"({sorted({str(pd.Timestamp(t))[:16] for t, _, _ in natives})})", flush=True)
            summary.append(f"{group}: {ds.sizes['time']} times{f', {len(filled)} missing bands filled' if filled else ''}")
            if filled:
                print(f"  {group} filled: {filled[:10]}{' ...' if len(filled) > 10 else ''}", flush=True)
        span = f"{pd.Timestamp(batch[0]):%Y-%m-%d}..{pd.Timestamp(batch[-1]):%Y-%m-%d}"
        snap = session.commit(f"GK-2A AMI FD {span}: " + "; ".join(summary))
        print(f"batch {bi + 1}/{len(batches)} {span}: {len(rows):,} files parsed in {t1 - t0:.0f}s, "
              f"written+committed in {_time.time() - t1:.0f}s ({snap}); " + "; ".join(summary), flush=True)
        if verify_every and (bi + 1) % verify_every == 0:
            verify(repo, sub, branch=branch, n=3, seed=bi)
            if native_written:  # always check one natively written band-scan
                ts, group, b, url = native_written[len(native_written) // 2]
                verify(repo, pd.DataFrame([{"time": pd.Timestamp(ts), "band": b, "group": group, "url": url}]),
                       branch=branch, n=1, seed=bi)


def read_source_dn(url: str) -> np.ndarray:
    import h5py

    raw = bytes(obs.get(store(), url.split(f"s3://{BUCKET}/")[1]).bytes())
    with h5py.File(io.BytesIO(raw), "r") as f:
        return f["image_pixel_values"][...]


# =============================================================================
# Verification
# =============================================================================
def verify(repo, inv: pd.DataFrame, *, branch: str = "main", n: int = 3, seed: int = 0) -> None:
    """Compare DN windows read through Icechunk with the same windows read by h5py from the source files."""
    import h5py

    rng = np.random.default_rng(seed)
    st = repo.readonly_session(branch).store
    picks = inv.sample(n=min(n, len(inv)), random_state=int(rng.integers(1 << 30)))
    s = store()
    for _, r in picks.iterrows():
        ds = xr.open_zarr(st, group=r.group, consolidated=False, chunks=None, mask_and_scale=False)
        nside = SIZE[r.group]
        y0, x0 = (int(v) for v in rng.integers(0, nside - 600, 2))
        got = ds[r.band].sel(time=np.datetime64(r.time, "ns")).isel(y=slice(y0, y0 + 600), x=slice(x0, x0 + 600)).values
        raw = bytes(obs.get(s, r.url.split(f"s3://{BUCKET}/")[1]).bytes())
        with h5py.File(io.BytesIO(raw), "r") as f:
            ref = f["image_pixel_values"][y0:y0 + 600, x0:x0 + 600]
            gain = float(np.asarray(f.attrs["DN_to_Radiance_Gain"]).ravel()[0])
        ok = np.array_equal(got, ref)
        ok_gain = np.isclose(float(ds[f"{r.band}_dn_to_radiance_gain"].sel(time=np.datetime64(r.time, "ns"))), gain)
        print(f"  verify {r.time:%Y-%m-%d %H:%M} {r.band} [{y0}:{y0 + 600}, {x0}:{x0 + 600}]: DN equal={ok}, gain equal={ok_gain}",
              flush=True)
        if not (ok and ok_gain):
            raise AssertionError(f"verification failed for {r.url}")
