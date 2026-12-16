"""IGRA v2.2 radiosonde soundings (NOAA NCEI) into Arraylake Iceberg, namespace `upper_air`.

Source: https://www.ncei.noaa.gov/data/integrated-global-radiosonde-archive/ (format: doc/igra2-data-format.txt).
Loads the year-to-date files (`access/data-y2d/`, every station reporting this year, ~0.9 GB zipped). The full
period of record (`data-por/`, 28 GB zipped, 1905-present) uses the same parser and could follow.

Tables (full refresh):
- `igra_stations`: all IGRA stations, coordinates, elevation, period of record, number of soundings.
- `igra_soundings`: one row per balloon launch (station, nominal and release time, position, level count, sources).
- `igra_levels`: one row per reported level, with physical units (hPa, m, degC, %, m/s). -9999 (missing) and -8888
  (removed by IGRA QA) become null; the A/B climatology QC flags are kept. Partitioned by month(time).

Usage:  uv run --project ../fisheries python igra.py [load|check]
"""

from __future__ import annotations

import io
import re
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import httpx
import numpy as np
import pandas as pd
import pyarrow as pa
from arraylake import Client
from pyiceberg.exceptions import NoSuchTableError

ORG = "noaa-ocio-poc"
NS = "upper_air"
H = {"User-Agent": "arraylake-noaa-demo"}
BASE = "https://www.ncei.noaa.gov/data/integrated-global-radiosonde-archive/"


def catalog():
    c = Client()
    if NS in {n.name for n in c.list_iceberg_namespaces(ORG)}:  # the Coiled API key can't create namespaces
        return c.get_iceberg(ORG)
    try:
        c.create_iceberg_namespace(ORG, NS, description="NOAA upper-air observations: IGRA v2.2 radiosonde soundings (NCEI)",
                                   metadata={"use_case": "numerical_weather_prediction"})
    except Exception as e:  # noqa: BLE001
        if "exist" not in str(e).lower() and "409" not in str(e):
            raise
    return c.get_iceberg(ORG)


def write(cat, name: str, arrow: pa.Table, comment: str, month_col: str | None = None) -> None:
    ident = (NS, name)
    try:
        cat.drop_table(ident)
    except NoSuchTableError:
        pass
    tbl = cat.create_table(ident, schema=arrow.schema, properties={"comment": comment, "write.parquet.compression-codec": "zstd"})
    if month_col:
        from pyiceberg.transforms import MonthTransform
        with tbl.update_spec() as upd:
            upd.add_field(month_col, MonthTransform(), f"{month_col}_month")
        tbl = cat.load_table(ident)
    for attempt in range(4):
        try:
            tbl.append(arrow)
            break
        except OSError as e:
            if attempt == 3:
                raise
            print(f"  append failed ({str(e)[:80]}), retrying")
            tbl = cat.load_table(ident)
    print(f"wrote {arrow.num_rows:,} rows to {NS}.{name}")


def get(url: str) -> bytes:
    for attempt in range(5):
        try:
            r = httpx.get(url, headers=H, timeout=300)
            r.raise_for_status()
            return r.content
        except Exception:  # noqa: BLE001
            if attempt == 4:
                raise
            time.sleep(2 ** attempt)


def cols(a: np.ndarray, start: int, end: int) -> np.ndarray:
    """1-based inclusive fixed-width columns -> stripped byte strings."""
    return np.char.strip(a[:, start - 1:end].copy().view(f"S{end - start + 1}").ravel())


def ints(a: np.ndarray, start: int, end: int) -> np.ndarray:
    s = cols(a, start, end)
    out = np.where(s == b"", b"-9999", s).astype(np.int64)
    return out


def parse_station(text: bytes):
    lines = text.splitlines()
    is_hdr = np.fromiter((l[:1] == b"#" for l in lines), bool, len(lines))
    hdr = np.array([l.ljust(71) for l, h in zip(lines, is_hdr) if h], dtype="S71").view(np.uint8).reshape(-1, 71)
    lev = np.array([l.ljust(51) for l, h in zip(lines, is_hdr) if not h], dtype="S51").view(np.uint8).reshape(-1, 51)
    reltime = ints(hdr, 28, 31)
    hour = ints(hdr, 25, 26)
    s = pd.DataFrame({
        "station": cols(hdr, 2, 12).astype(str),
        "date": pd.to_datetime(pd.DataFrame({"year": ints(hdr, 14, 17), "month": ints(hdr, 19, 20), "day": ints(hdr, 22, 23)})),
        "hour": hour, "reltime": reltime,
        "num_levels": ints(hdr, 33, 36),
        "pressure_source": cols(hdr, 38, 45).astype(str), "nonpressure_source": cols(hdr, 47, 54).astype(str),
        "latitude": ints(hdr, 56, 62) / 1e4, "longitude": ints(hdr, 64, 71) / 1e4,
    })
    s["time"] = (s["date"] + pd.to_timedelta(np.where(s.hour == 99, 0, s.hour), unit="h")).dt.tz_localize("UTC")
    rel_h, rel_m = s.reltime // 100, s.reltime % 100
    ok = (s.reltime != 9999) & (rel_h < 24)
    s["release_time"] = (s["date"] + pd.to_timedelta(rel_h.where(ok), unit="h")
                         + pd.to_timedelta(rel_m.where(ok & (rel_m < 60), 0), unit="m")).dt.tz_localize("UTC")
    # a 00Z sounding is usually released ~23:00 the day before: release times >12 h after nominal go back a day
    late = (s["release_time"] - s["time"]) > pd.Timedelta(hours=12)
    s.loc[late, "release_time"] -= pd.Timedelta(days=1)
    s.loc[s.hour == 99, "time"] = s.loc[s.hour == 99, "release_time"]
    s = s.drop(columns=["date", "reltime"])
    idx = np.repeat(np.arange(len(s)), s["num_levels"].to_numpy())
    if len(idx) != len(lev):
        raise ValueError(f"level count mismatch: header says {len(idx)}, file has {len(lev)}")

    def phys(raw, scale):
        return np.where((raw == -9999) | (raw == -8888), np.nan, raw / scale)

    etime = ints(lev, 4, 8)
    l = pd.DataFrame({
        "station": s["station"].to_numpy()[idx], "time": s["time"].to_numpy()[idx],
        "level_type": ints(lev, 1, 1), "level_subtype": ints(lev, 2, 2),
        "elapsed_s": np.where(etime < 0, np.nan, (etime // 100) * 60 + etime % 100),
        "pressure_hpa": phys(ints(lev, 10, 15), 100), "pressure_flag": cols(lev, 16, 16).astype(str),
        "geopotential_height_m": phys(ints(lev, 17, 21), 1), "height_flag": cols(lev, 22, 22).astype(str),
        "temperature_c": phys(ints(lev, 23, 27), 10), "temperature_flag": cols(lev, 28, 28).astype(str),
        "relative_humidity_pct": phys(ints(lev, 29, 33), 10), "dewpoint_depression_c": phys(ints(lev, 35, 39), 10),
        "wind_direction_deg": phys(ints(lev, 41, 45), 1), "wind_speed_ms": phys(ints(lev, 47, 51), 10),
    })
    for f in ("pressure_flag", "height_flag", "temperature_flag"):
        l[f] = l[f].replace("", None)
    return s, l


def table(df: pd.DataFrame) -> pa.Table:
    t = pa.Table.from_pandas(df, preserve_index=False)
    return t.cast(pa.schema([f.with_type(pa.timestamp("us", tz="UTC")) if pa.types.is_timestamp(f.type) else f
                             for f in t.schema])).replace_schema_metadata(None)


def load() -> None:
    names = re.findall(r'href="([A-Z0-9]{11}-data-beg\d{4}\.txt\.zip)"', get(BASE + "access/data-y2d/").decode())
    print(f"{len(names)} station files")

    def one(n):
        z = zipfile.ZipFile(io.BytesIO(get(BASE + "access/data-y2d/" + n)))
        return parse_station(z.read(z.namelist()[0]))

    t0 = time.time()
    with ThreadPoolExecutor(8) as ex:
        parts = list(ex.map(one, names))
    snd = pd.concat([p[0] for p in parts], ignore_index=True)
    lev = pd.concat([p[1] for p in parts], ignore_index=True)
    print(f"parsed {len(snd):,} soundings, {len(lev):,} levels in {time.time() - t0:.0f}s")

    st = pd.read_fwf(io.BytesIO(get(BASE + "doc/igra2-station-list.txt")),
                     colspecs=[(0, 11), (12, 20), (21, 30), (31, 37), (38, 40), (41, 71), (72, 76), (77, 81), (82, 88)],
                     names=["station", "latitude", "longitude", "elevation_m", "state", "name", "first_year", "last_year",
                            "num_soundings"], dtype={"station": str, "state": str})
    st.loc[st.elevation_m <= -998, "elevation_m"] = None

    cat = catalog()
    write(cat, "igra_stations", table(st), "IGRA v2.2 station list (igra2-station-list.txt)")
    write(cat, "igra_soundings", table(snd), "IGRA v2.2 radiosonde soundings, year to date: one row per launch")
    write(cat, "igra_levels", table(lev), "IGRA v2.2 radiosonde levels, year to date: one row per reported level",
          month_col="time")


def check() -> None:
    cat = catalog()
    snd = cat.load_table((NS, "igra_soundings")).scan().to_pandas()
    print(f"igra_soundings: {len(snd):,} launches from {snd.station.nunique()} stations, "
          f"{snd.time.min():%Y-%m-%d} to {snd.time.max():%Y-%m-%d}")
    lv = cat.load_table((NS, "igra_levels")).scan(
        row_filter="station == 'USM00072520' and pressure_hpa == 500.0").to_pandas()
    print(f"Pittsburgh 500 hPa: {len(lv)} soundings, mean height {lv.geopotential_height_m.mean():.0f} m, "
          f"mean temperature {lv.temperature_c.mean():.1f} degC")


if __name__ == "__main__":
    {"load": load, "check": check}[sys.argv[1] if len(sys.argv) > 1 else "check"]()
