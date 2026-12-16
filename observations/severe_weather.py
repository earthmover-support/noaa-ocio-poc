"""NOAA NCEI Storm Events and IBTrACS tropical cyclone tracks into Arraylake Iceberg, namespace `severe_weather`.

- Storm Events Database (https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/), 1950-present. NCEI
  re-issues each year's file (`_c<YYYYMMDD>`); the latest issue of each year is used. Tables
  `storm_events_details` (one row per event), `storm_events_fatalities`, `storm_events_locations`.
  Begin/end dates are rebuilt from BEGIN_YEARMONTH/BEGIN_DAY/BEGIN_TIME because the source's
  BEGIN_DATE_TIME has a two-digit year. Times are local standard time (`cz_timezone`).
- IBTrACS v04r01 (https://www.ncei.noaa.gov/products/international-best-track-archive): `ibtracs`, every 3-hourly
  track point of every tropical cyclone on record (1842-present), all agencies' columns. Partitioned by basin.

Full refresh each run.  Usage:  uv run --project ../fisheries python severe_weather.py [storm_events|ibtracs|check]
"""

from __future__ import annotations

import io
import re
import sys
from concurrent.futures import ThreadPoolExecutor

import httpx
import pandas as pd
import pyarrow as pa
from arraylake import Client
from pyiceberg.exceptions import NoSuchTableError

sys.path.insert(0, "../fisheries")
from common import to_arrow  # noqa: E402

ORG = "noaa-ocio-poc"
NS = "severe_weather"
H = {"User-Agent": "arraylake-noaa-demo"}
SE_URL = "https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/"
IB_URL = ("https://www.ncei.noaa.gov/data/international-best-track-archive-for-climate-stewardship-ibtracs/"
          "v04r01/access/csv/ibtracs.ALL.list.v04r01.csv")


def catalog():
    c = Client()
    if NS in {n.name for n in c.list_iceberg_namespaces(ORG)}:  # the Coiled API key can't create namespaces
        return c.get_iceberg(ORG)
    try:
        c.create_iceberg_namespace(ORG, NS, description="NOAA severe weather records: NCEI Storm Events Database and "
                                                         "IBTrACS tropical cyclone best tracks", metadata={"use_case": "breadth"})
    except Exception as e:  # noqa: BLE001
        if "exist" not in str(e).lower() and "409" not in str(e):
            raise
    return c.get_iceberg(ORG)


def write(cat, name: str, arrow: pa.Table, comment: str, partition: str | None = None) -> None:
    ident = (NS, name)
    try:
        cat.drop_table(ident)  # full refresh; schemas drift between NCEI releases
    except NoSuchTableError:
        pass
    tbl = cat.create_table(ident, schema=arrow.schema, properties={"comment": comment, "write.parquet.compression-codec": "zstd"})
    if partition:
        with tbl.update_spec() as upd:
            upd.add_identity(partition)
        tbl = cat.load_table(ident)
    for attempt in range(4):  # uploads to R2 occasionally drop mid-part; a failed append commits nothing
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


def latest_files() -> dict[str, list[str]]:
    names = re.findall(r'href="(StormEvents_[^"]+\.csv\.gz)"', httpx.get(SE_URL, headers=H, timeout=60).text)
    best: dict[tuple[str, str], str] = {}
    for n in names:
        m = re.match(r"StormEvents_(\w+)-ftp_v1\.0_d(\d{4})_c(\d{8})\.csv\.gz", n)
        if m and n > best.get((m[1], m[2]), ""):
            best[(m[1], m[2])] = n
    out: dict[str, list[str]] = {}
    for (kind, _), n in sorted(best.items()):
        out.setdefault(kind, []).append(n)
    return out


INT_COLS = {"episode_id", "event_id", "injuries_direct", "injuries_indirect", "deaths_direct", "deaths_indirect",
            "begin_yearmonth", "begin_day", "begin_time", "end_yearmonth", "end_day", "end_time", "year", "state_fips",
            "cz_fips", "tor_other_cz_fips", "fatality_id", "fatality_age", "location_index", "yearmonth"}
FLOAT_COLS = {"magnitude", "tor_length", "tor_width", "begin_range", "end_range", "begin_lat", "begin_lon", "end_lat",
              "end_lon", "range", "latitude", "longitude", "lat2", "lon2"}


def storm_events() -> None:
    cat = catalog()
    for kind, files in latest_files().items():
        with ThreadPoolExecutor(8) as ex:
            frames = list(ex.map(lambda n: pd.read_csv(io.BytesIO(get(SE_URL + n)), compression="gzip", dtype=str,
                                                       keep_default_na=False, na_values=[""]), files))
        df = pd.concat(frames, ignore_index=True)
        df.columns = [c.lower() for c in df.columns]
        for c in df.columns:
            if c in INT_COLS:
                df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
            elif c in FLOAT_COLS:
                df[c] = pd.to_numeric(df[c], errors="coerce")
        if kind == "details":
            for side in ("begin", "end"):
                ym, day, hhmm = df[f"{side}_yearmonth"], df[f"{side}_day"], df[f"{side}_time"]
                df[f"{side}_date"] = pd.to_datetime(ym.astype(str) + day.astype(str).str.zfill(2), format="%Y%m%d",
                                                    errors="coerce").dt.date
                df[f"{side}_datetime_local"] = pd.to_datetime(
                    ym.astype(str) + day.astype(str).str.zfill(2) + hhmm.astype(str).str.zfill(4), format="%Y%m%d%H%M",
                    errors="coerce")
            df = df.drop(columns=["begin_date_time", "end_date_time"], errors="ignore")
        arrow = to_arrow(df)
        arrow = arrow.cast(pa.schema([f.with_type(pa.timestamp("us")) if pa.types.is_timestamp(f.type) else f
                                      for f in arrow.schema]))  # local time: no tz
        write(cat, f"storm_events_{kind}", arrow,
              f"NCEI Storm Events Database, {kind}, {len(files)} yearly files (latest issue of each year)",
              partition="year" if kind == "details" else None)


def ibtracs() -> None:
    raw = get(IB_URL)
    df = pd.read_csv(io.BytesIO(raw), skiprows=[1], dtype=str, keep_default_na=False, na_values=["", " "])
    df.columns = [c.lower() for c in df.columns]
    for c in df.columns:
        if c in {"sid", "name", "basin", "subbasin", "nature", "iso_time", "track_type", "iflag", "usa_atcf_id",
                 "wmo_agency", "usa_agency", "usa_record", "usa_status", "number"} or c.endswith(("_id", "_status", "_agency", "_type")):
            continue
        conv = pd.to_numeric(df[c], errors="coerce")
        if conv.notna().sum() >= df[c].notna().sum() * 0.99:  # numeric column
            df[c] = conv
    df["iso_time"] = pd.to_datetime(df["iso_time"], utc=True)
    df["season"] = df["season"].astype("Int64")
    arrow = to_arrow(df)
    write(catalog(), "ibtracs", arrow, "IBTrACS v04r01 tropical cyclone best tracks, all basins and agencies (NOAA NCEI)",
          partition="basin")


def check() -> None:
    cat = catalog()
    d = cat.load_table((NS, "storm_events_details")).scan(row_filter="year == 2011 and event_type == 'Tornado'").to_pandas()
    print(f"2011 tornado events: {len(d):,}, direct deaths {int(d.deaths_direct.sum()):,}, "
          f"deadliest county: {d.groupby('cz_name').deaths_direct.sum().idxmax()}")
    ib = cat.load_table((NS, "ibtracs")).scan(row_filter="season == 2005 and basin == 'NA'").to_pandas()
    k = ib[ib.name == "KATRINA"]
    print(f"IBTrACS 2005 North Atlantic: {ib.sid.nunique()} storms; Katrina min pressure {k.usa_pres.min()} hPa, "
          f"max wind {k.usa_wind.max()} kt")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    {"storm_events": storm_events, "ibtracs": ibtracs, "check": check}[cmd]()
