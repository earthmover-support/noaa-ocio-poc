"""GHCN-Daily (NOAA NCEI) from NODD into Arraylake Iceberg, namespace `station_observations`.

Source: s3://noaa-ghcn-pds (anonymous). `parquet/by_year/YEAR=<y>/ELEMENT=<e>/*.parquet` (about 9.5 GB, ~3 billion
daily values, 1750-present), plus the fixed-width station list and inventory.

Tables:
- `ghcn_daily`: one row per station, day and element (TMAX, TMIN, PRCP, SNOW, SNWD and ~60 others). Values in the
  source's units (tenths of degC, tenths of mm, ...). Partitioned by year(date) and element. Loaded one year per
  append; each snapshot records `ghcn.year`, so a rerun skips loaded years.
- `ghcn_daily_stations`: ~130k stations with coordinates, elevation, state, name, GSN/HCN flags, WMO id.
- `ghcn_daily_inventory`: per station and element, first and last year of record.

Usage:  uv run --project ../fisheries python ghcn_daily.py [meta|daily [first_year last_year]|check]
"""

from __future__ import annotations

import io
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import obstore as obs
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from arraylake import Client
from obstore.store import S3Store
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, YearTransform
from pyiceberg.types import DateType, IntegerType, NestedField, StringType

ORG = "noaa-ocio-poc"
NS = "station_observations"
SRC = S3Store("noaa-ghcn-pds", region="us-east-1", skip_signature=True)

DAILY_SCHEMA = Schema(
    NestedField(1, "station", StringType(), required=True),
    NestedField(2, "date", DateType(), required=True),
    NestedField(3, "element", StringType(), required=True),
    NestedField(4, "value", IntegerType()),
    NestedField(5, "m_flag", StringType()),
    NestedField(6, "q_flag", StringType()),
    NestedField(7, "s_flag", StringType()),
    NestedField(8, "obs_time", StringType()),
)
DAILY_SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=YearTransform(), name="date_year"),
    PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="element"),
)


def catalog():
    c = Client()
    if NS in {n.name for n in c.list_iceberg_namespaces(ORG)}:  # the Coiled API key can't create namespaces
        return c.get_iceberg(ORG)
    try:
        c.create_iceberg_namespace(ORG, NS, description="NOAA station observations: GHCN-Daily (NCEI) from NODD",
                                   metadata={"use_case": "breadth"})
    except Exception as e:  # noqa: BLE001
        if "exist" not in str(e).lower() and "409" not in str(e):
            raise
    return c.get_iceberg(ORG)


def text(path: str) -> str:
    return bytes(obs.get(SRC, path).bytes()).decode("latin-1")


def overwrite(cat, name: str, tbl_arrow: pa.Table, comment: str) -> None:
    ident = (NS, name)
    try:
        tbl = cat.load_table(ident)
    except NoSuchTableError:
        tbl = cat.create_table(ident, schema=tbl_arrow.schema, properties={"comment": comment})
    tbl.overwrite(tbl_arrow)
    print(f"wrote {tbl_arrow.num_rows:,} rows to {NS}.{name}")


def meta() -> None:
    cat = catalog()
    rows = []
    for line in text("ghcnd-stations.txt").splitlines():  # fixed-width, see NCEI readme
        rows.append(dict(station=line[0:11], latitude=float(line[12:20]), longitude=float(line[21:30]),
                         elevation_m=float(line[31:37]), state=line[38:40].strip() or None, name=line[41:71].strip(),
                         gsn_flag=line[72:75].strip() or None, hcn_crn_flag=line[76:79].strip() or None,
                         wmo_id=line[80:85].strip() or None))
    st = pd.DataFrame(rows)
    st.loc[st.elevation_m == -999.9, "elevation_m"] = None
    countries = dict(l.split(" ", 1) for l in text("ghcnd-countries.txt").splitlines() if l.strip())
    st.insert(1, "country", st.station.str[:2].map(lambda k: countries.get(k, "").strip() or None))
    overwrite(cat, "ghcn_daily_stations", pa.Table.from_pandas(st, preserve_index=False),
              "GHCN-Daily station metadata (ghcnd-stations.txt, ghcnd-countries.txt)")
    inv = pd.read_fwf(io.StringIO(text("ghcnd-inventory.txt")), colspecs=[(0, 11), (12, 20), (21, 30), (31, 35), (36, 40), (41, 45)],
                      names=["station", "latitude", "longitude", "element", "first_year", "last_year"], dtype={"station": str, "element": str})
    overwrite(cat, "ghcn_daily_inventory", pa.Table.from_pandas(inv, preserve_index=False),
              "GHCN-Daily period of record per station and element (ghcnd-inventory.txt)")


def daily_table(cat):
    ident = (NS, "ghcn_daily")
    try:
        return cat.load_table(ident)
    except NoSuchTableError:
        return cat.create_table(ident, schema=DAILY_SCHEMA, partition_spec=DAILY_SPEC,
                                properties={"comment": "GHCN-Daily daily station values, 1750-present (NOAA NCEI, NODD)",
                                            "write.parquet.compression-codec": "zstd"})


def loaded_years(tbl) -> set[int]:
    return {int(s.summary["ghcn.year"]) for s in tbl.snapshots() if s.summary and "ghcn.year" in s.summary.additional_properties}


def read_year(year: int) -> pa.Table:
    files = [o["path"] for b in obs.list(SRC, prefix=f"parquet/by_year/YEAR={year}/") for o in b if o["path"].endswith(".parquet")]

    def one(path: str) -> pa.Table:
        for attempt in range(5):
            try:
                t = pq.read_table(io.BytesIO(bytes(obs.get(SRC, path).bytes())))
                break
            except Exception:  # noqa: BLE001
                if attempt == 4:
                    raise
                time.sleep(2 ** attempt)
        element = path.split("ELEMENT=")[1].split("/")[0]
        return pa.table({
            "station": t["ID"].cast(pa.string()),
            "date": pc.strptime(t["DATE"], format="%Y%m%d", unit="s").cast(pa.date32()),
            "element": pa.array([element] * t.num_rows, pa.string()),
            "value": t["DATA_VALUE"].cast(pa.int32()),
            "m_flag": t["M_FLAG"].cast(pa.string()), "q_flag": t["Q_FLAG"].cast(pa.string()),
            "s_flag": t["S_FLAG"].cast(pa.string()), "obs_time": t["OBS_TIME"].cast(pa.string()),
        })

    with ThreadPoolExecutor(16) as ex:
        parts = list(ex.map(one, files))
    return pa.concat_tables(parts) if parts else None


def daily(first: int, last: int) -> None:
    tbl = daily_table(catalog())
    target = tbl.schema().as_arrow()
    done = loaded_years(tbl)
    years = [int(p.split("YEAR=")[1]) for p in obs.list_with_delimiter(SRC, prefix="parquet/by_year/")["common_prefixes"]]
    todo = [y for y in sorted(years) if first <= y <= last and y not in done]
    print(f"{len(done)} years loaded, {len(todo)} to load")
    for y in todo:
        t0 = time.time()
        data = read_year(y)
        if data is None:
            continue
        for attempt in range(4):
            # reload through a fresh catalog each time: its vended storage credentials expire after ~1 h
            tbl = daily_table(catalog())
            try:
                tbl.append(data.cast(target), snapshot_properties={"ghcn.year": str(y)})
                break
            except OSError as e:
                if attempt == 3:
                    raise
                print(f"  {y}: append failed ({str(e)[:80]}), retrying with fresh credentials", flush=True)
        print(f"  {y}: {data.num_rows:,} rows in {time.time() - t0:.0f}s", flush=True)


def check() -> None:
    cat = catalog()
    tbl = cat.load_table((NS, "ghcn_daily"))
    years = sorted(loaded_years(tbl))
    print(f"ghcn_daily: {len(years)} years loaded ({years[:1]}..{years[-1:]})")
    y = 2024 if 2024 in years else years[-1]
    ours = tbl.scan(row_filter=f"date >= '{y}-01-01' and date <= '{y}-12-31' and element == 'TMAX'").to_arrow()
    src = [o["path"] for b in obs.list(SRC, prefix=f"parquet/by_year/YEAR={y}/ELEMENT=TMAX/") for o in b]
    n_src = sum(pq.ParquetFile(io.BytesIO(bytes(obs.get(SRC, p).bytes()))).metadata.num_rows for p in src)
    print(f"{y} TMAX rows: ours {ours.num_rows:,}, source {n_src:,}, equal={ours.num_rows == n_src}")
    cp = ours.filter(pc.equal(ours["station"], "USW00094728"))  # New York Central Park
    print("Central Park", y, "TMAX mean (degC):", round(pc.mean(cp["value"]).as_py() / 10, 1), "days:", cp.num_rows)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    if cmd == "meta":
        meta()
    elif cmd == "daily":
        daily(int(sys.argv[2]) if len(sys.argv) > 2 else 0, int(sys.argv[3]) if len(sys.argv) > 3 else 9999)
    else:
        check()
