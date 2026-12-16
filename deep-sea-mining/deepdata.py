"""ISA DeepData (International Seabed Authority) environmental and biological records into Arraylake Iceberg,
namespace `isa_deepdata`: the industry and international-partner half of the Deep Sea Mining use case.

DeepData holds the data that seabed exploration contractors (e.g. NORI/The Metals Company, TOML, UK Seabed Resources,
BGR Germany, IFREMER, KIOST, JOGMEC, COMRA) must report to the ISA. Its public environmental/biological records are
published through the OBIS ISA node, which is what we load (https://api.obis.org/v3, node 9d2d95be-...):
153 datasets, ~201k occurrence records, 2004-2024, almost all in the Clarion-Clipperton Zone.

Licence: datasets are CC BY 4.0 (records say "CC BY 3.0 IGO"; accessRights refers to the ISA website terms of use).
Attribution is required: keep `citation` from the `datasets` table with any reuse.

Tables (full refresh):
- `datasets`: one row per DeepData dataset: contractor (from the citation), title, record count, licence, citation,
  abstract, footprint (WKT).
- `occurrences`: one row per OBIS occurrence record (taxonomy, position, depth, date, sampling protocol, QC flags).
- `measurements`: the records' extended measurements (eMoF: abundance, size, sediment and water properties, ...),
  one row per measurement, keyed by `occurrence_id` (OBIS record id).

Usage:  uv run --project ../fisheries python deepdata.py [load|check]
"""

from __future__ import annotations

import re
import sys
import time

import httpx
import pandas as pd
import pyarrow as pa
from arraylake import Client
from pyiceberg.exceptions import NoSuchTableError

ORG, NS = "noaa-ocio-poc", "isa_deepdata"
API = "https://api.obis.org/v3"
NODE = "9d2d95be-32eb-4d81-8911-32cb8bc641c8"  # OBIS ISA
H = {"User-Agent": "arraylake-noaa-demo"}


def get(path: str, **params) -> dict:
    for attempt in range(6):
        try:
            r = httpx.get(f"{API}/{path}", params=params, headers=H, timeout=300)
            r.raise_for_status()
            return r.json()
        except Exception:  # noqa: BLE001
            if attempt == 5:
                raise
            time.sleep(2 ** attempt)


def catalog():
    c = Client()
    if NS not in {n.name for n in c.list_iceberg_namespaces(ORG)}:
        c.create_iceberg_namespace(ORG, NS, description="ISA DeepData: seabed mining exploration contractors' environmental "
                                                         "and biological data (via OBIS ISA node), CC BY",
                                   metadata={"use_case": "deep_sea_mining"})
    return c.get_iceberg(ORG)


def write(cat, name: str, df: pd.DataFrame, comment: str, partition: str | None = None) -> None:
    t = pa.Table.from_pandas(df, preserve_index=False)
    t = t.cast(pa.schema([f.with_type(pa.timestamp("us", tz="UTC")) if pa.types.is_timestamp(f.type)
                          else f.with_type(pa.string()) if pa.types.is_null(f.type) else f for f in t.schema]))
    t = t.replace_schema_metadata(None)
    ident = (NS, name)
    try:
        cat.drop_table(ident)
    except NoSuchTableError:
        pass
    tbl = cat.create_table(ident, schema=t.schema, properties={"comment": comment})
    if partition:
        with tbl.update_spec() as upd:
            upd.add_identity(partition)
        tbl = cat.load_table(ident)
    tbl.append(t)
    print(f"wrote {t.num_rows:,} rows to {NS}.{name}")


def contractor(citation: str) -> str | None:
    if not citation or citation.strip() == "NA":
        return None
    m = re.match(r"\s*(.+?),?\s*\((?:19|20)\d\d\)", citation)
    return m.group(1).strip().rstrip(",") if m else None


def load() -> None:
    ds = pd.DataFrame(get("dataset", nodeid=NODE, size=1000)["results"])
    datasets = pd.DataFrame({
        "dataset_id": ds["id"], "title": ds["title"], "contractor": ds["citation"].map(contractor),
        "records": ds["statistics"].map(lambda s: (s or {}).get("Occurrence")).astype("Int64")
        if "statistics" in ds else None,
        "license": ds["intellectualrights"].str.replace(r"<[^>]+>", "", regex=True).str.strip(),
        "citation": ds["citation"], "abstract": ds["abstract"].str.replace(r"<[^>]+>", "", regex=True).str.strip(),
        "footprint_wkt": ds["extent"], "published": pd.to_datetime(ds["published"], utc=True, errors="coerce"),
        "url": ds["url"],
    })
    print(f"{len(datasets)} datasets")

    rows, mof, after = [], [], None
    while True:
        params = {"nodeid": NODE, "size": 10000, "mof": "true"}
        if after:
            params["after"] = after
        page = get("occurrence", **params)["results"]
        if not page:
            break
        for o in page:
            for m in o.pop("mof", None) or []:
                mof.append({"occurrence_id": o["id"], "dataset_id": o.get("dataset_id"), **m})
            rows.append(o)
        after = page[-1]["id"]
        print(f"  {len(rows):,} records, {len(mof):,} measurements", flush=True)

    occ = pd.DataFrame(rows)
    occ["flags"] = occ["flags"].map(lambda f: ",".join(f) if isinstance(f, list) else f)
    for c in ("date_start", "date_mid", "date_end"):
        if c in occ:
            occ[c] = pd.to_datetime(occ[c], unit="ms", utc=True)
    occ = occ.rename(columns={"id": "occurrence_id"})
    for c in occ.columns:  # mixed-type JSON fields -> strings
        if occ[c].dtype == object:
            occ[c] = occ[c].map(lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else str(v))
    # 52 datasets cite "NA": take their contractor from the records' rightsHolder (else institutionID)
    holder = occ.get("rightsHolder", pd.Series(index=occ.index, dtype=object)).fillna(occ.get("institutionID"))
    by_ds = holder.groupby(occ["dataset_id"]).agg(lambda s: s.mode().iat[0] if s.notna().any() else None)
    datasets["contractor"] = datasets["contractor"].fillna(datasets["dataset_id"].map(by_ds))
    occ = occ.merge(datasets[["dataset_id", "contractor"]], on="dataset_id", how="left")

    meas = pd.DataFrame(mof)
    meas.columns = [re.sub(r"(?<!^)(?=[A-Z])", "_", c).lower() for c in meas.columns]
    for c in meas.columns:
        if meas[c].dtype == object:
            meas[c] = meas[c].map(lambda v: None if v is None else str(v))
    if "measurement_value" in meas:
        meas["measurement_value_numeric"] = pd.to_numeric(meas["measurement_value"], errors="coerce")

    cat = catalog()
    write(cat, "datasets", datasets, "ISA DeepData datasets published via the OBIS ISA node: contractor, licence, citation")
    write(cat, "occurrences", occ, "ISA DeepData occurrence records (OBIS ISA node), one row per record", partition="contractor")
    write(cat, "measurements", meas, "ISA DeepData extended measurements (OBIS eMoF), one row per measurement")


def check() -> None:
    cat = catalog()
    occ = cat.load_table((NS, "occurrences")).scan(
        selected_fields=("occurrence_id", "contractor", "phylum", "scientificName", "depth", "date_year")).to_pandas()
    n_api = get("occurrence", nodeid=NODE, size=0)["total"]
    print(f"occurrences: {len(occ):,} (OBIS API total {n_api:,}, equal={len(occ) == n_api}), unique ids "
          f"{occ.occurrence_id.nunique() == len(occ)}")
    print("records by contractor:\n" + occ.contractor.value_counts().head(12).to_string())
    print("top phyla:", occ.phylum.value_counts().head(5).to_dict(), "| median depth", occ.depth.astype(float).median())


if __name__ == "__main__":
    {"load": load, "check": check}[sys.argv[1] if len(sys.argv) > 1 else "check"]()
