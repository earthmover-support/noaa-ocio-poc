"""Shared helpers for loading NOAA trawl survey tables into Arraylake Iceberg (namespace `trawl_surveys`)."""

from __future__ import annotations

import sys

import pandas as pd
import pyarrow as pa
from arraylake import Client
from pyiceberg.exceptions import NoSuchTableError

ORG = "noaa-ocio-poc"
NAMESPACE = "trawl_surveys"
USER_AGENT = "arraylake-noaa-demo"


def to_arrow(df: pd.DataFrame, time_cols: tuple[str, ...] = ()) -> pa.Table:
    """pandas -> Arrow with Iceberg-friendly types: us UTC timestamps, plain strings, all-null columns as string."""
    df = df.copy()
    for c in time_cols:
        if c in df:
            df[c] = pd.to_datetime(df[c], utc=True)
    tbl = pa.Table.from_pandas(df, preserve_index=False)
    fields = []
    for f in tbl.schema:
        t = f.type
        if pa.types.is_timestamp(t):
            t = pa.timestamp("us", tz="UTC")
        elif pa.types.is_null(t) or pa.types.is_large_string(t):
            t = pa.string()
        fields.append(pa.field(f.name, t))
    return tbl.cast(pa.schema(fields)).replace_schema_metadata(None)


def report_qc(report: dict) -> None:
    print(f"QC: {'PASS' if report['passed'] else 'FAIL'}  {report['stats']}")
    for h in report["hard_failures"]:
        print(f"  HARD  {h}")
    for w in report["warnings"]:
        print(f"  WARN  {w}")
    if not report["passed"]:
        sys.exit("not written: hard QC failures")


NAMESPACE_DESCRIPTIONS = {
    "trawl_surveys": "NOAA Fisheries bottom trawl survey data (NOAA OCIO prototype: Fisheries Survey Data)",
    "dredge_surveys": "NOAA Fisheries dredge survey data: sea scallop, surf clam/ocean quahog (NOAA OCIO prototype: Fisheries Survey Data)",
}


def catalog(namespace: str = NAMESPACE):
    client = Client()
    try:
        client.create_iceberg_namespace(
            ORG,
            namespace,
            description=NAMESPACE_DESCRIPTIONS[namespace],
            metadata={"use_case": "fisheries_survey_data"},
        )
    except Exception as e:  # already exists
        if "exist" not in str(e).lower() and "409" not in str(e):
            raise
    return client.get_iceberg(ORG)


def write(cat, name: str, arrow: pa.Table, props: dict, comment: str, partition: str | None = None,
          namespace: str = NAMESPACE) -> None:
    """Full refresh: create the table on first use, then overwrite it in one snapshot."""
    ident = (namespace, name)
    try:
        tbl = cat.load_table(ident)
    except NoSuchTableError:
        tbl = cat.create_table(ident, schema=arrow.schema, properties={"comment": comment})
        if partition:
            with tbl.update_spec() as upd:
                upd.add_identity(partition)
            tbl = cat.load_table(ident)
    target = tbl.schema().as_arrow()
    target = pa.schema([f.with_type(pa.string()) if pa.types.is_large_string(f.type) else f for f in target])
    tbl.overwrite(arrow.select(target.names).cast(target), snapshot_properties=props)
    print(f"  wrote {arrow.num_rows:,} rows to {namespace}.{name}")
