"""Saildrone instrument onboarding into Arraylake Iceberg.

Each drone of the 2026 NOAA AOML/PMEL Hurricane Monitoring mission is one "delivery":

    fetch    -> download the drone's ERDDAP dataset as Parquet, record its sha256
    validate -> hard checks (block publishing) and soft checks (reported only)
    stage    -> append to Iceberg branch `staging-sd<id>`, with the validation report and
                provenance in the snapshot summary; record the sensor inventory
    publish  -> fast-forward `main` to the staging snapshot, tag it, drop the branch

Usage:
    uv run python saildrone.py stage 1040
    uv run python saildrone.py publish 1040
    uv run python saildrone.py discard 1040   # reject a staged delivery
    uv run python saildrone.py status
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from arraylake import Client
import numpy as np
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.transforms import DayTransform

ORG = "noaa-ocio-poc"
NAMESPACE = "saildrone"
OBS_TABLE = "saildrone_hurricane_2026"
SENSOR_TABLE = "saildrone_sensors"

ERDDAP = "https://data.pmel.noaa.gov/pmel/erddap/tabledap"
MISSION = "hurricane_2026"
DRONES = ["1030", "1040", "1045", "1057", "1068", "1069", "1074", "1083", "1084", "1091"]
MISSION_START = pd.Timestamp("2026-06-01", tz="UTC")
MISSION_END = pd.Timestamp("2026-12-31", tz="UTC")

RAW_DIR = Path(__file__).parent / "data" / "raw"

# Plausible physical ranges (soft checks: out-of-range values are counted, not rejected).
RANGES = {
    "air_temperature_filtered": (-40, 50),
    "sbe37_temperature_filtered": (-2.5, 40),
    "rbr_coda_t_temperature_filtered": (-2.5, 40),
    "ir_thermo_temperature_filtered": (-5, 45),
    "baro_pressure_filtered": (850, 1090),
    "relative_humidity_filtered": (0, 105),
    "wind_speed_world_filtered": (0, 80),
    "wind_gust_filtered": (0, 100),
    "wind_direction_world_filtered": (0, 360),
    "sbe37_practical_salinity_filtered": (0, 42),
    "wave_significant_height": (0, 30),
    "sbe37_o2_saturation_filtered": (0, 200),
}
# Sensors whose calibration is older than this are flagged (soft check).
CALIBRATION_MAX_AGE_YEARS = 3


def dataset_id(drone: str) -> str:
    return f"sd{drone}_{MISSION}"


def staging_branch(drone: str) -> str:
    return f"staging-sd{drone}"


# ---------------------------------------------------------------------------- fetch


@dataclass
class Delivery:
    drone: str
    path: Path
    url: str
    sha256: str
    fetched_at: str


def fetch(drone: str) -> Delivery:
    """Download the drone's whole dataset from ERDDAP as Parquet (with ERDDAP metadata)."""
    url = f"{ERDDAP}/{dataset_id(drone)}.parquetWMeta"
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    path = RAW_DIR / f"{dataset_id(drone)}.parquet"
    with httpx.stream("GET", url, timeout=300, follow_redirects=True) as r:
        r.raise_for_status()
        with path.open("wb") as f:
            for chunk in r.iter_bytes():
                f.write(chunk)
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    return Delivery(drone, path, url, sha, datetime.now(timezone.utc).isoformat(timespec="seconds"))


# ------------------------------------------------------------------- sensor inventory

SENSOR_ATTRS = [
    "device_name", "vendor_name", "model_name", "serial_number", "firmware",
    "last_calibrated", "installed_date", "installed_height", "nominal_sampling_schedule",
]


def sensor_inventory(table: pa.Table, drone: str) -> pd.DataFrame:
    """One row per (variable, sensor) from the per-variable ERDDAP attributes in the Parquet metadata."""
    meta = {k.decode(): v.decode() for k, v in (table.schema.metadata or {}).items()}
    rows = []
    for col in table.column_names:
        attrs = {a: meta.get(f"{col}_{a}") for a in SENSOR_ATTRS}
        if not attrs["device_name"] and not attrs["serial_number"]:
            continue
        rows.append({"drone_id": drone, "variable": col, "units": meta.get(f"{col}_units"), **attrs})
    return pd.DataFrame(rows, columns=["drone_id", "variable", "units", *SENSOR_ATTRS])


# ---------------------------------------------------------------------------- validate


@dataclass
class Report:
    hard_failures: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return not self.hard_failures

    def to_json(self) -> str:
        return json.dumps(
            {"passed": self.passed, "hard_failures": self.hard_failures, "warnings": self.warnings, "stats": self.stats},
            default=str,
        )


def validate(table: pa.Table, drone: str, sensors: pd.DataFrame, expected: pa.Schema | None) -> Report:
    rep = Report()
    df = table.to_pandas()

    # --- hard checks: the delivery is not published if any fail
    if expected is not None:
        got = {f.name: f.type for f in table.schema}
        want = {f.name: f.type for f in expected}
        if set(got) != set(want):
            rep.hard_failures.append(
                f"schema columns differ: missing={sorted(set(want) - set(got))} extra={sorted(set(got) - set(want))}"
            )
        else:
            bad = {k: (str(got[k]), str(want[k])) for k in want if not got[k].equals(want[k])}
            if bad:
                rep.hard_failures.append(f"schema types differ: {bad}")
    if len(df) == 0:
        rep.hard_failures.append("no rows")
        return rep
    ids = df["drone_id"].unique().tolist()
    if ids != [drone]:
        rep.hard_failures.append(f"drone_id column {ids} != expected [{drone}]")
    t = df["time"]
    if t.isna().any():
        rep.hard_failures.append(f"{int(t.isna().sum())} rows with null time")
    if t.duplicated().any():
        rep.hard_failures.append(f"{int(t.duplicated().sum())} duplicate timestamps")
    if not t.is_monotonic_increasing:
        rep.hard_failures.append("time not monotonically increasing")
    if t.min() < MISSION_START or t.max() > MISSION_END:
        rep.hard_failures.append(f"time range {t.min()}..{t.max()} outside mission window")
    lat, lon = df["latitude"], df["longitude"]
    if ((lat < -90) | (lat > 90)).any() or ((lon < -180) | (lon > 180)).any():
        rep.hard_failures.append("latitude/longitude out of bounds")

    # --- soft checks: reported in the snapshot summary for QA/QC
    steps = t.diff().dropna()
    gaps = steps[steps > pd.Timedelta(minutes=1)]
    if len(gaps):
        rep.warnings.append(f"{len(gaps)} time gaps > 1 min (largest {gaps.max()})")
    n_nopos = int((lat.isna() | lon.isna()).sum())
    if n_nopos:
        rep.warnings.append(f"{n_nopos} rows without position")
    # position jumps implying > 10 m/s (a Saildrone does ~1-3 m/s)
    dlat = lat.diff() * 111_000
    dlon = lon.diff() * 111_000 * np.cos(np.radians(lat))
    speed = np.hypot(dlat, dlon) / t.diff().dt.total_seconds()
    n_jumps = int((speed > 10).sum())
    if n_jumps:
        rep.warnings.append(f"{n_jumps} position jumps faster than 10 m/s")
    out_of_range = {}
    for col, (lo, hi) in RANGES.items():
        if col in df:
            n = int(((df[col] < lo) | (df[col] > hi)).sum())
            if n:
                out_of_range[col] = n
    if out_of_range:
        rep.warnings.append(f"values outside plausible range: {out_of_range}")
    all_null = [c for c in df.columns if df[c].isna().all()]
    if all_null:
        rep.warnings.append(f"columns entirely null: {all_null}")
    cutoff = pd.Timestamp(date.today()) - pd.DateOffset(years=CALIBRATION_MAX_AGE_YEARS)
    cal = pd.to_datetime(sensors["last_calibrated"], errors="coerce")
    stale = sensors.loc[cal < cutoff, ["device_name", "last_calibrated"]].drop_duplicates()
    if len(stale):
        rep.warnings.append(
            f"sensors calibrated > {CALIBRATION_MAX_AGE_YEARS}y ago: "
            + "; ".join(f"{r.device_name} ({r.last_calibrated})" for r in stale.itertuples())
        )
    missing_cal = sensors.loc[cal.isna(), "device_name"].dropna().unique().tolist()
    if missing_cal:
        rep.warnings.append(f"sensors without calibration date: {missing_cal}")

    rep.stats = {
        "rows": len(df),
        "time_min": t.min().isoformat(),
        "time_max": t.max().isoformat(),
        "null_fraction": {c: round(float(df[c].isna().mean()), 4) for c in df.columns if df[c].isna().any()},
    }
    return rep


# ------------------------------------------------------------------------------ iceberg


def to_iceberg_arrow(table: pa.Table) -> pa.Table:
    """Drop the ERDDAP schema metadata and cast timestamps to microseconds (Iceberg has no ms)."""
    fields = [
        f.with_type(pa.timestamp("us", f.type.tz)) if pa.types.is_timestamp(f.type) else f for f in table.schema
    ]
    return table.cast(pa.schema(fields)).replace_schema_metadata(None)


def get_catalog():
    client = Client()
    try:
        client.create_iceberg_namespace(
            ORG,
            NAMESPACE,
            description="Saildrone USV observations and sensor inventory (NOAA OCIO prototype: Instrument Sensor Onboarding and Validation)",
            metadata={"use_case": "instrument_onboarding"},
        )
    except Exception as e:  # already exists
        if "exist" not in str(e).lower() and "409" not in str(e):
            raise
    return client.get_iceberg(ORG)


def obs_table(catalog, arrow_schema: pa.Schema):
    ident = (NAMESPACE, OBS_TABLE)
    try:
        return catalog.load_table(ident)
    except NoSuchTableError:
        pass
    tbl = catalog.create_table(
        ident,
        schema=arrow_schema,
        properties={"comment": "Saildrone USV 1-min observations, NOAA AOML/PMEL Hurricane Monitoring 2026 (PMEL ERDDAP)"},
    )
    with tbl.update_spec() as upd:
        upd.add_identity("drone_id")
        upd.add_field("time", DayTransform(), "time_day")
    return catalog.load_table(ident)


def sensor_table(catalog, arrow_schema: pa.Schema):
    ident = (NAMESPACE, SENSOR_TABLE)
    try:
        return catalog.load_table(ident)
    except NoSuchTableError:
        return catalog.create_table(
            ident,
            schema=arrow_schema,
            properties={"comment": "Sensor inventory per Saildrone (device, serial, firmware, calibration), from ERDDAP metadata"},
        )


def ensure_initialized(catalog, ident, arrow: pa.Table):
    """pyiceberg can only branch from an existing snapshot: start main with an empty one."""
    tbl = catalog.load_table(ident)
    if tbl.metadata.current_snapshot_id is None:
        tbl.append(arrow.slice(0, 0), snapshot_properties={"note": "table initialized (empty)"})
        tbl = catalog.load_table(ident)
    return tbl


def stage_on_branch(catalog, ident, arrow: pa.Table, branch: str, props: dict) -> int:
    """Branch off main, append the delivery to the branch, return the new snapshot id."""
    tbl = ensure_initialized(catalog, ident, arrow)
    if branch in tbl.metadata.refs:
        sys.exit(f"{ident[1]}: branch {branch} already exists; publish or remove it first")
    tbl.manage_snapshots().create_branch(tbl.metadata.current_snapshot_id, branch).commit()
    tbl.append(arrow.cast(_normalize(tbl.schema().as_arrow())), snapshot_properties=props, branch=branch)
    return catalog.load_table(ident).snapshot_by_name(branch).snapshot_id


def fast_forward(catalog, ident, branch: str, tag: str) -> int:
    """Move main to the branch head (only if main is its ancestor), tag it, drop the branch."""
    tbl = catalog.load_table(ident)
    snap = tbl.snapshot_by_name(branch)
    if snap is None:
        sys.exit(f"{ident[1]}: no branch {branch!r}")
    main_id, cur, ancestors = tbl.metadata.current_snapshot_id, snap, set()
    while cur is not None:
        ancestors.add(cur.snapshot_id)
        cur = tbl.snapshot_by_id(cur.parent_snapshot_id) if cur.parent_snapshot_id else None
    if main_id not in ancestors:
        sys.exit(f"{ident[1]}: main has moved since staging; re-stage on top of main")
    (
        tbl.manage_snapshots()
        .set_current_snapshot(snapshot_id=snap.snapshot_id)
        .create_tag(snap.snapshot_id, tag)
        .remove_branch(branch)
        .commit()
    )
    return snap.snapshot_id


# ----------------------------------------------------------------------------- commands


def stage(drone: str) -> None:
    if drone not in DRONES:
        sys.exit(f"unknown drone {drone}; expected one of {DRONES}")
    print(f"fetching {dataset_id(drone)} ...")
    d = fetch(drone)
    raw = pq.read_table(d.path)
    print(f"  {raw.num_rows} rows, {raw.num_columns} cols, sha256 {d.sha256[:12]}")
    sensors = sensor_inventory(raw, drone)

    catalog = get_catalog()
    arrow = to_iceberg_arrow(raw)
    obs = obs_table(catalog, arrow.schema)
    obs = ensure_initialized(catalog, (NAMESPACE, OBS_TABLE), arrow)
    # compare in Iceberg terms: the delivery cast the way the table stores it vs the table schema
    rep = validate(arrow, drone, sensors, _normalize(obs.schema().as_arrow()))

    print(f"validation: {'PASS' if rep.passed else 'FAIL'}")
    for f in rep.hard_failures:
        print(f"  HARD  {f}")
    for w in rep.warnings:
        print(f"  WARN  {w}")
    if not rep.passed:
        sys.exit("not staged: hard validation failures")

    branch = staging_branch(drone)
    props = {
        "delivery.drone_id": drone,
        "delivery.source_url": d.url,
        "delivery.sha256": d.sha256,
        "delivery.fetched_at": d.fetched_at,
        "validation.passed": str(rep.passed).lower(),
    }
    obs_snap = stage_on_branch(
        catalog, (NAMESPACE, OBS_TABLE), arrow, branch, {**props, "validation.report": rep.to_json()}
    )
    print(f"staged {arrow.num_rows} rows on {OBS_TABLE}@{branch} (snapshot {obs_snap})")

    sensors_arrow = pa.Table.from_pandas(sensors, preserve_index=False)
    sensor_table(catalog, sensors_arrow.schema)
    s_snap = stage_on_branch(catalog, (NAMESPACE, SENSOR_TABLE), sensors_arrow, branch, props)
    print(f"staged {len(sensors)} sensor rows on {SENSOR_TABLE}@{branch} (snapshot {s_snap})")


def _normalize(schema: pa.Schema | None) -> pa.Schema | None:
    """Iceberg returns large_string for strings; compare as plain string."""
    if schema is None:
        return None
    return pa.schema(
        [f.with_type(pa.string()) if pa.types.is_large_string(f.type) else f for f in schema]
    )


def publish(drone: str) -> None:
    catalog = get_catalog()
    branch = staging_branch(drone)
    obs = catalog.load_table((NAMESPACE, OBS_TABLE))
    snap = obs.snapshot_by_name(branch)
    if snap is None:
        sys.exit(f"no staging branch {branch!r}")
    if snap.summary.get("validation.passed") != "true":
        sys.exit("staging snapshot did not pass validation")
    tag = f"sd{drone}-validated"
    for tbl in (OBS_TABLE, SENSOR_TABLE):
        sid = fast_forward(catalog, (NAMESPACE, tbl), branch, tag)
        print(f"published {tbl}: main -> {sid}, tagged {tag}")


def discard(drone: str) -> None:
    """Reject a delivery: drop its staging branch from both tables (main is untouched)."""
    catalog = get_catalog()
    branch = staging_branch(drone)
    for tbl in (OBS_TABLE, SENSOR_TABLE):
        t = catalog.load_table((NAMESPACE, tbl))
        if branch in t.metadata.refs:
            t.manage_snapshots().remove_branch(branch).commit()
            print(f"discarded {tbl}@{branch}")


def status() -> None:
    catalog = get_catalog()
    obs = catalog.load_table((NAMESPACE, OBS_TABLE))
    print(f"{NAMESPACE}.{OBS_TABLE}  main={obs.metadata.current_snapshot_id}")
    for name, ref in obs.metadata.refs.items():
        s = obs.snapshot_by_id(ref.snapshot_id)
        print(f"  {ref.snapshot_ref_type.value:6} {name:24} {ref.snapshot_id}  drone={s.summary.get('delivery.drone_id')}"
              f"  rows+={s.summary.get('added-records')}  valid={s.summary.get('validation.passed')}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("stage", "publish", "discard"):
        s = sub.add_parser(name)
        s.add_argument("drone", help="drone number, e.g. 1040")
    sub.add_parser("status")
    a = p.parse_args()
    if a.cmd == "stage":
        stage(a.drone)
    elif a.cmd == "publish":
        publish(a.drone)
    elif a.cmd == "discard":
        discard(a.drone)
    else:
        status()


if __name__ == "__main__":
    main()
