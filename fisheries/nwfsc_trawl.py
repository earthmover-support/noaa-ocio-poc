"""NWFSC West Coast Groundfish Bottom Trawl Survey (FRAM Data Warehouse API) -> Arraylake Iceberg.

Source: NOAA Fisheries Northwest Fisheries Science Center FRAM Data Warehouse public API (the endpoint the
`nwfscSurvey` R package uses), project "Groundfish Slope and Shelf Combination Survey" (WCGBTS), annual
since 2003 (no survey in 2020), Washington to California shelf and slope, ~55-1280 m.

Tables (namespace `trawl_surveys` in org `noaa-ocio-poc`):
    nwfsc_groundfish_haul   one row per tow (position, depth, gear temperature/O2/salinity, effort, performance)
    nwfsc_groundfish_catch  one row per catch record (taxon, weight, count, CPUE); positive tows only

Full refresh, one year per API request, QC report in the snapshot summary.

Usage:  uv run python nwfsc_trawl.py
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import httpx
import pandas as pd

from common import USER_AGENT, catalog, report_qc, to_arrow, write

API = "https://www.webapps.nwfsc.noaa.gov/trips/api/v1/source"
PROJECT = "Groundfish Slope and Shelf Combination Survey"
FIRST_YEAR = 2003

HAUL_VARS = [
    "year", "project", "vessel", "pass", "leg", "trawl_id", "datetime_utc_iso",
    "sampling_start_hhmmss", "sampling_end_hhmmss",
    "latitude_dd", "longitude_dd", "gear_start_latitude_dd", "gear_start_longitude_dd",
    "gear_end_latitude_dd", "gear_end_longitude_dd", "depth_hi_prec_m",
    "temperature_at_gear_c_der", "temperature_at_surface_c_der", "o2_at_gear_ml_per_l_der",
    "salinity_at_gear_psu_der", "fluorescence_at_surface_mg_per_m3_der", "turbidity_ntu_der",
    "area_swept_ha_der", "net_height_m_der", "net_width_m_der", "door_width_m_der",
    "vertebrate_weight_kg", "invertebrate_weight_kg", "nonspecific_organics_weight_kg",
    "performance", "station_invalid",
]
CATCH_VARS = [
    "year", "project", "vessel", "tow", "trawl_id", "common_name", "scientific_name", "partition",
    "total_catch_numbers", "total_catch_wt_kg", "subsample_count", "subsample_wt_kg",
    "cpue_kg_per_ha_der", "performance", "station_invalid", "depth_m",
]
COMMENTS = {
    "nwfsc_groundfish_haul": "NWFSC West Coast Groundfish Bottom Trawl Survey tows (FRAM Data Warehouse). One row per tow.",
    "nwfsc_groundfish_catch": "NWFSC West Coast Groundfish Bottom Trawl Survey catch records (FRAM Data Warehouse). Positive tows only.",
}


def url(table: str, year: int, variables: list[str]) -> str:
    # operation_haul_fact filters on `year`; catch_fact on `date_dim$year` (as in nwfscSurvey::get_url)
    yf = "year" if table == "trawl.operation_haul_fact" else "date_dim$year"
    project = PROJECT.replace(" ", "%20")
    return (f"{API}/{table}/selection.json?filters=project={project},{yf}>={year},{yf}<={year}"
            f"&variables={','.join(variables)}")


def fetch(table: str, variables: list[str], years: range) -> pd.DataFrame:
    frames = []
    with httpx.Client(timeout=600, headers={"User-Agent": USER_AGENT}) as http:
        for y in years:
            for attempt in range(5):
                try:
                    r = http.get(url(table, y, variables))
                    r.raise_for_status()
                    break
                except httpx.HTTPError:
                    if attempt == 4:
                        raise
                    time.sleep(2**attempt)
            rows = r.json()
            print(f"  {table} {y}: {len(rows):,} rows")
            if rows:
                frames.append(pd.DataFrame(rows))
    return pd.concat(frames, ignore_index=True)


def qc(haul: pd.DataFrame, catch: pd.DataFrame) -> dict:
    hard, warn = [], []
    if haul["trawl_id"].duplicated().any():
        hard.append(f"{int(haul['trawl_id'].duplicated().sum())} duplicate trawl_id in haul")
    orphan = int((~catch["trawl_id"].isin(haul["trawl_id"])).sum())
    if orphan:
        hard.append(f"{orphan} catch rows reference unknown trawl_id")
    dup = int(catch.duplicated(["trawl_id", "scientific_name", "partition"]).sum())
    if dup:
        warn.append(f"{dup} catch rows repeat (trawl_id, scientific_name, partition): separate records of the same taxon")
    no_name = int(catch["scientific_name"].isna().sum())
    if no_name:
        warn.append(f"{no_name} catch rows without scientific_name")
    for col, lo, hi in [
        ("latitude_dd", 31, 49), ("longitude_dd", -127, -116), ("depth_hi_prec_m", 30, 1400),
        ("temperature_at_gear_c_der", 0, 20), ("temperature_at_surface_c_der", 0, 30),
    ]:
        n = int(((haul[col] < lo) | (haul[col] > hi)).sum())
        if n:
            warn.append(f"{n} tows with {col} outside [{lo}, {hi}]")
    for col in ["total_catch_wt_kg", "total_catch_numbers", "cpue_kg_per_ha_der"]:
        n = int((catch[col] < 0).sum())
        if n:
            warn.append(f"{n} catch rows with negative {col}")
    unsat = int((haul["performance"] != "Satisfactory").sum())
    if unsat:
        warn.append(f"{unsat} tows with performance != Satisfactory (keep for completeness; filter for indices)")
    no_t = int(haul["temperature_at_gear_c_der"].isna().sum())
    if no_t:
        warn.append(f"{no_t} tows without gear temperature")
    stats = {
        "tows": len(haul), "catch_rows": len(catch),
        "taxa": int(catch["scientific_name"].nunique()),
        "years": sorted(int(y) for y in haul["year"].unique()),
    }
    return {"passed": not hard, "hard_failures": hard, "warnings": warn, "stats": stats}


def main() -> None:
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    years = range(FIRST_YEAR, datetime.now(timezone.utc).year + 1)
    haul = fetch("trawl.operation_haul_fact", HAUL_VARS, years)
    catch = fetch("trawl.catch_fact", CATCH_VARS, years)
    report = qc(haul, catch)
    report_qc(report)
    cat = catalog()
    for name, df, src, part, tcols in [
        ("nwfsc_groundfish_haul", haul, "trawl.operation_haul_fact", "year", ("datetime_utc_iso",)),
        ("nwfsc_groundfish_catch", catch, "trawl.catch_fact", "year", ()),
    ]:
        props = {
            "source.url": f"{API}/{src}/selection.json?filters=project={PROJECT}",
            "source.fetched_at": fetched_at,
            "qc.passed": "true",
            "qc.report": json.dumps(report, default=str),
        }
        write(cat, name, to_arrow(df, time_cols=tcols), props, COMMENTS[name], partition=part)


if __name__ == "__main__":
    main()
