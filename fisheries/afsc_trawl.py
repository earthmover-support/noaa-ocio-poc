"""AFSC groundfish bottom trawl surveys (NOAA Fisheries FOSS API) -> Arraylake Iceberg.

Source: NOAA Fisheries One Stop Shop (FOSS) public ORDS API, Alaska Fisheries Science Center
RACE/GAP bottom trawl surveys (Gulf of Alaska, Aleutian Islands, eastern/northern Bering Sea, Bering slope).

Tables (namespace `trawl_surveys` in org `noaa-ocio-poc`):
    afsc_groundfish_haul     one row per trawl haul (position, depth, temperatures, effort)
    afsc_groundfish_catch    one row per species per haul (weight, count, CPUE)
    afsc_groundfish_species  species lookup (scientific/common name, WoRMS, ITIS)

Each run is a full refresh: QC checks run first, then every table is overwritten in one snapshot each,
with the QC report and source URL in the snapshot summary. Iceberg keeps the earlier snapshots.

Usage:  uv run python afsc_trawl.py
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import httpx
import pandas as pd

from common import USER_AGENT, catalog, report_qc, to_arrow, write

FOSS = "https://apps-st.fisheries.noaa.gov/ods/foss"
PAGE = 10_000

SOURCES = {
    "afsc_groundfish_haul": "afsc_groundfish_survey_haul",
    "afsc_groundfish_catch": "afsc_groundfish_survey_catch",
    "afsc_groundfish_species": "afsc_groundfish_survey_species",
}
COMMENTS = {
    "afsc_groundfish_haul": "AFSC RACE/GAP bottom trawl survey hauls (NOAA Fisheries FOSS). One row per haul.",
    "afsc_groundfish_catch": "AFSC RACE/GAP bottom trawl survey catch (NOAA Fisheries FOSS). One row per species per haul.",
    "afsc_groundfish_species": "AFSC RACE/GAP survey species lookup (NOAA Fisheries FOSS).",
}


def fetch(endpoint: str) -> pd.DataFrame:
    rows, offset = [], 0
    with httpx.Client(timeout=120, headers={"User-Agent": USER_AGENT}) as http:
        while True:
            for attempt in range(5):
                try:
                    r = http.get(f"{FOSS}/{endpoint}/", params={"limit": PAGE, "offset": offset})
                    r.raise_for_status()
                    break
                except httpx.HTTPError:
                    if attempt == 4:
                        raise
                    time.sleep(2**attempt)
            d = r.json()
            rows.extend(d["items"])
            offset += d["count"]
            if not d["hasMore"]:
                break
    print(f"  {endpoint}: {offset:,} rows")
    df = pd.DataFrame(rows).drop(columns=["links"], errors="ignore")
    return df


def qc(haul: pd.DataFrame, catch: pd.DataFrame, species: pd.DataFrame) -> dict:
    """Referential and range checks. Hard failures stop the load; warnings are recorded."""
    hard, warn = [], []
    if haul["hauljoin"].duplicated().any():
        hard.append(f"{int(haul['hauljoin'].duplicated().sum())} duplicate hauljoin in haul")
    if species["species_code"].duplicated().any():
        hard.append(f"{int(species['species_code'].duplicated().sum())} duplicate species_code in species")
    dup = catch.duplicated(["hauljoin", "species_code"]).sum()
    if dup:
        hard.append(f"{int(dup)} duplicate (hauljoin, species_code) in catch")
    orphan_h = (~catch["hauljoin"].isin(haul["hauljoin"])).sum()
    if orphan_h:
        hard.append(f"{int(orphan_h)} catch rows reference unknown hauljoin")
    orphan_s = (~catch["species_code"].isin(species["species_code"])).sum()
    if orphan_s:
        warn.append(f"{int(orphan_s)} catch rows reference species_code missing from species table")
    for col, lo, hi in [
        ("latitude_dd_start", 40, 75), ("longitude_dd_start", -180, 180),
        ("depth_m", 0, 2000), ("bottom_temperature_c", -2.5, 20), ("surface_temperature_c", -2.5, 25),
    ]:
        n = int(((haul[col] < lo) | (haul[col] > hi)).sum())
        if n:
            warn.append(f"{n} hauls with {col} outside [{lo}, {hi}]")
    for col in ["weight_kg", "count", "cpue_kgkm2", "cpue_nokm2"]:
        n = int((catch[col] < 0).sum())
        if n:
            warn.append(f"{n} catch rows with negative {col}")
    no_bt = int(haul["bottom_temperature_c"].isna().sum())
    if no_bt:
        warn.append(f"{no_bt} hauls without bottom temperature")
    stats = {
        "hauls": len(haul), "catch_rows": len(catch), "species": len(species),
        "years": [int(haul["year"].min()), int(haul["year"].max())],
        "surveys": haul.groupby("srvy").size().to_dict(),
    }
    return {"passed": not hard, "hard_failures": hard, "warnings": warn, "stats": stats}


def main() -> None:
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    frames = {name: fetch(ep) for name, ep in SOURCES.items()}
    report = qc(frames["afsc_groundfish_haul"], frames["afsc_groundfish_catch"], frames["afsc_groundfish_species"])
    report_qc(report)
    cat = catalog()
    for name, df in frames.items():
        props = {
            "source.url": f"{FOSS}/{SOURCES[name]}/",
            "source.fetched_at": fetched_at,
            "qc.passed": "true",
            "qc.report": json.dumps(report, default=str),
        }
        write(cat, name, to_arrow(df, time_cols=("date_time",)), props, COMMENTS[name],
              partition="srvy" if name == "afsc_groundfish_haul" else None)


if __name__ == "__main__":
    main()
