"""NEFSC fisheries-independent surveys (NODD bucket gs://nmfs_odp_nefsc) -> Arraylake Iceberg.

Source: NOAA Fisheries Northeast Fisheries Science Center survey database (SVDBS) extracts, published on
NOAA Open Data Dissemination at gs://nmfs_odp_nefsc/PARR/PEMAD/ESB/. Every survey ships the same five tables
(cruises, stations, catch, length frequencies, individual biology), loaded as `nefsc_<survey>_<part>`:

    survey            namespace        source (InPort item)                               partition
    bottom_trawl      trawl_surveys    fall 22560, spring 22561, summer 22562, winter 22563  season
    sea_scallop       dredge_surveys   22564 (scallop dredge survey)                      -
    surfclam_quahog   dredge_surveys   22565 (Atlantic surf clam / ocean quahog dredge)    -

The SVDBS species list and strata (`nefsc_species`, `nefsc_strata`) are written to each namespace used.
Codes (cruise, stratum, tow, station, ID, SVSPP...) keep their leading zeros as strings; measurement columns
become numbers. Full refresh, QC report in each snapshot summary.

Usage:  uv run python nefsc_surveys.py bottom_trawl | sea_scallop | surfclam_quahog
"""

from __future__ import annotations

import argparse
import io
import json
import zipfile
from datetime import datetime, timezone

import obstore
import pandas as pd
from obstore.store import GCSStore

from common import catalog, report_qc, to_arrow, write

BUCKET = "nmfs_odp_nefsc"
PREFIX = "PARR/PEMAD/ESB"
SUPPORT = "SVDBS/SVDBS_SupportTables.zip"

SURVEYS = {
    "bottom_trawl": {
        "namespace": "trawl_surveys",
        "title": "bottom trawl survey (fall/spring/summer/winter)",
        "zips": {
            "FALL": "22560/22560_NEFSCFallFisheriesIndependentBottomTrawlData.zip",
            "SPRING": "22561/22561_NEFSCSpringFisheriesIndependentBottomTrawlData.zip",
            "SUMMER": "22562/22562_NEFSCSummerFisheriesIndependentBottomTrawlData.zip",
            "WINTER": "22563/22563_NEFSCWinterFisheriesIndependentBottomTrawlSurveyData.zip",
        },
        "partition": "season",
    },
    "sea_scallop": {
        "namespace": "dredge_surveys",
        "title": "sea scallop dredge survey",
        "zips": {None: "22564/22564_NEFSCSeaScallopFisheriesIndependentSurveyData.zip"},
        "partition": None,
    },
    "surfclam_quahog": {
        "namespace": "dredge_surveys",
        "title": "Atlantic surf clam / ocean quahog dredge survey",
        "zips": {None: "22565/22565_NEFSCAltanticSurfClamOceanQuahogFisheriesIndependentSurveyData.zip"},
        "partition": None,
    },
}
PARTS = {  # file suffix in each zip -> (table part, description)
    "SVDBS_CRUISES": ("cruise", "cruises"),
    "UNION_FSCS_SVSTA": ("station", "stations/tows"),
    "UNION_FSCS_SVCAT": ("catch", "catch per species/sex per tow"),
    "UNION_FSCS_SVLEN": ("length", "length frequencies"),
    "UNION_FSCS_SVBIO": ("biology", "individual animal biology (length, weight, sex, maturity, age)"),
}
# Code-like columns: always strings (leading zeros matter)
CODE_COLS = {
    "strgrp_desc", "stratum_name", "cruise6", "cruise", "stratum", "tow", "station", "status_code", "id", "svspp", "catchsex", "statype",
    "haul", "gearcond", "shg", "type_code", "operation_code", "gear_code", "acquisition_code", "toga",
    "area", "svvessel", "crunum", "svgear", "purpose_code", "indid", "sex", "maturity", "age_data_flag",
}
TIME_COLS = ("begin_gmt_towdate", "end_gmt_towdate")


def read_species_list(raw: bytes) -> pd.DataFrame:
    """SVDBS_SVSPECIES_LIST.csv is unquoted and common names contain commas: split on first and last comma."""
    rows = []
    for line in raw.decode("latin-1").splitlines()[1:]:
        if not line.strip():
            continue
        sci, rest = line.split(",", 1)
        com, code = rest.rsplit(",", 1)
        rows.append({"sciname": sci.strip(), "comname": com.strip(), "svspp": code.strip()})
    return pd.DataFrame(rows)


def read_zip(store, path: str, only: set[str] | None = None) -> dict[str, pd.DataFrame]:
    data = bytes(obstore.get(store, f"{PREFIX}/{path}").bytes())
    out = {}
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for name in z.namelist():
            if only is not None and name not in only:
                continue
            if name == "SVDBS_SVSPECIES_LIST.csv":
                out[name] = read_species_list(z.read(name))
            elif name.lower().endswith(".csv"):
                df = pd.read_csv(z.open(name), dtype=str, keep_default_na=False, encoding="latin-1")
                df.columns = [c.strip().strip('"').strip().lower() for c in df.columns]  # summer/winter headers are double-quoted
                out[name] = df
    return out


def typed(df: pd.DataFrame) -> pd.DataFrame:
    """Blank -> null; non-code columns that are entirely numeric -> float64; GMT tow dates -> timestamps."""
    df = df.apply(lambda s: s.str.strip()).replace("", None)
    for c in df.columns:
        if c in CODE_COLS or c in TIME_COLS or c == "season":
            continue
        num = pd.to_numeric(df[c], errors="coerce")
        if num.notna().sum() == df[c].notna().sum():  # every non-null value parsed
            df[c] = num.astype("float64")
    for c in TIME_COLS:
        if c in df:
            df[c] = pd.to_datetime(df[c], format="%m/%d/%Y %H:%M:%S", errors="coerce", utc=True)
    return df


def qc(t: dict[str, pd.DataFrame], prefix: str) -> dict:
    hard, warn = [], []
    sta, cat, ln, bio = (t[f"{prefix}_{p}"] for p in ("station", "catch", "length", "biology"))
    sp = t["nefsc_species"]
    if sta["id"].isna().any():
        hard.append(f"{int(sta['id'].isna().sum())} stations without id")
    if sta["id"].duplicated().any():
        hard.append(f"{int(sta['id'].duplicated().sum())} duplicate station id")
    n = int((~cat["id"].isin(sta["id"])).sum())
    if n:
        hard.append(f"{n} catch rows reference unknown station id")
    for name, df in [("length", ln), ("biology", bio)]:
        o = df[~df["id"].isin(sta["id"])]
        if len(o):  # known source issue (bottom trawl): some 1970s tows have length/biology but no station record
            warn.append(f"{len(o)} {name} rows ({o['id'].nunique()} tows, cruises {sorted(o['cruise6'].unique())[:8]}) "
                        "have no station record in the source; kept")
    dup = int(cat.duplicated(["id", "svspp", "catchsex"]).sum())
    if dup:
        warn.append(f"{dup} catch rows repeat (id, svspp, catchsex)")
    unk = sorted(set(cat["svspp"].dropna()) - set(sp["svspp"]))
    if unk:
        warn.append(f"{len(unk)} catch svspp codes not in species list: {unk[:10]}")
    for col, lo, hi in [("decdeg_beglat", 32, 46), ("decdeg_beglon", -77, -64), ("avgdepth", 0, 1000),
                        ("bottemp", -2, 30), ("surftemp", -2, 32)]:
        if col in sta:
            n = int(((sta[col] < lo) | (sta[col] > hi)).sum())
            if n:
                warn.append(f"{n} stations with {col} outside [{lo}, {hi}]")
    if "begin_gmt_towdate" in sta:
        bad_t = int(sta["begin_gmt_towdate"].isna().sum())
        if bad_t:
            warn.append(f"{bad_t} stations without a parseable GMT tow time")
    stats = {name.replace(f"{prefix}_", "").replace("nefsc_", ""): len(df) for name, df in t.items()}
    cr = t[f"{prefix}_cruise"]
    if "year" in cr:
        yrs = pd.to_numeric(cr["year"], errors="coerce")
        stats["years"] = [int(yrs.min()), int(yrs.max())]
        if "season" in cr:
            stats["years_by_season"] = {s: [int(g.min()), int(g.max())] for s, g in yrs.groupby(cr["season"])}
    return {"passed": not hard, "hard_failures": hard, "warnings": warn, "stats": stats}


def load(survey: str) -> None:
    cfg = SURVEYS[survey]
    prefix, ns = f"nefsc_{survey}", cfg["namespace"]
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    store = GCSStore(BUCKET, skip_signature=True)
    parts: dict[str, list[pd.DataFrame]] = {f"{prefix}_{p}": [] for p, _ in PARTS.values()}
    for season, path in cfg["zips"].items():
        print(f"  reading {season or survey} ({path})")
        for fname, df in read_zip(store, path).items():
            part = next(p for suffix, (p, _) in PARTS.items() if fname.endswith(f"{suffix}.csv"))
            if season is not None and "season" not in df:
                df.insert(0, "season", season)
            parts[f"{prefix}_{part}"].append(df)
    tables = {t: typed(pd.concat(dfs, ignore_index=True)) for t, dfs in parts.items()}
    support = read_zip(store, SUPPORT, only={"SVDBS_SVSPECIES_LIST.csv", "SVDBS_SVMSTRATA.csv"})
    tables["nefsc_species"] = support["SVDBS_SVSPECIES_LIST.csv"].replace("", None)
    tables["nefsc_strata"] = typed(support["SVDBS_SVMSTRATA.csv"])

    report = qc(tables, prefix)
    report_qc(report)
    cat = catalog(ns)
    comments = {f"{prefix}_{p}": f"NEFSC {cfg['title']}: {d}. SVDBS extract via NODD gs://{BUCKET}."
                for p, d in PARTS.values()}
    comments["nefsc_species"] = "NEFSC survey database (SVDBS) species list."
    comments["nefsc_strata"] = "NEFSC survey strata (SVDBS SVMSTRATA): stratum code, name, area, bounds."
    for name, df in tables.items():
        lookup = name in ("nefsc_species", "nefsc_strata")
        src = SUPPORT if lookup else ", ".join(cfg["zips"].values())
        props = {
            "source.url": f"gs://{BUCKET}/{PREFIX}/ ({src})",
            "source.fetched_at": fetched_at,
            "qc.passed": "true",
            "qc.report": json.dumps(report, default=str),
        }
        write(cat, name, to_arrow(df), props, comments[name],
              partition=None if lookup else cfg["partition"], namespace=ns)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("surveys", nargs="+", choices=list(SURVEYS))
    for s in p.parse_args().surveys:
        print(f"== {s}")
        load(s)


if __name__ == "__main__":
    main()
