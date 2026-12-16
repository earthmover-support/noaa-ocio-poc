"""Discovery-metadata tag scheme for every noaa-ocio-poc repo and Iceberg namespace, plus a tag line in each listing.

Arraylake repos and Iceberg namespaces carry typed discovery metadata that can be filtered, e.g.
    Client().list_repos("noaa-ocio-poc", filter_metadata={"line_office": "NMFS"})
    Client().list_iceberg_namespaces("noaa-ocio-poc", filter_metadata={"use_case": "fisheries_survey_data"})
Exchange-listing `categories` are a fixed set of science domains (climate, weather, earth_observation, oceanography,
hydrology, geology, planetary, ecology, genomics, biology, imaging), so the same tags are written into each listing's
readme as a "Tags" block instead.

Scheme (controlled vocabularies; list-valued keys may hold several values):
- use_case     numerical_weather_prediction | deep_sea_mining | instrument_sensor_onboarding |
               partner_commercial_data | ocean_video_monitoring | fisheries_survey_data      (the OCIO deck's six cards)
- line_office  NWS | OAR | NOS | NMFS | NESDIS | OMAO | external                    (NOAA line office owning the data)
- data_type    model_forecast | model_analysis | model_hindcast | climate_projection | satellite | radar | surface_obs |
               upper_air | ocean_obs | survey | acoustic | imagery | video | annotations | events
- domain       atmosphere | ocean | hydrology | seafloor | biology
- region       global | conus | alaska | us_northeast | us_west_coast | north_atlantic | north_pacific | south_pacific |
               pacific_islands | great_lakes | gulf_of_mexico
- source       where the data comes from (NODD, NCEI, NOAA Fisheries FOSS, OBIS, PMEL ERDDAP, ...)
- prepared_by  who built the Icechunk store / Iceberg tables: earthmover | dynamical.org | noaa | atmoscale |
               earthmover-biology | earthmover-public | gfdl
- storage      icechunk_virtual | icechunk_native | iceberg
- program      short dataset/program name (HRRR, GFS, CEFI, GHCN-Daily, ...)

Usage:  uv run --project deep-sea-mining python tags.py [apply|listings|check]
"""

from __future__ import annotations

import asyncio
import json
import re
import sys

from arraylake import Client
from arraylake.api_utils import ArraylakeHttpClient

from exchange_subscription_listings import API, ORG

NWP, DSM, INS, PCD, OVM, FSD = ("numerical_weather_prediction", "deep_sea_mining", "instrument_sensor_onboarding",
                                "partner_commercial_data", "ocean_video_monitoring", "fisheries_survey_data")


def t(program, use_case, line_office, data_type, domain, region, source, prepared_by, storage):
    return dict(program=program, use_case=use_case, line_office=line_office, data_type=data_type, domain=domain,
                region=region, source=source, prepared_by=prepared_by, storage=storage)


def dyn(program, line_office, data_type, region, virtual):
    """dynamical.org NOAA stores: externally processed NOAA model data (also counts as partner-processed)."""
    return t(program, [NWP, PCD], line_office, data_type, ["atmosphere"], region,
             "NODD", "dynamical.org", "icechunk_virtual" if virtual else "icechunk_native")


def cefi(region, kind):
    return t("CEFI MOM6-COBALT", [FSD], ["OAR", "NMFS"], [kind], ["ocean", "biology"], region, "NODD", "noaa",
             "icechunk_virtual")


REPOS = {
    # NWP: models (dynamical.org imports)
    **{n: dyn("GFS", ["NWS"], [k], ["global"], "virtual" in n) for n, k in [
        ("noaa-gfs-analysis", "model_analysis"), ("noaa-gfs-analysis-virtual", "model_analysis"),
        ("noaa-gfs-forecast", "model_forecast"), ("noaa-gfs-forecast-virtual", "model_forecast")]},
    **{n: dyn("GEFS", ["NWS"], [k], ["global"], "virtual" in n) for n, k in [
        ("noaa-gefs-analysis", "model_analysis"), ("noaa-gefs-analysis-0-25-degree-virtual", "model_analysis"),
        ("noaa-gefs-forecast-10-day-0-25-degree-virtual", "model_forecast"),
        ("noaa-gefs-forecast-16-day-0-5-degree-virtual", "model_forecast"),
        ("noaa-gefs-forecast-35-day", "model_forecast"), ("noaa-gefs-forecast-35-day-0-5-degree-virtual", "model_forecast")]},
    **{n: dyn("HRRR", ["NWS", "OAR"], [k], ["conus"], "virtual" in n) for n, k in [
        ("noaa-hrrr-analysis", "model_analysis"), ("noaa-hrrr-analysis-virtual", "model_analysis"),
        ("noaa-hrrr-forecast-18-hour-virtual", "model_forecast"), ("noaa-hrrr-forecast-48-hour", "model_forecast"),
        ("noaa-hrrr-forecast-48-hour-virtual", "model_forecast"),
        ("noaa-hrrr-forecast-48-hour-virtual-subscription", "model_forecast")]},
    **{n: dyn("RRFS", ["NWS"], ["model_forecast"], ["conus"], True) for n in [
        "noaa-rrfs-forecast-18-hour-virtual", "noaa-rrfs-forecast-84-hour-virtual",
        "noaa-rrfs-forecast-sub-hourly-virtual", "noaa-rrfs-ens-forecast-virtual"]},
    **{n: dyn("REFS", ["NWS"], ["model_forecast"], ["conus"], True) for n in [
        "noaa-refs-forecast-3-hourly-virtual", "noaa-refs-forecast-hourly-virtual"]},
    **{n: dyn(p, ["NWS"], ["model_analysis", "surface_obs"], ["conus"], True) for n, p in [
        ("noaa-rtma-analysis-virtual", "RTMA"), ("noaa-rtma-ru-analysis-virtual", "RTMA-RU"),
        ("noaa-urma-analysis-virtual", "URMA")]},
    # NWP: radar and satellite
    **{n: t("MRMS", [NWP, PCD], ["OAR", "NWS"], ["radar"], ["atmosphere", "hydrology"], ["conus"], "NODD",
            "dynamical.org", "icechunk_native")
       for n in ["noaa-mrms-conus-analysis-hourly", "noaa-mrms-conus-analysis-hourly-subscription"]},
    **{n: t("NEXRAD Level II", [NWP, PCD], ["NWS"], ["radar"], ["atmosphere"], ["conus"], "NODD", "atmoscale",
            "icechunk_native") for n in ["nexrad-klot", "nexrad-klot-subscription"]},
    "goes19": t("GOES-19 ABI", [NWP], ["NESDIS"], ["satellite"], ["atmosphere"], ["global"], "NODD", "earthmover",
                "icechunk_virtual"),
    "gk2a-ami-full-disk": t("GK-2A AMI", [PCD, NWP], ["external", "NESDIS"], ["satellite"], ["atmosphere"],
                            ["global", "north_pacific"], "NODD (KMA NMSC)", "earthmover", "icechunk_virtual"),
    "goes-16-subscription": t("GOES-16 ABI", [NWP], ["NESDIS"], ["satellite"], ["atmosphere"], ["global"], "NODD",
                              "earthmover-public", "icechunk_virtual"),
    # hydrology and climate
    "noaa-aorc-1km": t("AORC", [NWP], ["NWS"], ["model_analysis"], ["atmosphere", "hydrology"], ["conus"], "NODD",
                       "earthmover", "icechunk_virtual"),
    "noaa-nwm-retrospective-3-0": t("National Water Model", [NWP], ["NWS"], ["model_hindcast"], ["hydrology"],
                                    ["conus", "alaska", "pacific_islands"], "NODD", "earthmover", "icechunk_virtual"),
    **{n: t("GFDL SPEAR", [NWP, PCD], ["OAR"], ["climate_projection", "model_hindcast"], ["atmosphere", "ocean"],
            ["global"], "NODD", "gfdl", "icechunk_virtual")
       for n in ["gfdl-spear-large-ensembles", "gfdl-spear-large-ensembles-subscription"]},
    # ocean models (CEFI)
    "cefi-nwa12-hindcast": cefi(["north_atlantic", "us_northeast", "gulf_of_mexico"], "model_hindcast"),
    "cefi-nwa12-seasonal-forecast": cefi(["north_atlantic", "us_northeast", "gulf_of_mexico"], "model_forecast"),
    "cefi-nwa12-seasonal-reforecast": cefi(["north_atlantic", "us_northeast", "gulf_of_mexico"], "model_hindcast"),
    "cefi-nwa12-decadal-forecast": cefi(["north_atlantic", "us_northeast", "gulf_of_mexico"], "model_forecast"),
    "cefi-nwa12-multi-decadal-outlook": cefi(["north_atlantic", "us_northeast", "gulf_of_mexico"], "climate_projection"),
    "cefi-nep10k-hindcast": cefi(["north_pacific", "alaska", "us_west_coast"], "model_hindcast"),
    "cefi-nep10k-seasonal-forecast": cefi(["north_pacific", "alaska", "us_west_coast"], "model_forecast"),
    "cefi-nep10k-seasonal-reforecast": cefi(["north_pacific", "alaska", "us_west_coast"], "model_hindcast"),
    "cefi-hic6k-hindcast": cefi(["pacific_islands"], "model_hindcast"),
    # ocean observations, seafloor, fisheries, video
    "noaa-gdp-drifters": t("Global Drifter Program", [INS], ["OAR"], ["ocean_obs"], ["ocean"], ["global"], "NODD",
                           "earthmover", "icechunk_virtual"),
    "noaa-wcsd-echograms": t("Water-Column Sonar (EK60)", [FSD, INS], ["NESDIS", "NMFS"], ["acoustic", "survey"],
                             ["ocean", "biology"], ["us_northeast", "us_west_coast", "alaska"], "NODD", "earthmover",
                             "icechunk_virtual"),
    "deep-sea-minerals": t("Marine Critical Minerals survey", [DSM, OVM], ["NOS", "OAR"], ["survey", "imagery", "acoustic"],
                           ["seafloor"], ["south_pacific", "pacific_islands"], "NODD", "earthmover", "icechunk_virtual"),
    **{n: t("SanctSound", [FSD], ["NOS", "NMFS"], ["acoustic"], ["ocean", "biology"],
            ["us_west_coast", "us_northeast"], "NODD", "earthmover-biology", "icechunk_virtual")
       for n in ["sanctsound", "sanctsound-subscription"]},
    "trawl-camera-video": t("AFSC MACE trawl camera", [OVM, FSD], ["NMFS"], ["video"], ["ocean", "biology"], ["alaska"],
                            "NODD", "earthmover", "icechunk_virtual"),
}

NAMESPACES = {
    "saildrone": t("Saildrone Hurricane Monitoring 2026", [INS, PCD], ["OAR"], ["ocean_obs", "surface_obs"],
                   ["ocean", "atmosphere"], ["north_atlantic", "gulf_of_mexico"], "PMEL ERDDAP", "earthmover", "iceberg"),
    "trawl_surveys": t("NOAA Fisheries bottom trawl surveys", [FSD], ["NMFS"], ["survey"], ["biology", "ocean"],
                       ["alaska", "us_west_coast", "us_northeast"], "NOAA Fisheries FOSS, FRAM, NODD", "earthmover", "iceberg"),
    "dredge_surveys": t("NEFSC dredge surveys", [FSD], ["NMFS"], ["survey"], ["biology", "ocean"], ["us_northeast"],
                        "NODD", "earthmover", "iceberg"),
    "video_monitoring": t("AFSC MACE trawl camera annotations", [OVM, FSD], ["NMFS"], ["annotations", "video"],
                          ["biology", "ocean"], ["alaska"], "NODD", "earthmover", "iceberg"),
    "station_observations": t("GHCN-Daily", [NWP, INS], ["NESDIS"], ["surface_obs"], ["atmosphere"], ["global"],
                              "NODD", "earthmover", "iceberg"),
    "upper_air": t("IGRA radiosondes", [NWP, INS], ["NESDIS"], ["upper_air"], ["atmosphere"], ["global"], "NCEI",
                   "earthmover", "iceberg"),
    "severe_weather": t("Storm Events + IBTrACS", [NWP], ["NESDIS", "NWS"], ["events"], ["atmosphere"],
                        ["conus", "global"], "NCEI", "earthmover", "iceberg"),
    "isa_deepdata": t("ISA DeepData", [DSM, PCD], ["external"], ["survey"], ["seafloor", "biology"], ["north_pacific"],
                      "OBIS (ISA node)", "earthmover", "iceberg"),
}


def apply() -> None:
    c = Client()
    repos = {r.name: r for r in c.list_repos(ORG)}
    missing = sorted(set(repos) - set(REPOS))
    assert not missing, f"untagged repos: {missing}"
    for name, tags in REPOS.items():
        old = repos[name].metadata or {}
        c.modify_repo(f"{ORG}/{name}", add_metadata={k: v for k, v in tags.items() if k not in old} or None,
                      update_metadata={k: v for k, v in tags.items() if k in old} or None)
    print(f"tagged {len(REPOS)} repos")
    nss = {n.name: n for n in c.list_iceberg_namespaces(ORG)}
    assert set(nss) <= set(NAMESPACES), f"untagged namespaces: {sorted(set(nss) - set(NAMESPACES))}"
    for name, tags in NAMESPACES.items():
        old = nss[name].metadata or {}
        c.modify_iceberg_namespace(ORG, name, add_metadata={k: v for k, v in tags.items() if k not in old} or None,
                                   update_metadata={k: v for k, v in tags.items() if k in old} or None)
    print(f"tagged {len(NAMESPACES)} namespaces")


def tag_block(tags: dict) -> str:
    fmt = lambda v: ", ".join(f"`{x}`" for x in (v if isinstance(v, list) else [v]))  # noqa: E731
    rows = [f"| {k} | {fmt(tags[k])} |" for k in ("use_case", "line_office", "data_type", "domain", "region",
                                                  "program", "source", "prepared_by", "storage")]
    return ("\n\n<!-- tags -->\n### Tags\n\n| | |\n|---|---|\n" + "\n".join(rows)
            + "\n\nFilter by tag: `Client().list_repos(\"noaa-ocio-poc\", filter_metadata={\"line_office\": \"NMFS\"})` "
              "or `list_iceberg_namespaces(...)`.\n<!-- /tags -->")


async def listings() -> None:
    c = Client()
    by_repo_id = {str(r.id): REPOS[r.name] for r in c.list_repos(ORG) if r.name in REPOS}
    by_ns_id = {str(n.id): NAMESPACES[n.name] for n in c.list_iceberg_namespaces(ORG) if n.name in NAMESPACES}
    http = ArraylakeHttpClient(API)
    for l in (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json():
        tags = by_repo_id.get(str(l.get("repo_id"))) or by_ns_id.get(str(l.get("iceberg_namespace_id")))
        if not tags:
            print("no tags for listing", l["slug"])
            continue
        readme = re.sub(r"\n*<!-- tags -->.*?<!-- /tags -->", "", l.get("repo_readme") or "", flags=re.S)
        r = await http._request("PATCH", f"/orgs/{ORG}/exchange-listings/{l['id']}",
                                content=json.dumps({"repo_readme": readme + tag_block(tags)}),
                                headers={"Content-Type": "application/json"})
        if r.status_code >= 300:
            print(r.status_code, l["slug"], r.text[:200])
    print("listing readmes tagged")


def check() -> None:
    c = Client()
    for flt in [{"line_office": "NMFS"}, {"use_case": DSM}, {"prepared_by": "dynamical.org"}, {"storage": "icechunk_virtual"}]:
        rs = [r.name for r in c.list_repos(ORG, filter_metadata=flt)]
        ns = [n.name for n in c.list_iceberg_namespaces(ORG, filter_metadata=flt)]
        print(f"{flt}: {len(rs)} repos {rs[:6]}{' ...' if len(rs) > 6 else ''} | namespaces {ns}")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    {"apply": apply, "listings": lambda: asyncio.run(listings()), "check": check}[cmd]()
