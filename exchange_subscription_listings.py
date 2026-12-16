"""List publishers' public Icechunk stores, imported as our own repos, on the private `noaa-ocio-poc` exchange.

Arraylake refuses listings backed by subscription repos ("a subscriber repo ... cannot back a marketplace
listing"). Where the publisher's store is in an anonymously readable bucket, we import it read-only as our own
repo (`Client.import_repo` over an anonymous bucket config) and list that. Each listing reuses the source
marketplace listing's name, readme, license and cover (copied to our static bucket), with a credit header.

Imported so far (2026-12-15): HRRR 48h (dynamical.org), MRMS hourly (dynamical.org), NEXRAD KLOT (AtmoScale).
Sanctsound's and GFDL SPEAR's stores are in Earthmover-managed buckets (no anonymous access), so they were copied into
our bucket (`sanctsound/copy_store.py`) and imported as `noaa-ocio-poc/sanctsound` and `noaa-ocio-poc/gfdl-spear-large-ensembles`. GOES-16 (also Earthmover-managed) is too
big to copy; it needs read access to the managed bucket.

Usage:  uv run --project deep-sea-mining python exchange_subscription_listings.py
Cover upload needs AWS SSO: aws sso login --profile AdministratorAccess-842143331303
"""

from __future__ import annotations

import asyncio
import json
import re
import subprocess
import tempfile
import urllib.request
from pathlib import Path

from arraylake import Client
from arraylake.api_utils import ArraylakeHttpClient
from arraylake.config import config

ORG = "noaa-ocio-poc"
EXCHANGE_ID = "478b4f01-d0c3-47e8-96f2-c0ad7d4914a5"
API = config.get("service.uri")
STATIC_BUCKET = "s3://arraylake-static-production/marketplace-listings/noaa-ocio-poc"
STATIC_URL = "https://static.earthmover.io/marketplace-listings/noaa-ocio-poc"
AWS_PROFILE = "AdministratorAccess-842143331303"

# our imported repo -> (subscription repo holding the source listing, public store URL, categories)
IMPORTS = {
    "noaa-hrrr-forecast-48-hour-virtual": (
        "noaa-hrrr-forecast-48-hour-virtual-subscription",
        "s3://dynamical-noaa-hrrr/noaa-hrrr-forecast-48-hour-virtual/v0.5.0.icechunk", ["weather"]),
    "noaa-mrms-conus-analysis-hourly": (
        "noaa-mrms-conus-analysis-hourly-subscription",
        "s3://dynamical-noaa-mrms/noaa-mrms-conus-analysis-hourly/v0.3.0.icechunk", ["weather", "hydrology"]),
    "nexrad-klot": ("nexrad-klot-subscription", "s3://nexrad-arco/KLOT", ["weather"]),
    # Earthmover-managed source bucket has no anonymous access: copied object-for-object instead (sanctsound/copy_store.py)
    "sanctsound": ("sanctsound-subscription", None, ["oceanography", "ecology"]),
    # also Earthmover-managed (R2 ems-gfdl): 1.27 GB of manifests, copied the same way (sanctsound/copy_store.py)
    "gfdl-spear-large-ensembles": ("gfdl-spear-large-ensembles-subscription", None, ["climate"]),
}


def slugify(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def copy_cover(src_url: str, slug: str) -> str:
    """Copy the publisher's cover into our static bucket; return its public URL."""
    ext = Path(src_url.split("?")[0]).suffix or ".jpg"
    ctype = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png", ".gif": "image/gif",
             ".mp4": "video/mp4"}.get(ext.lower(), "application/octet-stream")
    with tempfile.TemporaryDirectory() as d:
        local = Path(d) / f"{slug}{ext}"
        req = urllib.request.Request(src_url, headers={"User-Agent": "Mozilla/5.0"})
        local.write_bytes(urllib.request.urlopen(req, timeout=120).read())
        subprocess.run(["aws", "s3", "cp", str(local), f"{STATIC_BUCKET}/{slug}{ext}", "--profile", AWS_PROFILE,
                        "--content-type", ctype, "--cache-control", "public, max-age=86400", "--only-show-errors"],
                       check=True)
    return f"{STATIC_URL}/{slug}{ext}"


async def main() -> None:
    client = Client()
    http = ArraylakeHttpClient(API)
    have = {l["slug"] for l in (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json()}
    repos = {r.name: r for r in client.list_repos(ORG)}
    for name, (sub_name, store, categories) in IMPORTS.items():
        sub = client.get_repo_object(f"{ORG}/{sub_name}").subscription
        src = sub.exchange_listing
        title = src.listing_name.strip()
        slug = slugify(title)
        if slug in have:
            print(f"exists: {slug}")
            continue
        where = (
            f"This listing points at the publisher's public Icechunk store `{store}`, imported read-only as "
            f"`{ORG}/{name}`, so it updates whenever the publisher updates it."
            if store else
            f"This listing is a byte-for-byte copy of the publisher's Icechunk store, made 2026-12-15, held as "
            f"`{ORG}/{name}`. It does not follow later updates by the publisher."
        )
        credit = (
            f"> **Published by {src.org_display_name or src.org}** as "
            f"[{title}](https://app.earthmover.io/marketplace/{src.id}) on the Earthmover marketplace. "
            f"{where} The description below is the publisher's.\n\n"
        )
        thumb = copy_cover(src.thumbnail_url, slug) if src.thumbnail_url else None
        body = {
            "status": "published",
            "listing_name": title,
            "slug": slug,
            "description": src.description,
            "repo_readme": credit + (src.repo_readme or ""),
            "license_text": src.license_text,
            "thumbnail_url": thumb,
            "repo_id": str(repos[name].id),
            "dataset_kind": "icechunk",
            "exchange_id": EXCHANGE_ID,
            "pricing_model": "free",
            "categories": categories,
            "subscriber_can_list_objects": True,
        }
        resp = await http._request("POST", f"/orgs/{ORG}/exchange-listings", content=json.dumps(body),
                                   headers={"Content-Type": "application/json"})
        print(resp.status_code, slug, resp.text[:400] if resp.status_code >= 300 else resp.json().get("id"), thumb)


if __name__ == "__main__":
    asyncio.run(main())
