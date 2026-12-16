"""Create listings on the private `noaa-ocio-poc` exchange for the org's own Icechunk repos and Iceberg namespaces.

Uses the Arraylake REST API with the existing login (the Python client has no listing API yet).
Matches the hand-made "Trawl Surveys" example: published, free, CC0 (license text copied from that listing).
Skips any listing whose slug already exists.

Usage:  uv run --project fisheries python exchange_listings.py [slug ...]
"""

from __future__ import annotations

import asyncio
import json
import sys

from arraylake.api_utils import ArraylakeHttpClient
from arraylake.config import config

ORG = "noaa-ocio-poc"
EXCHANGE_ID = "478b4f01-d0c3-47e8-96f2-c0ad7d4914a5"
API = config.get("service.uri")

LISTINGS = [
    {
        "slug": "goes-19-abi-full-disk-cloud-moisture-imagery",
        "listing_name": "GOES-19 ABI Full Disk Cloud & Moisture Imagery",
        "description": "All 16 ABI bands, full disk, every 10 min, 2026-11-18 to 2026-12-14 (virtual references to NOAA NODD)",
        "repo_id": "6b20919d6765576861f2d609",
        "dataset_kind": "icechunk",
        "categories": ["weather", "earth_observation"],
        "repo_readme": """NOAA GOES-19 (GOES-East) Advanced Baseline Imager **Level-2 Multiband Cloud and Moisture Imagery, Full Disk** (`ABI-L2-MCMIPF`), as a single analysis-ready datacube.

| | |
|---|---|
| Source | NOAA Open Data Dissemination, `s3://noaa-goes19` (NESDIS) |
| Ingestion | Virtual references (VirtualiZarr): no data copied, chunks read in place from the NOAA bucket |
| Spatial | Full disk, 2 km fixed grid, 5424 x 5424 (`y`, `x` in the GOES fixed-grid projection) |
| Temporal | 3,766 scans every 10 min, 2026-11-18T20:25Z to 2026-12-14T23:55Z (`t`) |
| Variables | `CMI_C01`..`CMI_C16` (reflectance / brightness temperature) and `DQF_C01`..`DQF_C16` (data quality flags), plus band metadata and per-band statistics |

**Notes**
- The window starts at the 2026-11-18 20:20Z change in NOAA's HDF5 chunk layout; Zarr needs one layout per array, so earlier files are not included.
- Two aborted Mode-4 scans are skipped by design.
- Validated by round-tripping sampled timesteps against the source netCDF files.

Use case: NOAA OCIO prototype *Numerical Weather Prediction Research and Testing* (satellite input).""",
    },
    {
        "slug": "saildrone-hurricane-monitoring-2026",
        "listing_name": "Saildrone Hurricane Monitoring 2026",
        "description": "1-minute observations from 10 Saildrone USVs, NOAA AOML/PMEL 2026 hurricane mission, plus a sensor inventory",
        "iceberg_namespace_id": "e0afd1c3-ed2d-4670-9476-5d95ccc5660f",
        "dataset_kind": "iceberg",
        "categories": ["oceanography", "weather"],
        "repo_readme": """Observations from the **NOAA AOML / PMEL 2026 Hurricane Monitoring** mission: 10 Saildrone uncrewed surface vehicles in the tropical Atlantic, July–November 2026.

| Table | Rows | Contents |
|---|---|---|
| `saildrone_hurricane_2026` | 1,092,656 | 1-minute data per drone: position, air temperature, humidity, pressure, winds and gusts, SST, salinity, dissolved oxygen, chlorophyll, PAR, waves, currents (52 columns). Partitioned by `drone_id` and day. |
| `saildrone_sensors` | 450 | One row per drone and variable: sensor device, vendor, model, serial number, firmware, calibration date, mounting height. |

**Source**: NOAA PMEL ERDDAP (`data.pmel.noaa.gov/pmel/erddap`), datasets `sd<id>_hurricane_2026`.

**Onboarding and validation**: each drone was loaded as a separate delivery on a staging branch, validated, then published to `main` and tagged `sd<id>-validated`. Blocking checks: schema, drone ID, time order and duplicates, mission window, coordinate bounds. Reported warnings (in each snapshot's summary) include missing positions, empty columns and anemometers last calibrated in 2018–2019. The source URL and checksum of each delivery are stored with its snapshot.

Use case: NOAA OCIO prototype *Instrument Sensor Onboarding and Validation*.""",
    },
    {
        "slug": "dredge-surveys",
        "listing_name": "Dredge Surveys",
        "description": "NOAA NEFSC sea scallop (1977–2026) and surf clam / ocean quahog (1982–2024) dredge surveys",
        "iceberg_namespace_id": "2500d8da-232f-45b1-a158-c6ba0a417544",
        "dataset_kind": "iceberg",
        "categories": ["oceanography", "ecology"],
        "repo_readme": """NOAA Fisheries **Northeast Fisheries Science Center (NEFSC)** fisheries-independent dredge surveys, from the NEFSC survey database (SVDBS) extracts on NOAA Open Data Dissemination (`gs://nmfs_odp_nefsc/PARR/PEMAD/ESB/`).

| Survey | Years | Tables | Rows |
|---|---|---|---|
| Sea scallop (InPort 22564) | 1977–2026 | `nefsc_sea_scallop_{cruise,station,catch,length,biology}` | 51 cruises, 19,173 tows, 99,670 catch, 597,445 length, 28,316 biology |
| Atlantic surf clam / ocean quahog (InPort 22565) | 1982–2024 | `nefsc_surfclam_quahog_{cruise,station,catch,length,biology}` | 24 cruises, 7,646 tows, 26,514 catch, 282,820 length, 14,165 biology |

Lookups: `nefsc_species` (866 SVDBS species codes) and `nefsc_strata` (369 survey strata).

Tables join on `id` (cruise + stratum + tow + station); species on `svspp`. Codes keep their leading zeros as strings.

**QC** (report stored in each snapshot summary): unique station IDs, every catch row linked to a station. 64 scallop biology rows from one 1979 cruise have no station record in the source and are kept.

Use case: NOAA OCIO prototype *Fisheries Survey Data*.""",
    },
    {
        "slug": "trawl-camera-video",
        "listing_name": "Alaska Pollock Trawl Camera Video",
        "description": "8.5 hours of in-trawl camera video from the Alaska pollock fishery, 914k frames as a Zarr datacube (virtual references to NOAA NODD, nothing copied)",
        "repo_id": "6b21d6dc5b351d224571768b",
        "dataset_kind": "icechunk",
        "categories": ["oceanography", "ecology"],
        "repo_readme": """Camera video recorded **inside trawl nets** in the Alaska commercial pollock fishery (June 2019). NOAA Fisheries' Alaska Fisheries Science Center (AFSC), Midwater Assessment and Conservation Engineering (MACE) program, used it to train and evaluate salmon-bycatch and pollock detectors ([Wilson et al. 2025, ICES JMS](https://doi.org/10.1093/icesjms/fsaf168)).

| | |
|---|---|
| Source | NOAA Open Data Dissemination, `gs://nmfs_odp_afsc/RACE/MACE/salmon_pollock_object_detection/tow_data/videos/` (52 MOV files, 36 GB) |
| Ingestion | Virtual references: every chunk is a byte range in the original H.264 video files. Nothing is copied, and 36 GB of video reads as 2.5 TB of RGB frames |
| Groups | `tow16`, `tow18`, `tow20`: 301,901 + 266,413 + 345,948 frames (about 8.5 h at 30 fps) |
| Arrays | `video (time, y, x, rgb)` uint8, 1280 x 720, one chunk per second of video; `time`, `source_file`, `frame_in_file` coordinates |

## Reading it

The frames are H.264 video inside Zarr, so they need our open-source codec, [earth-mover/h264-zarr](https://github.com/earth-mover/h264-zarr): `pip install "h264-zarr @ git+https://github.com/earth-mover/h264-zarr@v0.1.0"`. It decodes each 1-second chunk with libavcodec and converts it to RGB with a fixed BT.601 limited-range conversion, so every reader gets identical pixels. Once you subscribe, this page gives you a snippet that opens the repo as `root`. To read a frame and a second of video:

```python
import zarr

zarr.config.set({"array.rectilinear_chunks": True})   # chunks follow the video's own 1 s runs

tow = root["tow16"]
video = tow["video"]                  # (301901, 720, 1280, 3) uint8 RGB
frame = video[150_000]                # one frame
second = video[150_000:150_030]       # one second, 30 frames

# which NOAA file and frame this is, to join with the YOLO detection CSVs
print(tow["source_file"][150_000], tow["frame_in_file"][150_000])
```

Reading one frame or one second of video takes about 1 s.

**Joining to the AI detections.** `source_file` and `frame_in_file` match the per-frame YOLO11n detection CSVs that NOAA publishes alongside the videos (`tow_data/1_best_detections/`).

**Checks.** Every frame of two complete files decoded through the repo matches a direct decode of the MOV exactly. The recorder repeats the last second of each file at the start of the next one, byte for byte, so that repeat is skipped and `time` increases strictly. It also indexes 2–3 trailing frames per file whose bytes were never written, and those frames are left out. Times come from the recorder's clock and match the timestamp burned into the video to within about 1 s. Whether that clock is UTC or ship-local time is not confirmed.

**Icechunk 3 data collections.** This dataset is a use case for Icechunk 3 data collections. The video, the AI detections for every frame and the human-annotated training frames are separate products describing the same tows. They belong together, published and versioned as one collection.

Use case: NOAA OCIO prototype *Ocean Video Monitoring* (ship video, AI and manual analysis, archive of data and products).""",
        "thumbnail_url": "https://static.earthmover.io/marketplace-listings/noaa-ocio-poc/trawl-camera-video.mp4",
    },
]


async def main(only: set[str]) -> None:
    http = ArraylakeHttpClient(API)
    existing = (await http._request("GET", f"/orgs/{ORG}/exchange-listings")).json()
    template = next(l for l in existing if l["slug"] == "trawl-surveys")
    have = {l["slug"] for l in existing}
    for spec in LISTINGS:
        if only and spec["slug"] not in only:
            continue
        if spec["slug"] in have:
            print(f"exists: {spec['slug']}")
            continue
        body = {
            **spec,
            "status": "published",
            "exchange_id": EXCHANGE_ID,
            "pricing_model": "free",
            "license_text": template["license_text"],
            "subscriber_can_list_objects": True,
        }
        r = await http._request("POST", f"/orgs/{ORG}/exchange-listings", content=json.dumps(body),
                                headers={"Content-Type": "application/json"})
        print(r.status_code, spec["slug"], r.text[:300] if r.status_code >= 300 else r.json().get("id"))


if __name__ == "__main__":
    asyncio.run(main(set(sys.argv[1:])))
