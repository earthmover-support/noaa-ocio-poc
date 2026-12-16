# NOAA OCIO Prototype Use Cases: Arraylake demo plan

Goal: at least one dataset ingested into Arraylake (org `noaa-ocio-poc`) for each of the six use cases.
Gridded data goes to **Zarr/Icechunk** repos; tabular observations go to **Iceberg** tables.

Status key: `[x]` done, `[~]` in progress, `[ ]` to do.

**Marketplace first:** if a relevant dataset is already on the Earthmover marketplace, subscribe to it
(`Client.subscribe_to_listing`, repo name `<source>-subscription`) instead of ingesting it ourselves.

**Breadth (guidance 2026-12-15):** ingest as much NOAA data as we can; the aim is to impress with breadth.
The six cards are a minimum, not a cap.

**Exchange:** every repo/namespace we own gets a listing on the private `noaa-ocio-poc` exchange
(https://app.earthmover.io/noaa-ocio-poc/exchange/noaa-ocio-poc). Listings so far: Trawl Surveys (user), GOES-19,
Saildrone Hurricane Monitoring 2026, Dredge Surveys. Add new ones in `exchange_listings.py` (REST API, skips existing slugs).
Subscription repos can't back listings (server rule). Publishers' stores in anonymous public buckets are
imported read-only as our own repos instead (`exchange_subscription_listings.py`, 2026-12-15): `noaa-hrrr-forecast-48-hour-virtual`
(s3://dynamical-noaa-hrrr, + virtual access to noaa-hrrr-bdp-pds), `noaa-mrms-conus-analysis-hourly` (s3://dynamical-noaa-mrms),
`nexrad-klot` (s3://nexrad-arco/KLOT); listings credit the publisher. Sanctsound (Earthmover-managed R2 bucket, no anonymous
access, 1.77 GB): copied object-for-object with obstore using Arraylake-vended credentials into our `earthmover-managed`
bucket (`sanctsound/copy_store.py`), imported as `noaa-ocio-poc/sanctsound` (+ anonymous `noaa-passive-bioacoustic` config
for the virtual audio), listed. Audio needs the unreleased `flac-numcodecs` codec to read. GOES-16: too big to copy,
needs read access to the Earthmover-managed bucket `ems-earthmover-public-0f0978f1` (managed-storage account).
**Tier 1 breadth imports (2026-12-15)**, 33 repos + listings, all read-checked through Arraylake:
- `dynamical_imports.py`: all 23 dynamical.org NOAA stores (GFS, GEFS, HRRR analysis/18h/48h, RTMA, RTMA-RU, URMA,
  RRFS 18h/84h/sub-hourly/ens, REFS) imported read-only from public `s3://dynamical-noaa-*` (us-west-2). Virtual ones
  read NOAA's `noaa-{gfs-bdp,gefs,hrrr-bdp,rtma,urma,rrfs-ops}-pds` (anonymous configs, public VCA policy). Listings
  reuse dynamical's readme/license/cover with a credit header. Repo name = dynamical dataset id.
- `cefi/import_cefi.py`: NOAA CEFI regional MOM6-COBALT, 9 Icechunk repos that NOAA already publishes under
  `s3://noaa-oar-cefi-regional-mom6-pds/arraylake/` (NWA12 hindcast/seasonal/reforecast/decadal/multi-decadal,
  NEP10k hindcast/seasonal/reforecast, HIC6k hindcast) → `cefi-*` repos. Readmes generated from store metadata,
  SST cover maps (`cefi/covers/`).
- GFDL SPEAR large ensembles: store in Earthmover-managed R2 (`ems-gfdl`) but only 1.27 GB (manifests into
  `s3://noaa-gfdl-spear-large-ensembles-pds`), so copied like Sanctsound (`sanctsound/copy_store.py gfdl-spear-large-ensembles`)
  → `gfdl-spear-large-ensembles`, listed. Same snapshot ID and node tree as the subscription; sampled chunk identical.
- GOES-16 measured with vended creds: 383 GB (131k manifests 310 GB, transactions 72 GB). Copyable but slow and
  costs S3 egress; **user decision** (or a read grant on `ems-earthmover-public-0f0978f1`).
- Exchange: 41 listings, every cover returns 200.

**Tier 2: virtual Icechunk over NOAA's own Zarr on NODD (2026-12-15)**, `zarr-virtual/ingest.py` (VirtualiZarr
`ZarrParser`, one group per source store, one commit per group, resumable). All groups chunk-checked against source:
- `noaa-wcsd-echograms`: 68 EK60 Level-2 cruise stores, 7 ships (groups `<ship>/<store>`; HB1906 has HB1906 + HB1906B)
- `noaa-nwm-retrospective-3-0`: 31 stores (CONUS, Alaska, Hawaii, PR × chrtout/gwout/lakeout/ldasout/rtout/forcing)
- `noaa-aorc-1km`: 47 yearly stores 1979–2025 (per-year groups: 144-h time chunks don't align across years)
- `noaa-gdp-drifters`: Global Drifter Program hourly v2.01.1 (197M obs) + 6-hourly (49M obs) ragged arrays
- GEFSv13 replay is GRIB/native, not Zarr: not done (would need virtual GRIB).
**Tier 3: Iceberg tables** (`observations/`):
- `station_observations`: `ghcn_daily` (~3B rows, 1750–present, partitioned year(date)+element), `ghcn_daily_stations`
  (133k), `ghcn_daily_inventory` (792k). `ghcn_daily.py`, resumable by year (snapshot property `ghcn.year`).
- `severe_weather`: `storm_events_{details (2.08M), fatalities, locations}` 1950–present, `ibtracs` (731k track points).
- `upper_air`: IGRA v2.2 2026 year-to-date `igra_{stations,soundings,levels}` (`igra.py`).
- Not done: GHCN-Hourly (~9 GB/year, by-station Parquet), IGRA full period of record (28 GB zipped).
Heavy loads run on Coiled (`coiled run`, us-east-1, `ARRAYLAKE_TOKEN` from the ingest API key). That key can't change
org settings (bucket configs, access policies, namespaces): do those locally first (`ingest.py <repo> setup`).
Covers and listings: `breadth_listings.py` (covers drawn from the data, in `covers/`).

Cover images: `s3://arraylake-static-production/marketplace-listings/noaa-ocio-poc/<slug>.<ext>` (AWS profile
`AdministratorAccess-842143331303`, `Cache-Control: public, max-age=86400`), served at
`https://static.earthmover.io/marketplace-listings/noaa-ocio-poc/...`, set via `PATCH /orgs/noaa-ocio-poc/exchange-listings/<id>`
`{"thumbnail_url": ...}`. Survey maps: `fisheries/cover_maps.py`. Saildrone photo: WHOI Sea Grant (Heather Tabisola).

**Tags (2026-12-16):** every repo and Iceberg namespace carries discovery metadata from `tags.py` (use_case = deck card,
line_office, data_type, domain, region, program, source, prepared_by, storage), filterable with
`list_repos(..., filter_metadata={"line_office": "NMFS"})` / `list_iceberg_namespaces(...)`. Listing categories are a
fixed domain enum, so each listing readme ends with a generated Tags block. **New datasets: add an entry to `tags.py`, then
`tags.py apply` and `tags.py listings`** (`apply` refuses to run while any repo is untagged).

**Priority:** the top row of the deck (sections 1–3) is non-negotiable. Finish those before touching the
optional row (sections 4–6). Within section 3, start with the easiest source (Saildrone/Oshen via ERDDAP).

---

## 1. Numerical Weather Prediction Research and Testing (NWS | OAR | NOS)
*Data: NWP model output (gridded), satellite, balloon, radar*

- [x] **HRRR**: marketplace subscription `noaa-ocio-poc/noaa-hrrr-forecast-48-hour-virtual-subscription` (dynamical.org)
- [x] **GOES-19 ABI-L2-MCMIPF** (satellite input) → Zarr, virtual. Repo `noaa-ocio-poc/goes19`,
      2026-11-18T20:25Z → 2026-12-14T23:55Z (see `goes19/INGESTION-PROGRESS.md`)
  - [ ] Extend past 2026-12-14 (watch the year-boundary hard-code in `goes19/ingest.py`)
- [x] **Radar** (marketplace subscriptions, 2026-12-15):
  - `noaa-ocio-poc/noaa-mrms-conus-analysis-hourly-subscription`: dynamical.org MRMS, CONUS 0.01°, hourly,
    2014-11-01 → present, 6 precip vars (MultiSensor pass 1/2, radar-only, precip type, FLASH)
  - `noaa-ocio-poc/nexrad-klot-subscription`: AtmoScale NEXRAD Level II KLOT (Chicago), full polarimetric
    volumes 2015 → present, groups `VCP-*/sweep_*`
- [ ] Optional: radiosondes (IGRA or high-res BUFR) → Iceberg, to complete the card's "balloon" item

## 2. Deep Sea Mining (NOS | OAR | NMFS | NESDIS)
*Data: NOAA observing, industry, interagency and international partner data*

- [~] **NOAA NODD deep-sea minerals** (`gs://noaa-deep-sea-minerals`): feasibility done (see
      `deep-sea-mining/INGESTION-PROGRESS.md`)
  - **⏸ ON HOLD (2026-12-15)**: blocked on virtual-tiff [#105](https://github.com/virtual-zarr/virtual-tiff/issues/105)
    (fix PR [#106](https://github.com/virtual-zarr/virtual-tiff/pull/106), unmerged). The CathX camera strips can't be
    virtualized or read with zarr ≥ 3.3. **Come back once #106 is merged and released**, then ingest all three products
    (layout A, repo `noaa-ocio-poc/deep-sea-minerals`, Coiled). Requirements: `deep-sea-mining/INGESTION_REQUIREMENTS.md`
  - [x] Layout decided (2026-12-15): **A, virtual per-file arrays** (~9,300 arrays)
  - Note: Icechunk 3 **data collections** would suit this dataset (a large collection of arrays, with the repo as
    its own searchable catalog): https://www.earthmover.io/blog/icechunk-data-collections-preview. Preview only;
    use Icechunk 2 for now.
  - [ ] Ingest `mb_cog` bathymetry (6 GB) as the first, easy win
  - [ ] Raise an upstream issue for the virtual-tiff `ChunkyCodec` crash on zarr 3.4.2
  - [ ] Check whether Arraylake Flux, tiles and JS readers support virtual-tiff codecs
- [x] **ISA DeepData** → Iceberg namespace `isa_deepdata`, 2026-12-16 (`deep-sea-mining/deepdata.py`): via the OBIS ISA node API
      (public environmental/biological records; geological data is confidential). `datasets` (153, 15 contractors incl. NORI/TMC,
      UKSR, TOML, BGR, IFREMER, COMRA, KIOST, JOGMEC), `occurrences` (201,323, = OBIS total, partitioned by contractor),
      `measurements` (16,831 eMoF). Licence CC BY 4.0 (records: CC BY 3.0 IGO) + ISA website terms: attribution via
      per-dataset `citation`; listing carries that licence text, not CC0. 52 datasets cite "NA": contractor taken from records' rightsHolder.
- [ ] Regional context: **GEBCO** bathymetry grid and/or **World Ocean Atlas / Argo** over the survey area (east of American Samoa, ~12–17°S 165–169°W) → Zarr
- [ ] Optional: **OBIS** species occurrences around the survey area (NMFS/permitting angle) → Iceberg

## 3. Instrument Sensor Onboarding and Validation (NESDIS | NWS | OMAO)
*Data: commercial, partner and NOAA observing-system instrument data*

Storyline: land on staging branch → validate (schema, ranges, time/position sanity, checksums) → publish
to `main` → QC flags improve as a later snapshot. Use Iceberg **schema evolution** when a new
platform brings new sensor columns.

- [x] **Saildrone, 2026 NOAA AOML/PMEL Hurricane Monitoring mission** on PMEL ERDDAP
      (`data.pmel.noaa.gov/pmel/erddap`, tabledap) → one Iceberg table `saildrone_hurricane_2026`
  - 10 drones, one ERDDAP dataset each (`sd{1030,1040,1045,1057,1068,1069,1074,1083,1084,1091}_hurricane_2026`),
    **identical 52-variable schema** (checked 2026-12-15), 1-min data, 2026-07-21 → 2026-11-04
  - Rows carry `drone_id`; partition by `drone_id`, `day(time)`
  - Onboarding story: each drone is a new delivery → staging branch → validate → publish to `main`
  - [x] Pull one drone via tabledap, write to Iceberg on a staging branch: sd1040 staged 2026-12-15 on
        `noaa-ocio-poc` → `saildrone.saildrone_hurricane_2026@staging-sd1040` (145,440 rows,
        round-trip identical), sensor inventory in `saildrone.saildrone_sensors@staging-sd1040`.
        Code: `instrument/saildrone.py` (`stage` / `publish` / `status`)
  - [x] Published sd1040 to `main` (tag `sd1040-validated`), 2026-12-15
  - [x] All 10 drones published 2026-12-15: 1,092,656 rows on `main`, 450 sensor rows, one `sd<id>-validated` tag each
  - (Oshen drones, `oshenPD11..23_hurricane_2026`, are separate ERDDAP datasets with an 11-var schema. Not combining them.)
- [ ] **SAMOS** (NOAA ship sensors, FSU): preliminary vs research-quality versions with per-variable flags → Iceberg
  - The "NOAA observing system instrument" leg of the card, and the best QA/QC-upgrade story
  - [ ] Confirm access path, file naming, ships/dates with both QC levels
- [x] Arraylake Iceberg supports branches and tags (PyIceberg `manage_snapshots`); pyiceberg needs `main` to have
      a snapshot before branching, so tables start with an empty init snapshot
- [x] Validation checks + staging → `main` publish flow (fast-forward only, tag `sd<id>-validated`)

## 4. Partner and Commercial Data Processed Externally (NESDIS | NWS | NOS), optional
*Vendor/partner processes the data; NOAA vets it and uses it*

- [ ] Marketplace candidates (processed externally by definition):
  - ECMWF IFS / AIFS forecasts processed by dynamical.org (international partner model, free)
  - Zeus AI "Atmospheric Observations HEALPix Sample" (commercial; 12 observing systems incl. satellite, aircraft,
    radiosonde, surface, radar; free) or Zeus AI Unified Microwave / GEO-IR (commercial AI-merged satellite products)
  - Brightband "WOOF-NAM 12 km Forecast (Recast)" (commercial, free)

- [ ] **Himawari-9 (JMA)** or **GK-2A (KMA)** on NODD → Zarr. Recommended: pairs with GOES-19 to show
      partner vs NOAA imagery in the same layout
- [ ] Alternatives:
  - [ ] **ECMWF Open Data (IFS/AIFS)** → Zarr (overlaps with NWP; good HRRR comparison)
  - [ ] **Sentinel-6 MF / Sentinel-3** (EUMETSAT/Copernicus) → Zarr (along-track, more work)
  - [ ] **Sofar Spotter** wave buoys (commercial) → Iceberg. Verify the API token needs and redistribution terms first

## 5. Ocean Video Monitoring (NOS | OMAO | OAR | NMFS | NESDIS), optional
*Ship video, AI + manual analysis, archive data and products*

- [ ] **AFSC MACE trawl-camera video** (`gs://nmfs_odp_afsc/RACE/MACE/salmon_pollock_object_detection/`, 74 GB):
      52 tow videos (H.264 MOV), 184 human-annotated clips, YOLO detections, trained models. Plan: virtual H.264
      Icechunk repo (custom codec; 1 s keyframe-aligned runs = chunks) + Iceberg annotations/detections.
      Hand-off doc: `trawl-camera/HANDOFF.md`
  - [x] Virtual Icechunk repo `noaa-ocio-poc/trawl-camera-video` (3 tows, 914,262 frames, custom `h264` codec), verified
  - [x] Exchange listing `trawl-camera-video` with MP4 cover
  - [ ] Annotated clips into the same repo; Iceberg detections/annotations
- [x] **Trawl-camera annotations + AI detections** → Iceberg namespace `video_monitoring`, 2026-12-16 (`trawl-camera/annotations.py`):
      `mace_annotations` (85,134 manual boxes, 184 clips, 3,322 tracked fish; ids unique per clip), `mace_frames` (16,998),
      `mace_tow_detections` (91,573,200 YOLO11n boxes = top 100 per frame on all 52 tow videos; joined to trawl-camera-video
      `video_index`/`video_time`, 99.8% of confident detections join; the rest are each file's repeated first second). Listed.
- [ ] NEFSC HabCam 2022 (`gs://nmfs_odp_nefsc/HabCam/2022/`): 563 MB per-image metadata CSV → Iceberg; ≥3.1 TB PNGs, sample only
- [ ] **NOAA Ocean Exploration ROV dive video** (Okeanos Explorer, NCEI archive)
  - [ ] Check that bulk download is feasible
  - [ ] Sampled frames → Zarr array (`time × y × x × rgb`)
  - [ ] Dive annotations → Iceberg, joined on timestamp
- [ ] **FathomNet** (MBARI) annotated imagery as the "AI analysis" layer → images in Zarr, labels in Iceberg

## 6. Fisheries Survey Data (NMFS), optional
*Ingest, QC and process fisheries survey data from multiple sources*

- [x] Subscribed 2026-12-15: `noaa-ocio-poc/sanctsound-subscription` (earthmover-biology **Sanctsound**). 8 deployments
      (CI01_01, CI01_02, CI02_01, CI04_01, CI05_01, OC01_01, OC01_03, SB01_03), each with audio, calibration, detections,
      sound_levels, temperature. SanctSound = NOAA ONMS + US Navy Sanctuary Soundscape Monitoring Project.
      Was: marketplace candidate earthmover-biology **Sanctsound** (NOAA passive bioacoustic hydrophone recordings from
      national marine sanctuaries, virtual refs to `gs://noaa-passive-bioacoustic`, with NOAA detections; free).
      Acoustic monitoring rather than trawl surveys, but NMFS/NOS data.

- [x] **AFSC groundfish bottom trawl surveys** (NOAA Fisheries FOSS API) → Iceberg namespace `trawl_surveys`, 2026-12-15:
      `afsc_groundfish_haul` (35,561 hauls, 1982–2026, partitioned by survey: AI, BSS, EBS, GOA, NBS),
      `afsc_groundfish_catch` (900,444 rows), `afsc_groundfish_species` (997). QC: keys unique, all catch rows join
      to hauls and species; 1,599 hauls lack bottom temperature. Code: `fisheries/afsc_trawl.py` (full refresh; shared helpers in `fisheries/common.py`)
- [ ] More trawl surveys from other science centers (multiple sources):
  - [x] NWFSC West Coast Groundfish Bottom Trawl Survey (FRAM Data Warehouse API, `.../trips/api/v1/source`), 2026-12-15:
        `trawl_surveys.nwfsc_groundfish_haul` (15,133 tows, 2003–2025, no 2020 survey) and
        `trawl_surveys.nwfsc_groundfish_catch` (406,978 rows, 1,118 taxa), both partitioned by year.
        QC passed; 923 unsatisfactory tows kept, 388 repeated taxon records. Code: `fisheries/nwfsc_trawl.py`
  - [x] NEFSC bottom trawl surveys (NODD `gs://nmfs_odp_nefsc/PARR/PEMAD/ESB/`, InPort 22560–22563), 2026-12-15:
        fall 1963–2025, spring 1968–2026, winter 1992–2007, summer 1991–1995, unioned with a `season` column
        (partition). `trawl_surveys.nefsc_bottom_trawl_{cruise,station,catch,length,biology}` (142 cruises, 45,861 tows,
        691,151 catch, 3,698,749 length, 1,531,966 individual fish) + `nefsc_species` (866) + `nefsc_strata` (369).
        QC passed; 45 1970s tows have length/biology records but no station record in the source (kept).
        Source quirks: summer/winter CSV headers double-quoted; species list unquoted with commas in names.
        Code: `fisheries/nefsc_surveys.py bottom_trawl`
- [x] **Dredge surveys** → separate Iceberg namespace `dredge_surveys`, 2026-12-15 (same SVDBS format, NODD bucket):
  - `nefsc_sea_scallop_{cruise,station,catch,length,biology}` (InPort 22564, 1977–2026: 51 cruises, 19,173 tows,
    99,670 catch, 597,445 length, 28,316 biology)
  - `nefsc_surfclam_quahog_{cruise,station,catch,length,biology}` (InPort 22565, 1982–2024: 24 cruises, 7,646 tows,
    26,514 catch, 282,820 length, 14,165 biology)
  - plus `nefsc_species`, `nefsc_strata` lookups. QC passed. Code: `fisheries/nefsc_surveys.py sea_scallop surfclam_quahog`
- [ ] NEFSC northern shrimp trawl survey (25087, same format) could go in `trawl_surveys`: add to `SURVEYS` in nefsc_surveys.py
  - ~~Gulf SEAMAP~~: skipped per user (download behind a form)
  - (Also: 2021 RACEBASE snapshot CSVs in `gs://nmfs_odp_afsc/RACE/GAP/`, superseded by FOSS)
- [ ] **NCEI water-column sonar** (EK60/EK80, `s3://noaa-wcsd-pds`) → echopype → Zarr

---

## Open questions / verification

- [x] ISA DeepData access and licensing (OBIS ISA node, CC BY 4.0)
- [ ] Sofar Spotter redistribution terms
- [ ] OER video bulk-access path
- [ ] Arraylake Iceberg features (branching, schema evolution, partitioning) to plan the instrument demo around
