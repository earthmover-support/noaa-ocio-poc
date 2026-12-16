# NOAA OCIO prototype use cases: Arraylake demo

This repo holds the code behind the Arraylake org [`noaa-ocio-poc`](https://app.earthmover.io/noaa-ocio-poc) and its
private exchange, [noaa-ocio-poc](https://app.earthmover.io/noaa-ocio-poc/exchange/noaa-ocio-poc). The org was built
for NOAA OCIO's "Prototype Use Cases" deck. It covers all six cards with about 50 Icechunk repos and 9 Iceberg
namespaces. Each one has a listing with a cover and discovery tags.

- Gridded data goes to **Icechunk** repos. They are virtual (pointing at NOAA's buckets) wherever the format allows.
- Tabular observations go to **Iceberg** tables in the Arraylake catalog.
- **Marketplace first.** If a dataset is already published somewhere, we import or subscribe to it rather than
  ingesting it again.

[`PLAN.md`](PLAN.md) is the working plan and status log. It records what was done, when, and why, including
dead ends. [`NODD_DATASETS.md`](NODD_DATASETS.md) surveys the NOAA Open Data Dissemination buckets.

## Layout by use case

| Card | Dataset(s) | Arraylake | Code |
|---|---|---|---|
| **NWP R&T** | GOES-19 ABI full disk (1 month, virtual + schema-validated) | `goes19` | [`goes19/`](goes19) |
| | HRRR, GFS, GEFS, RTMA, URMA, RRFS, REFS (23 dynamical.org stores) | read-only imports | [`dynamical_imports.py`](dynamical_imports.py) |
| | HRRR 48 h, MRMS, NEXRAD KLOT (publisher stores) | read-only imports | [`exchange_subscription_listings.py`](exchange_subscription_listings.py) |
| | AORC 1 km, NWM retrospective 3.0 | virtual over NOAA Zarr | [`zarr-virtual/ingest.py`](zarr-virtual/ingest.py) |
| | GHCN-Daily, storm events, IBTrACS, IGRA radiosondes | Iceberg `station_observations`, `severe_weather`, `upper_air` | [`observations/`](observations) |
| **Deep Sea Mining** | NOAA survey east of American Samoa (CathX/SAS imagery, multibeam COGs; 973 groups) | `deep-sea-minerals` (virtual TIFF) | [`deep-sea-mining/ingest.py`](deep-sea-mining/ingest.py) |
| | ISA DeepData (via OBIS) | Iceberg `isa_deepdata` | [`deep-sea-mining/deepdata.py`](deep-sea-mining/deepdata.py) |
| **Instrument onboarding** | Saildrone hurricane drones: stage → validate → publish | Iceberg | [`instrument/saildrone.py`](instrument/saildrone.py) |
| | Global Drifter Program, WCSD EK60 echograms | virtual over NOAA Zarr | [`zarr-virtual/ingest.py`](zarr-virtual/ingest.py) |
| **Partner / commercial** | GK-2A AMI full disk (KMA, 1 month, 4 TB) | `gk2a-ami-full-disk` (virtual + native) | [`gk2a/`](gk2a) |
| | GFDL SPEAR large ensembles | copied store | [`sanctsound/copy_store.py`](sanctsound/copy_store.py) |
| **Ocean video** | AFSC trawl-camera video (virtual H.264) | `trawl-camera-video` | [`trawl-camera/build_repo.py`](trawl-camera/build_repo.py), codec: [earth-mover/h264-zarr](https://github.com/earth-mover/h264-zarr) |
| | Manual annotations + AI detections | Iceberg `video_monitoring` | [`trawl-camera/annotations.py`](trawl-camera/annotations.py) |
| **Fisheries** | AFSC, NWFSC, NEFSC bottom-trawl surveys; NEFSC dredge surveys | Iceberg `trawl_surveys`, `dredge_surveys` | [`fisheries/`](fisheries) |
| | Sanctsound passive acoustics | copied store | [`sanctsound/copy_store.py`](sanctsound/copy_store.py) |
| | CEFI regional MOM6-COBALT (9 stores) | read-only imports | [`cefi/import_cefi.py`](cefi/import_cefi.py) |

Folders with a larger ingest have `INGESTION_REQUIREMENTS.md` (what was asked for) and `INGESTION-PROGRESS.md`
(what was found, decided and verified). Read those before re-running anything.

## Running things

Each ingest folder is its own [uv](https://docs.astral.sh/uv/) project. Its `pyproject.toml` and `uv.lock` pin the
versions that were used (VirtualiZarr, Icechunk, virtual-tiff, PyIceberg and so on). The top-level scripts run with
any of those environments.

```sh
cd gk2a && uv run python ingest.py --help
```

Most scripts are subcommand-style (`plan`, `setup`, `ingest`, `check`, `list`, ...). Look at the bottom of each file.

**Credentials.** Arraylake access uses your logged-in client or `ARRAYLAKE_TOKEN`. Uploading covers needs the AWS
profile named in `PLAN.md`.

**Heavy jobs run on Coiled, not a laptop.** Use this pattern:

```sh
uv run --project <env> coiled run --name <job> --region us-east-1 --vm-type m7g.4xlarge \
  --env ARRAYLAKE_TOKEN="$(cat ~/.arraylake/noaa-ocio-poc-ingest.key)" \
  --file ingest.py -- python ingest.py ...
```

- Launch from a directory that has no `pyproject.toml` of its own. Coiled's package sync inspects the current
  directory.
- The env needs `coiled` and `dask[distributed]`.
- The ingest API key can't change org settings (bucket configs, virtual chunk access policies, repos, namespaces).
  Run the `setup` step locally first.
- Vended Iceberg credentials expire after about an hour. Long table loads refresh the catalog per append.

## Listings, covers and tags

- **Listings.** These scripts create or update listings through the Arraylake REST API:
  [`exchange_listings.py`](exchange_listings.py), [`breadth_listings.py`](breadth_listings.py),
  [`exchange_subscription_listings.py`](exchange_subscription_listings.py) and the per-dataset scripts.
- **Covers.** Covers are drawn from the data by `breadth_listings.py`, `fisheries/cover_maps.py`, `cefi/import_cefi.py`
  and `trawl-camera/make_cover.py`. They are 4:3, full-frame and contain **no text**. They are uploaded to the static
  bucket under `marketplace-listings/noaa-ocio-poc/`.
  - The CDN caches for a day, so a replacement gets a new filename (`-v2`, ...) and the listing's `thumbnail_url` is
    PATCHed.
  - Rendered images are not committed.
- **Tags.** [`tags.py`](tags.py) is the single source of discovery metadata for every repo and namespace. The keys are
  `use_case`, `line_office`, `data_type`, `domain`, `region`, `program`, `source`, `prepared_by` and `storage`.
  - To add a dataset: add an entry, then run `python tags.py apply` and `python tags.py listings`. The second command
    writes a Tags block into each listing readme.
  - `apply` refuses to run while any repo in the org is untagged.
  - To filter by tag: `client.list_repos("noaa-ocio-poc", filter_metadata={"line_office": "NMFS"})`.

## Not in this repo

These are ignored on purpose:

- Cover images and videos
- Logs
- `.parquet` inventories (`gk2a/inventory.parquet`, `goes19/month_files.parquet`), which come from bucket listings
- Raw Saildrone downloads
- The `h264-zarr` codec, which lives in its own repo
