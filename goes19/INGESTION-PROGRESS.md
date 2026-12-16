# GOES-19 MCMIPF Virtual Ingestion: Progress

See `INGESTION_REQUIREMENTS.md` for requirements.

## Checklist
- [x] 1. Collect requirements (virtual, ABI-L2-MCMIPF full disk, last month, `noaa-ocio-poc/goes19`, Coiled)
- [x] 2. Read access: `s3://noaa-goes19` is public and readable anonymously with `obstore.S3Store(skip_signature=True, region="us-east-1")`.
      Created Arraylake bucket config `noaa-goes19` (anonymous, us-east-1) via `Client.create_bucket_config` (the MCP can't).
- [x] 3. Scan bucket
- [x] 4. Plan ingestion (user confirmed; window starts at the 2026-11-18T20:20Z layout switch)
- [x] 5. Validate assumptions: done per file inside `preprocess` (pandera + codecs + calibration + t checks)
- [x] 6. Execute: 3-file test (branch test-3files); 1-day Coiled test on main (B7H1G27XMBF2YY79DW4G); full run on a Coiled VM
      (m7g.8xlarge, LocalCluster 32x4) committed WQ514NTN7CP21KXXE4AG, ZAT8335F31JAE97FHB80, V4FD204RXQY6CNGWNC80, plus a final Dec 9-14 commit
- [x] 7. Validate: 8 verify_timestep round-trips passed (1 local + 7 sampled during the run). main has t=3766, strictly increasing,
      2026-11-18T20:25Z to 2026-12-14T23:55Z. Listing has 3768; the 2 not ingested are aborted M4 scans (_s==_e), skipped by design.

## Discoveries
- Layout: `ABI-L2-MCMIPF/{YYYY}/{DOY}/{HH}/OR_ABI-L2-MCMIPF-{M6|M4}_G19_s{YYYYDOYHHMMSSs}_e..._c....nc`
- Nov 14 – Dec 14 2026 (DOY 318–348): 4,466 files, 1.35 TB, 144 per day, no gaps.
  4 files are Mode 4 (5-minute cadence) with the same schema.
- File list cached in scratchpad `month_files.parquet`.
- Every file: dims y=x=5424, 32 big vars (`CMI_C01..16` int16 scaled, `DQF_C01..16` int8), plus about 129 small
  scalar/coord vars (per-band stats, band_id/band_wavelength (band:1), time_bounds, projection, `t` scalar).
- **HDF5 chunk layout changes mid-month**:
  - Early (e.g. DOY 318): CMI chunks (24, 5424), shuffle+zlib(5); DQF (48, 5424)
  - Later (DOY 327 and on): CMI and DQF chunks (226, 226), shuffle+zlib(1)
  - **Switch found by bisection**: last old-layout file 2026-11-18 20:10:21Z (index 697); first new-layout file
    2026-11-18 20:20:21Z, `ABI-L2-MCMIPF/2026/322/20/OR_ABI-L2-MCMIPF-M6_G19_s20263222020212_...nc`.
    The bisection assumes a single switch; uniformity after it still needs checking for every file (step 5).
  - Zarr needs uniform chunks/codecs per array, so the virtual cube can only cover one layout.
- Virtualizing one file from a laptop takes tens of seconds (many small metadata GETs), so run in us-east-1 (Coiled).

## Approach (2026-12-14)
- Code adapted from the user's GOES-16 notebook (blog https://www.earthmover.io/blog/virtual-zarr/). See `mcmipf.py`
  (notebook cells concatenated, GOES-19 changes marked `# G19:`), `repo_setup.py`, `ingest.py` (Coiled driver), `smoke_test.py`, `test_write.py`.
- GOES-19 operational calibration and post-switch codecs are identical to the notebook's GOES-16 "operational"/"post" tables.
- Only rename needed: `algorithm_dynamic_input_data_container` (G19) vs `dynamic_algorithm_input_data_container` (G16).
- Repo `noaa-ocio-poc/goes19`: virtual chunk container `s3://noaa-goes19/` -> bucket config `noaa-goes19`; org access policy public=True;
  manifest splitting CMI/DQF y:12, x:12, t:2160 saved in the repo config.
- Notebook bug: ingest CachingConfig `num_snapshot_nodes=2` counts nodes, not snapshots. Icechunk warns, because the snapshot has 196 nodes.
  Raised to 1000.
- 1-day test timings: virtual dataset 48.6s (22 files, 100 workers), write 1.2s, commit 88.9s (from a laptop driver).
- Resume: `uv run python ingest.py --branch main` continues after the last committed day.

## Full run (2026-12-14)
- Launched from the laptop with `coiled run ... -- python ingest.py --branch main` (the `--` is needed). The VM streams no output until it exits.
- `ingest.py` needs an `if __name__ == "__main__"` guard (LocalCluster spawns processes).
- Arraylake auth on the VM: API key in ~/.arraylake/noaa-ocio-poc-ingest.key, passed via `--env ARRAYLAKE_TOKEN=...` (login tokens last only 1h).
- Per 7-day batch (1008 files): virtual dataset ~407s, write ~16s, commit 94-159s, 2 verifies ~40s. Total ~45 min, including VM start.
- Opening main takes ~3s; one full-disk CMI_C13 scan reads in ~9s from a laptop.
- To extend: re-run with a later `--end-doy` (auto-resumes). Watch the 2026-12-31 to 2027 year boundary (END bound is hard-coded to 2026).
