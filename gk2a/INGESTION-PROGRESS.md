# Ingestion progress: GK-2A AMI full disk (s3://noaa-gk2a-pds)

Requirements: `INGESTION_REQUIREMENTS.md`. Code: `ami.py` (pipeline), `repo_setup.py`, `ingest.py` (driver).

## Checklist
- [x] 1. Requirements (2026-12-16): one month (2026-11-15 .. 2026-12-14), virtual, groups 2km/1km/500m, Coiled.
- [x] 2. Read access: public bucket, anonymous obstore `S3Store(..., skip_signature=True)`.
- [x] 3. Scan: `AMI/L1B/FD/YYYYMM/DD/HH/gk2a_ami_le1b_<band>_fd<res>ge_<YYYYMMDDhhmm>.nc`, 16 bands per 10-min scan.
      Archive 2023-02-16 .. present (47 months, ~185-190 TB). Nov 2026: 67,872 files, 4.04 TB, 4,242/4,320 scan times.
      Also `AMI/L1B/LA` (local area, 2-min) and a 2-day 2023 sample under `GK2A/LE1B/`.
- [x] 4. Plan: see requirements. Per scan per group: 2km 12 x 16 chunks, 1km 3 x 64, 500m 1 x 256 = 640 refs/scan,
      ~2.7M refs for the month.
- [x] 5. Assumptions: one file per resolution parsed and preprocessed; x/y scan angles match each file's
      `image_upperleft_x/y` exactly at all three resolutions. Window inventory (`inventory.parquet`): 68,080 files,
      4,255 scan times, 4.04 TB; every present scan has all 16 bands; 65 scan times absent (06:00 and 23:50 UTC most
      days: scheduled). One scan per day x 16 bands (480 files) passed raw schema + codec + attribute checks;
      DN_to_Radiance gains constant over the month.
- [x] 6a. Local test on branch `test`: 2 scans in one commit (7D7W43DG...), then a resumed append of a third
      (QD6XHC6Q...). 9 sampled windows bit-exact vs h5py, gains equal, across 2km/1km/500m.
- [~] 6b. Full month on `main`: Coiled m7g.8xlarge, us-east-1, 3-day batches (10 commits). First attempt died in
      batch 1 (nothing committed): pandera's null check on the cleaned schema materialized `isnull()` over the virtual
      500m cube (192 GiB). Fixed by `nullable=True` on the virtual DN vars (validation of a 50-scan 500m cube now adds
      no memory). Relaunched 2026-12-16: batch 1 (Nov 15-17) committed + verified; batch 2 stopped on 32 files that
      failed the codec check (see Discoveries: contiguous uncompressed scans). Handled by native writes (tested on
      branch `test` with Nov 18 02:20: all 16 band-scans written natively, sw038 window bit-exact). Resumed on `main`.
- [x] 6b done 2026-12-16: 10 commits on `main` (batches of 3 days, ~3.5 min each on m7g.8xlarge; parse ~150 s per
      6,816 files). All 6 contiguous scans written natively.
- [x] 7. Validate: 31 sampled 600x600 DN windows bit-exact vs h5py reads of the source files, gains equal, incl. 4 in
      natively written scans. Final: every group has 4,255 strictly increasing times equal to the inventory; no NaN
      calibration; a native vi006 chunk reads real data (no fill). `test` branch deleted.
- [x] Tagged (`tags.py`), listed on the exchange (`gk2a-ami-full-disk`, IR 10.5 um cover).

## Discoveries
- `image_pixel_values` uint16 (y, x), chunks 1375 x 1375, `[BytesCodec(little), Zlib(level=1)]`, fill 65535.
- ~70 other variables (navigation, star/landmark matching, GSICS): some zero-length (`brightness_object_avoidance`),
  some vary in length between files (`dim_matched_lmks` 2 vs 5): all dropped.
- Projection constants in global attrs (GEOS, sub_longitude 2.2375121 rad = 128.2E, cfac/lfac/coff/loff). Scan angle
  (rad) = deg2rad((col - coff) * 2^16 / cfac) with 1-based col; `sweep_angle_axis` taken as "x" (as for ABI).
- Calibration per file in global attrs: DN_to_Radiance_Gain/Offset, Teff_to_Tbb_c0..c2 (emissive), constants.
- Per-scan statistics in the image attrs (min/max/mean/std, error pixels) are dropped from the cube attrs.
- Each run ends with dask `CommClosedError` / `StreamClosedError` tracebacks at cluster shutdown: harmless noise
  (the commit has already happened); look for the `batch` and `verify` lines.
- **Contiguous uncompressed scans**: 6 of 4,255 scan times (all 16 bands each, 96 files: 2026-11-18 02:20, 11-19 17:50,
  11-23 15:20, 11-25 10:30, 11-28 10:20, 12-07 01:50) store `image_pixel_values` as one contiguous, uncompressed
  dataset (chunks = full image, codecs `[BytesCodec]`); the file size is ~= raw size. They can't share the array's
  virtual chunk grid/codecs, so the batch writes fill placeholders for them and then writes their pixels **natively**
  into the same arrays in the same commit (Icechunk mixes virtual and native chunks). ~14 GB raw read for the month.
