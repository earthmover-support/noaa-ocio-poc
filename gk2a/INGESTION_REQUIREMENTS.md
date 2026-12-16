# GK-2A AMI full disk: ingestion requirements (2026-12-16)

- **Use case**: NOAA OCIO prototype "Partner and Commercial Data Processed Externally": international partner
  (KMA, Korea) geostationary imagery, processed by KMA's NMSC, redistributed by NOAA NODD. Pairs with
  `noaa-ocio-poc/goes19` (same instrument class as GOES ABI; GK-2A sits at 128.2°E over East Asia / West Pacific).
- **Source**: NODD `s3://noaa-gk2a-pds` (us-east-1, anonymous), `AMI/L1B/FD/YYYYMM/DD/HH/`
  `gk2a_ami_le1b_<band>_fd<res>ge_<YYYYMMDDhhmm>.nc` (netCDF4/HDF5), one file per band per 10-minute full-disk scan.
  Archive 2023-02-16 → present, ~4 TB/month, 16 bands.
- **Scope**: one month, **2026-11-15 00:00 → 2026-12-14 23:50 UTC** (30 days; contains the whole GOES-19 repo window
  2026-11-18 → 2026-12-14). Nov 2026 had 4,242 of 4,320 possible scan times; ~68k files.
- **Ingestion mode**: **virtual references** (VirtualiZarr `HDFParser`), like GOES-19. Chunking inherited from the files:
  1375 x 1375, `[BytesCodec(little), Zlib(level 1)]`, fill 65535.
- **Destination**: Arraylake repo `noaa-ocio-poc/gk2a-ami-full-disk`, virtual chunk container `s3://noaa-gk2a-pds/` via
  a new anonymous bucket config `noaa-gk2a-pds` (public virtual-chunk access policy).
- **Layout**: one group per spatial resolution, each a `(time, y, x)` datacube:
  - `2km` (5500²): `ir087 ir096 ir105 ir112 ir123 ir133 nr013 nr016 sw038 wv063 wv069 wv073`
  - `1km` (11000²): `vi004 vi005 vi008`
  - `500m` (22000²): `vi006`
  Per band: `<band>` = raw counts (uint16 DN, virtual), plus per-time calibration (loaded): `<band>_dn_to_radiance_gain`,
  `<band>_dn_to_radiance_offset`, and for the emissive bands `<band>_teff_to_tbb_c0/c1/c2`. Coordinates: `time`
  (nominal scan time, `mission_reference_time`), `x`/`y` (fixed-grid scan angles in radians from cfac/coff/lfac/loff),
  CF `geostationary` grid mapping `gk2a_projection`. Physical constants and channel wavelengths as attributes.
  All other navigation/telemetry variables are dropped (some are zero-length, some change length between files).
- **Missing data**: a band missing at a scan time is a fill-only virtual array (reads 65535); a scan time with no files
  at all is absent from `time`.
- **Validation** (as for GOES-19): pandera.xarray schema for each raw virtual file (dtype, dims, sizes, ManifestArray),
  codec + chunk-shape check, attribute checks (FD mode, GEOS projection constants, band/resolution match the filename,
  time matches the filename), and a pandera schema for each cleaned group dataset. Sampled round-trip verification:
  DN window read through Icechunk equals the same window read with h5py from the source file.
- **Compute**: Coiled VM in us-east-1 (one VM, dask LocalCluster for parsing), batches of days, one commit per batch,
  auto-resume from the last committed scan time. Repo/bucket/policy setup runs locally with a user login.
