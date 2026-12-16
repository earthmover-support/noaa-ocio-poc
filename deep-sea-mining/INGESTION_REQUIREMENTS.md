# Deep-sea minerals: ingestion requirements (2026-12-15)

- **Source**: NOAA NODD public bucket `gs://noaa-deep-sea-minerals` (GCS multi-region `US`, anonymous access),
  prefix `data_products/`. Survey OPR-T900-KR-26 (H14280/H14281), South Pacific east of American Samoa (~12–17°S, 165–169°W; corrected 2026-12-16, earlier notes wrongly said CCZ), UTM 3S (EPSG:32703), ~3% UTM 2S.
- **Use case**: NOAA OCIO prototype "Deep Sea Mining" (NOS | OAR | NMFS | NESDIS).
- **Documentation**: none supplied; see `INGESTION-PROGRESS.md` for the bucket scan.
- **Ingestion mode**: **virtual references** (VirtualiZarr + virtual-tiff). Chunking is inherited from the COGs (512x512).
- **Layout**: option **A**, one array per source COG, groups `/<product>/<line>/<file stem>`.
  x/y pixel-center coordinates (files are PixelIsPoint) and CRS (CF `spatial_ref` / GeoZarr) are added per array.
  This makes a *collection* of arrays rather than a datacube (see the Icechunk 3 data collections note in `INGESTION-PROGRESS.md`).
- **Products**:
  - `mb_cog` (318 files, 6 GB, float32 depth, 0.5 m): in scope
  - `sasi_4cm_flt_cog` (4,265 files, 4.3 TB, float32 SAS intensity, 4 cm): in scope
  - `cathx_cog` (4,712 files, uint8 RGBA camera strips): **blocked** by a virtual-tiff/zarr 3.4 bug (see progress file); added once fixed
- **Overviews**: full resolution only (IFD 0). Overviews may be added later.
- **Destination**: Arraylake repo `noaa-ocio-poc/deep-sea-minerals`; virtual chunk container `gs://noaa-deep-sea-minerals/`
  via a new anonymous GCS bucket config `noaa-deep-sea-minerals`.
- **Compute**: Coiled.
- **Validation**: raw values (nodata unmasked, `mask_and_scale=False`) bit-exact vs rasterio for sampled windows.
