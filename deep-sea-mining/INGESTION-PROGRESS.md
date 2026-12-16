# Ingestion progress: NOAA NODD deep-sea minerals (gs://noaa-deep-sea-minerals)

Status: **RESUMED (2026-12-16)**. virtual-tiff 0.5.1 (PR #106 merged) fixes the CathX `ChunkyCodec` crash; all three
products decode bit-exact vs rasterio on zarr 3.4.2 (`probe.py`). Ingest code: `ingest.py`.
Scope capped near 1,000 groups (beyond that, wait for Icechunk 3 data collections): all 318 `mb_cog`, plus `cathx_cog`
(343) and `sasi_4cm_flt_cog` (312) for survey blocks 02 and 03 = 973 groups `/<product>/<line>/<stem>`.
Repo `noaa-ocio-poc/deep-sea-minerals` + anonymous GCS bucket config `noaa-deep-sea-minerals` (public VCA policy), created
locally (`ingest.py setup`); 3-file test committed QFJMPPZB4XQGWH7PE1T0 and checked; the rest runs on Coiled.
## Checklist
- [x] 1. Requirements (2026-12-15): see `INGESTION_REQUIREMENTS.md`. Layout A (virtual per-file), repo `noaa-ocio-poc/deep-sea-minerals`, mb + SAS now, CathX blocked, IFD 0 only, Coiled.
- [x] 2. Read access: public bucket, anonymous access works (`obstore.store.GCSStore(bucket, skip_signature=True)`; icechunk `gcs_credentials(anonymous=True)`).
- [x] 3. Bucket scan: see below.
- [x] 4. Plan: layout A, 973-file subset (see status). Variables `depth`/`intensity`/`rgba(band,y,x)`, x/y pixel-centre coords, CF `spatial_ref`.
- [x] 5. (partial) Virtual decode verified bit-exact against rasterio for one file of each product.
- [ ] 6/7.

## Bucket layout
- `OPR-T900-KR-26/` holds raw and processed survey deliverables: H14280 (AUV lines), H14281 (EM124 multibeam: GSF, HDCS, CSAR, 1 BAG, 1 tiff), SAS raw, SBP, PDFs. Mostly not array-ready.
- `NCEI_Geology/`: empty placeholder.
- `data_products/` (~4.8 TB): the COGs. All are EPSG:32703 (UTM 3S), except ~3% in 32702 (UTM 2S). No rotation.

| product | files | size | dtype/bands | res | notes |
|---|---|---|---|---|---|
| `cathx_cog/<line>/` | 4712 | 0.5 TB | uint8 RGBA, pixel-interleaved | 4.5 mm | camera strips, ~1.2k x 38k px |
| `mb_cog/{Node,Transect}/` | 318 | 6 GB | float32 "Depth", nodata 3.4e38 | 0.5 m | bathymetry |
| `sasi_4cm_flt_cog/<line>/` | 4265 | 4.3 TB | float32 "Intensity", nodata 3.4e38 | 4 cm | SAS port/starboard (`_P_`/`_S_`) strips, up to 11.6 GB each |

All are proper COGs: 512x512 tiles, DEFLATE with predictor 2, internal overviews.

## Anomalies
- 91 SAS `*.tif.ovr.tmp` files (37 GB) with **no matching .tif**: unfinished uploads, so the data is missing.
- 5,507 `.aux.xml` sidecars and 206 `.tif.xml` sidecars (metadata only).
- 2 UTM zones present.

## Virtual decode test (VirtualiZarr 2.8.0, virtual-tiff 0.5.0, icechunk 2.4.1)
- mb and SAS float32: exact match with rasterio on zarr 3.4.2.
- CathX RGBA: **parser crashes on zarr 3.4.2** (`ChunkyCodec` -> `Endian() takes no arguments`). Works and matches exactly on zarr 3.1.x. This looks like a virtual-tiff/zarr incompatibility worth an upstream issue.
- Codec chains use virtual-tiff custom codecs (`HorizontalDeltaCodec`, `ChunkyCodec`), so **every reader needs virtual-tiff installed** to decode. Check whether the Arraylake Flux, tiles and JS readers support them.
- The parser gives variable `"0"`, dims `y,x`, no coords and no CRS. x/y coords and CRS (GeoZarr/CF `spatial_ref`) must be built from the geotransform, e.g. with rasterio, in preprocess.

## Structure: why no single virtual mosaic
- mb and SAS origins are pixel-aligned to a common grid (all at a .5 px offset), but **not tile-aligned**: origin mod 512 px is distinct for nearly every file. CathX origins aren't even pixel-aligned (arbitrary sub-pixel offsets).
- Strips overlap (port and starboard, adjacent lines), which a mosaic would have to resolve.
- So virtual chunks cannot be placed into a shared Zarr chunk grid.

## Options
A. **Virtual, one array per file**: groups `/<product>/<line>/<file>`, with coords and CRS added. About 9,300 arrays and a cheap manifest. Faithful to the source, but a collection rather than a datacube. Overview IFDs could go in as multiscales.
B. **Native mosaic**: rewrite to a sparse common grid per product. mb (6 GB) is trivial. SAS at 4 cm covers about 5.5M x 10.5M px and is mostly empty; overlap needs a compositing rule; about 4.3 TB of compute and storage. CathX's pixel grids differ, so it would need resampling.
C. Hybrid: virtual per-file for SAS and CathX, native mosaic for mb.

## Icechunk 3 data collections (note added 2026-12-15)
Layout A (one virtual array per COG, ~9,300 arrays) makes this dataset a **collection of arrays, not a datacube**.
Icechunk 3's *data collections* are built for that case: repos designed to hold billions of arrays with efficient
search and discovery, where the repository is its own catalog. That would let users find strips by product,
survey line or footprint without a separate STAC catalog that can drift out of sync with the data.
See https://www.earthmover.io/blog/icechunk-data-collections-preview (Dec 9, 2026).
Caveat: it's an early preview. The on-disk format changes often and isn't for production data, so this ingest
uses Icechunk 2 for now. Keep the group layout and per-array metadata (product, line, CRS, footprint) clean so
the move to a collection later is easy.

## CathX root cause (2026-12-15)
zarr 3.4 turned `zarr.codecs.bytes.Endian` from an Enum into a deprecated shim: `Endian.little` still returns
`"little"`, but `Endian("little")` raises `TypeError: Endian() takes no arguments`. virtual-tiff 0.5.0's
`ChunkyCodec` (`virtual_tiff/codecs.py`, `_parse_endian`) calls `Endian(data)`. ChunkyCodec is only used for
pixel-interleaved multi-sample images (`planar_configuration == 1 and samples_per_pixel > 1`), i.e. the RGBA
CathX strips; single-band mb and SAS never hit it. So **no CathX subset works**, and since the codec is also
constructed when *reading* the stored metadata, readers would crash too, not just the parser.
Fix: in `_parse_endian` return the plain string instead of `Endian(data)`, released upstream.
Upstream: issue https://github.com/virtual-zarr/virtual-tiff/issues/105 (open since 2026-08-07) and fix PR
https://github.com/virtual-zarr/virtual-tiff/pull/106 (open, CI green except codecov/patch, no review yet). Latest release is v0.5.0 (2026-04-29), without the fix.
