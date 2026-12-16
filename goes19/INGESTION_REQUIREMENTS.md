# GOES-19 Virtual Ingestion: Requirements

- **Source**: NOAA Open Data, public bucket `s3://noaa-goes19` (us-east-1, anonymous access)
- **Product**: `ABI-L2-MCMIPF`, Multiband Cloud & Moisture Imagery, Full Disk
  - 1 netCDF4/HDF5 file per scan (~every 10 min), all 16 bands at 2 km (5424 x 5424)
  - Variables `CMI_C01..C16`, `DQF_C01..C16`, plus fixed-grid coords/projection metadata
- **Time range**: the most recent month (~4,300 files)
- **Ingestion mode**: virtual references (VirtualiZarr `HDFParser`). Chunking is inherited from the source files.
- **Layout**: a single flat datacube, dims `(t, y, x)`, concatenated along scan time
- **Destination**: Arraylake repo `noaa-ocio-poc/goes19`
- **Compute**: Coiled (Dask cluster in us-east-1, near the data)
- **Documentation**: GOES-R Product Definition and Users' Guide (PUG) Vol 5 (L2+ products);
  NOAA Open Data Dissemination: https://registry.opendata.aws/noaa-goes/
