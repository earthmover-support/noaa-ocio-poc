# NOAA Open Data Dissemination (NODD) dataset catalog

Compiled 2026-12-15 to help pick NOAA datasets to ingest into Arraylake for the NOAA demo.

**Sources used**
1. The AWS Open Data Registry source repo (`awslabs/open-data-registry`, `datasets/*.yaml`, shallow clone of 2026-12-15). I used the 88 entries managed by NOAA, plus the Unidata NEXRAD entry. I left out NASA- and AODN-managed entries that only mention NOAA satellites, and dynamical.org re-hosts. dynamical.org is listed separately under "Third-party ARCO copies".
2. NOAA's NODD dataset list at https://www.noaa.gov/nodd/datasets (186 line items, by line office, with AWS, GCP and Azure locations). curl got HTTP 403 for this page; I read it through a web-fetch tool instead.
3. Anonymous listings of about 45 buckets on S3 and GCS to check they are live and to see their top-level layout. Results are noted in the tables as "(verified)". Several GCP names on the NODD page do not exist as public buckets. These are marked "(404)".

**Not accessible or not enumerated:** I could not enumerate Azure directly. Azure locations come from the NODD page: Planetary Computer catalog filters for CDR, GOES, MRMS, NClimGrid and C-CAP, and Azure Open Datasets blobs for GFS, ISD, NWM, HRRR, RAP, CFS, GEFS and JPSS. GCP "marketplace" and BigQuery entries (e.g. GHCN-D/M, GSOD, ICOADS, IBTrACS, HEFS, X-SHiELD, RFROM) are given by marketplace name only, because no bucket name is published. Earth Engine catalog IDs (e.g. `NOAA_CDR_OISST_V2_1`) are Earth Engine assets, not buckets.

**Total: 134 unique datasets across 10 themes** (137 table rows, 3 of which are cross-references; the Third-party ARCO copies section is not counted). Over 40 GOES product lines on the NODD page are collapsed into 6 rows. Without that collapsing, the NODD page alone lists 186 items.

Key: **Cloud** A = AWS S3 (us-east-1 unless noted), G = Google Cloud Storage / GCP marketplace / Earth Engine, Z = Azure. **LO** = NOAA line office. **Shape**: G = gridded, P = point/tabular/profile/station, S = swath/scene/imagery, Pc = point cloud, V = video/images, O = other. `?` marks a guess.

---

## 1. Weather models / NWP

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| GFS (Global Forecast System) | `noaa-gfs-bdp-pds`; GCS `global-forecast-system` (verified); Azure `noaa-gfs`; EE `NOAA_GFS0P25` | A G Z | NWS | Global deterministic NWP, 0.25/0.5/1 deg, 4x daily, incl. GDAS/EnKF | GRIB2, netCDF (atmos/sfc), BUFR | G |
| GFS Warm Start | `noaa-gfs-warmstart-pds`; Azure `gfs-warm-start` | A Z | NWS | GFS restart/initial-condition files for running UFS | netCDF | G |
| GFS netCDF (ARL NACC) | `noaa-oar-arl-nacc-pds` | A | OAR | GFS converted to netCDF for the NACC/CMAQ air-quality model | netCDF | G |
| GFS (Unidata legacy) | `noaa-gfs-pds` | A | NWS | Deprecated Unidata GFS copy | GRIB2 | G |
| GEFS | `noaa-gefs-pds`; GCS `gfs-ensemble-forecast-system` (verified); Azure `noaa-gefs` | A G Z | NWS | 31-member global ensemble (atmos, waves, aerosols) | GRIB2 | G |
| GEFSv12 Reforecast | `noaa-gefs-retrospective`; GCS `global-ensemble-forecast-system-retrospective` (verified) | A G | NWS | 2000-2019 reanalysis and reforecasts for GEFSv12 | GRIB2 | G |
| GEFSv13 Replay | `noaa-ufs-gefsv13replay-pds`; GCS `noaa-ufs-gefsv13replay` (verified); Azure `noaaufs/gefsv13replay` | A G Z | NWS/OAR | UFS replay to reanalysis, 1994-present, for GEFSv13/GFSv17 | netCDF, GRIB2, Zarr | G |
| GEFS Wave Ensemble Reforecast | `noaa-nws-gefswaves-reforecast-pds` | A | NWS | 20-year WAVEWATCH III ensemble forced by GEFSv12 | GRIB2, netCDF | G |
| HRRR | `noaa-hrrr-bdp-pds` (verified), `hrrrzarr` (Zarr); GCS `high-resolution-rapid-refresh` (verified); Azure `noaa-hrrr` | A G Z | NWS/OAR | 3 km hourly convection-allowing CONUS/Alaska model | GRIB2, Zarr | G |
| HRRRE / RRFS experimental (GSL) | `noaa-gsl-experimental-pds` (verified: HRRRCast, SmokeViz, UAS OSSE nature run, etc.) | A | OAR | GSL experimental runs: HRRR ensemble, HRRRCast AI, UAS OSSE nature run | GRIB2, netCDF | G |
| RAP (Rapid Refresh) | `noaa-rap-pds`; GCS `rapid-refresh` (verified); Azure `noaa-rap` | A G Z | NWS | 13 km hourly North America model | GRIB2 | G |
| NAM | `noaa-nam-pds` | A | NWS | North American Mesoscale model (retired 14 Oct 2026, replaced by RRFS) | GRIB2 | G |
| RRFS / REFS operational | `noaa-rrfs-ops-pds` | A | NWS | Rapid Refresh Forecast System v1 and its ensemble (operational Oct 2026) | GRIB2 | G |
| RRFS prototype | `noaa-rrfs-pds` | A | OAR/NWS | Pre-operational RRFS runs | GRIB2 | G |
| HAFS | `noaa-nws-hafs-pds` | A | NWS | Hurricane Analysis and Forecast System | GRIB2 | G |
| NBM (National Blend of Models) | `noaa-nbm-grib2-pds`, `noaa-nbm-pds` | A | NWS | Calibrated blended forecast guidance, CONUS/OCONUS | GRIB2, COG | G |
| NBM Parallel | `noaa-nbm-para-pds` | A | NWS | Pre-implementation NBM | GRIB2 | G |
| NDFD | `noaa-ndfd-pds` | A | NWS | National Digital Forecast Database, gridded sensible-weather forecasts | GRIB2 | G |
| NDFD Historical | `cornell-eas-data-lake` | A | NWS (Cornell-hosted) | Historical NDFD archive | GRIB2 | G |
| RTMA / URMA | `noaa-rtma-pds`, `noaa-urma-pds`; EE `NOAA_NWS_RTMA` | A G | NWS | 2.5 km hourly surface analyses | GRIB2 | G |
| NAQFC | `noaa-nws-naqfc-pds` | A | NWS | Air-quality forecast guidance (ozone, PM2.5, smoke, dust) | GRIB2, netCDF | G |
| CFS (Climate Forecast System) | `noaa-cfs-pds`; EE `NOAA_CFSV2_FOR6H`; Azure `noaa-cfs` | A G Z | NWS | Coupled seasonal forecast system | GRIB2 | G |
| NMME | `noaa-nmme-pds` | A | NWS | North American Multi-Model Ensemble seasonal forecasts | netCDF | G |
| UFS S2S prototypes | `noaa-ufs-prototypes-pds` | A | NWS/EMC | Coupled UFS prototypes P5-P8 reforecasts | netCDF, GRIB2 | G |
| UFS Medium Range Weather | `noaa-ufs-mrw-pds` (verified: only index.html at top level) | A | NWS/EPIC | MRW app input data | netCDF | G |
| UFS Short Range Weather | `noaa-ufs-srw-pds` | A | NWS/EPIC | SRW app input data and test cases | GRIB2, netCDF | G |
| UFS Regression Tests | `noaa-ufs-regtests-pds` | A | NWS/EPIC | UFS weather model regression-test baselines | netCDF, GRIB2 | G |
| UFS Hierarchical Testing Framework | `noaa-ufs-htf-pds` | A | NWS/EPIC | HTF test-case data | netCDF | G |
| UFS Land DA | `noaa-ufs-land-da-pds` | A | NWS/EPIC | Land data-assimilation app inputs and obs | netCDF, IODA | G/P |
| Global DA (GDAS) test data | `noaa-ufs-gdas-pds` (verified, includes `test_ar.zarr`) | A | NWS | GDASApp/JEDI test data and containers | netCDF, IODA, Zarr | O |
| Obs for Global Workflow test cases | `noaa-epic-global-release-pds` (verified: dump_nr, dump_ioda_nr, experimental_obs) | A | NWS/EPIC | Observation dumps needed to run GW test cases | BUFR, IODA netCDF | P |
| EAGLE / GraphCast-GFS (AIGFS, AIGEFS, HGEFS) | `noaa-nws-graphcastgfs-pds` | A | NWS | Operational/experimental AI global deterministic and ensemble forecasts | GRIB2 | G |
| FourCastNet-GFS (experimental) | `noaa-nws-fourcastnetgfs-pds` | A | NWS | FourCastNet AI global forecasts initialized from GDAS | GRIB2 | G |
| AIWP reforecasts | `noaa-oar-mlwp-data` | A | OAR (CIRA/GSL) | AI weather model reforecasts (GraphCast, FourCastNet, Pangu, etc.) | netCDF | G |
| X-SHiELD | GCP marketplace `noaa-x-shield` | G | OAR (GFDL) | Global storm-resolving SHiELD simulations | netCDF/Zarr? | G |
| SPEAR large ensembles | `noaa-gfdl-spear-large-ensembles-pds` (verified) | A | OAR (GFDL) | GFDL SPEAR seasonal-to-decadal large ensembles | netCDF | G |
| HYSPLIT met archives | `noaa-oar-arl-hysplit-pds` | A | OAR (ARL) | GDAS/NAM/HRRR etc. reformatted for HYSPLIT | ARL packed binary | G |
| National Water Model (analysis and forecast) | `noaa-nwm-pds`; GCS `national-water-model` (verified); Azure `noaa-nwm` | A G Z | NWS (OWP) | CONUS hydrology model: streamflow, soil, snow | netCDF | G/P (channel reaches) |
| NWM Retrospective v1.2-v3.0 | `noaa-nwm-retrospective-3-0-pds`, `noaa-nwm-retrospective-2-1-(zarr-)pds`, `noaa-nwm-retro-v2-(zarr-)pds`, `nwm-archive` | A G | NWS (OWP) | Multi-decade CONUS hydrologic retrospective runs | netCDF, Zarr | G/P |
| HEFS | GCP marketplace `noaa-hefs` | G | NWS | Hydrologic Ensemble Forecast Service | ? | P |
| Kerchunk references (NODD) | `noaa-nodd-kerchunk-pds` | A | NOS (IOOS) | Kerchunk Zarr v2 references for OFS, RTOFS, NWM | JSON/Parquet refs | G |

## 2. Satellites

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| GOES-R ABI L1b radiances | `noaa-goes16/17/18/19`; GCS `gcp-public-data-goes-16/18/19` (verified, incl. ABI-L1b-Rad*-Reproc); Azure (PC `goes-cmi`) | A G Z | NESDIS | Full-disk/CONUS/mesoscale calibrated radiances, 16 bands | netCDF4 | S (fixed grid) |
| GOES-R ABI L2+ products | same buckets: ACHA, ACM, ACTP, ADP, AOD, CMIP, MCMIP, COD, CPS, CTP, DMW/DMWV, DSI, DSR, FDC, FLS, LST, LSA, BRF, LVMP, LVTP, RRQPE, RSR, SST, TPW, VAA, AICE/AITA, Flood | A G Z | NESDIS | About 30 derived product families (clouds, aerosols, winds, fire, SST, etc.) | netCDF4 (Flood also GeoTIFF/shapefile) | S/G |
| GOES GLM L2 lightning | `noaa-goes1x/GLM-L2-LCFA`; Azure PC `goes-glm` | A G Z | NESDIS | Geostationary Lightning Mapper events/groups/flashes | netCDF4 | P |
| GOES space-weather instruments (SEISS, MAG, EXIS) | `noaa-goes1x/SEIS-L1b-*`, `MAG-L1b-GEOF`, `EXIS-L1b-*` | A G | NESDIS | Particle, magnetometer, solar X-ray/EUV flux, L1b instrument data | netCDF4 | P (time series) |
| GOES SUVI L1b | `noaa-goes1x/SUVI-L1b-Fe093...He303` | A G | NESDIS | Solar EUV imager images | FITS (netCDF?) | S |
| SWFO CCOR-1 coronagraph (GOES-19) | `noaa-nesdis-swfo-ccor-1-pds` | A | NESDIS | Compact coronagraph L0-L3 imagery | FITS | S |
| JPSS (SNPP, NOAA-20, NOAA-21) | `noaa-nesdis-snpp-pds`, `noaa-nesdis-n20-pds`, `noaa-nesdis-n21-pds`, `noaa-jpss`; GCS `gcp-noaa-nesdis-snpp/n20/n21` (verified); Azure `jpss.blob.core.windows.net` | A G Z | NESDIS | VIIRS, ATMS, CrIS, OMPS: RDR/SDR/EDR, NUCAPS, MiRS, BUFR | HDF5, netCDF4, BUFR | S |
| JPSS reprocessed VIIRS LST | GCS `gcp-noaa-nesdis-n20/snpp` `reprocessed/VIIRS-JRR-LST` | G | NESDIS | Reprocessed land surface temperature | netCDF4 | S |
| GK-2A (KMA) | `noaa-gk2a-pds` (verified: AMI/, LV1/) | A | NESDIS (partner KMA) | Korean geostationary AMI L1B/L2 | netCDF4 | S |
| Himawari-8/9 (JMA) | `noaa-himawari8`, `noaa-himawari9` (verified: AHI-L1b-FLDK, L2 clouds/winds); BigQuery `himawari` | A G | NESDIS (partner JMA) | Japanese geostationary AHI L1b + L2 | HSD binary (bz2), netCDF | S |
| GMGSI | `noaa-gmgsi-pds` | A | NESDIS | Global mosaic of geostationary VIS/IR/WV imagery | netCDF | G |
| Enterprise Rain Rate / GHE | `noaa-enterprise-rainrate-pds`, `noaa-ghe-pds`; Azure `ghe` | A Z | NESDIS | Global satellite rain-rate (10-min) | netCDF, GRIB? | G |
| TC PRIMED | `noaa-nesdis-tcprimed-pds` (verified) | A | NESDIS (CIRA) | Tropical-cyclone-centred passive microwave/IR/env dataset | netCDF4 | S/P |
| GRIDSAT-B1 | `noaa-cdr-gridsat-b1-pds`; EE `NOAA_CDR_GRIDSAT-B1_V2` | A G | NESDIS | Gridded geostationary IR brightness temp climate record | netCDF | G |
| VIIRS DNB night-time composites | EE `NOAA_VIIRS_DNB_MONTHLY_V1_*` | G | NESDIS | Monthly night-lights composites | GeoTIFF (EE) | G |
| DMSP-OLS night-time lights | EE `NOAA_DMSP-OLS_*` | G | NESDIS | Legacy night-lights (time series, radiance-calibrated) | GeoTIFF (EE) | G |
| POES AVHRR CDRs (AOT, SR, Pathfinder SST, PATMOS-x, GIMMS NDVI) | EE `NOAA_CDR_AVHRR_*`, `NOAA_CDR_SST_PATHFINDER_V53`, `NOAA_CDR_PATMOSX_V53` | G | NESDIS | AVHRR-derived climate records | netCDF (EE) | G |

## 3. Radar

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| NEXRAD Level II (archive and real-time chunks) | `unidata-nexrad-level2` (verified, 1991-), `unidata-nexrad-level2-chunks`; GCS `gcp-public-data-nexrad-l2` (verified) | A G | NWS (Unidata-managed on AWS) | WSR-88D base moment volume scans, ~160 radars | NEXRAD Archive II binary | S (polar volumes) |
| NEXRAD Level III | `unidata-nexrad-level3`; GCS `gcp-public-data-nexrad-l3` (verified) | A G | NWS | Derived single-radar products (precip, velocity, hydrometeor class) | NEXRAD L3 binary | S |
| MRMS | `noaa-mrms-pds` (verified: CONUS, ALASKA, CARIB, HAWAII, GUAM, ProbSevere); GCS `noaa-mrms` (verified); Azure PC `noaa-mrms-qpe-*` | A G Z | OAR/NWS | Multi-radar multi-sensor mosaics: reflectivity, QPE, hail, rotation | GRIB2 (gz) | G |
| MYRORSS | `noaa-oar-myrorss-pds` (verified, 1998-) | A | OAR (NSSL) | Multi-year 3-D radar reanalysis via MRMS | netCDF (gz) | G |
| Cloud-to-ground lightning (NSSL) | GCP marketplace "lightning" | G | OAR/NESDIS | Gridded CG lightning strike counts | BigQuery | G/P |

## 4. Surface / upper-air observations

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| GHCN-Daily | `noaa-ghcn-pds`; GCP marketplace `ghcn-d` (BigQuery) | A G | NESDIS (NCEI) | Daily station temp/precip/snow, global | CSV, Parquet | P |
| GHCN-Hourly (GHCNh) | `noaa-ghcnh-pds` | A | NESDIS (NCEI) | Hourly/synoptic station obs, replaces ISD | PSV/Parquet | P |
| GHCN-Monthly | GCP marketplace `ghcn-m` | G | NESDIS (NCEI) | Monthly station temperature | BigQuery | P |
| ISD / Global Hourly | `noaa-isd-pds`, `noaa-global-hourly-pds`; Azure `noaa-isd` | A Z | NESDIS (NCEI) | Integrated Surface Database hourly obs | fixed-width text, CSV | P |
| GSOD | `noaa-gsod-pds`; GCP marketplace `gsod` | A G | NESDIS (NCEI) | Global Surface Summary of the Day | CSV | P |
| ICOADS | GCP marketplace `icoads` | G | NESDIS/OAR | Marine surface obs (ships, buoys) | BigQuery | P |
| U.S. Climate Normals | `noaa-normals-pds`; Azure PC `noaa-climate-normals-*` | A Z | NESDIS (NCEI) | 1991-2020 (and earlier) station and gridded normals | CSV, netCDF, COG | P/G |
| NNJA (NOAA-NASA Joint Archive of obs) | `noaa-reanalyses-pds` (verified: `observations/reanalysis/{amsua,atms,cris,iasi,gps,conv,insitu,...}`; also 20CRv3) | A | OAR (PSL) | Curated 1979-present obs archive for reanalysis: conventional, radiances, GNSS-RO | BUFR, netCDF | P/S |
| CORS Network (NCN) | `noaa-cors-pds` | A | NOS (NGS) | GNSS reference-station RINEX observations and ephemeris | RINEX | P |
| Severe Weather Data Inventory / Storm Events | `noaa-swdi-pds`; GCP marketplace `severe-storm-events` | A G | NESDIS (NCEI) | Storm events, radar signatures, warnings | CSV, shapefile? | P |
| SPC preliminary storm reports | GCP marketplace `noaa-spc-storm-reports` | G | NWS | Tornado/hail/wind reports | BigQuery | P |
| Applied Climate Information System (ACIS) | GCS `noaa-nrcc-acis-nn-daily` (verified: `cog/`) | G | OAR/NESDIS (RCC) | Daily gridded station-derived climate | COG | G |
| NIDIS drought.gov data | GCS `noaa-nidis-drought-gov-data` (verified) | G | OAR | Drought indicators behind drought.gov | mixed (COG, CSV, JSON?) | G/P |

## 5. Ocean

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| World Ocean Database | `noaa-wod-pds`; GCS `world-ocean-database` (verified) | A G | NESDIS (NCEI) | Global subsurface ocean profiles 1772-present (CTD, XBT, Argo, gliders...) | netCDF ragged array, CSV | P (profiles) |
| Global Drifter Program hourly | `noaa-oar-hourly-gdp-pds` | A | OAR (AOML) | Hourly drifter positions, currents, SST | netCDF ragged array | P |
| PMEL Ocean Climate Stations (KEO, Papa) | `noaa-oar-keo-papa-pds` (verified); GCP marketplace | A G | OAR (PMEL) | Surface mooring met/ocean time series | netCDF | P |
| Global RTOFS | `noaa-nws-rtofs-pds`; Kerchunk refs | A | NWS | HYCOM global ocean nowcast/forecast | netCDF | G |
| UFS Marine Reanalysis 1979-2019 | `noaa-ufs-rnrmarine-pds` | A | NWS | Global coupled ocean/sea-ice reanalysis | netCDF | G |
| CEFI regional MOM6 | `noaa-oar-cefi-regional-mom6-pds` (verified, **includes `arraylake/` prefix with 9 Icechunk repos**: NWA12 hindcast/seasonal/decadal, NEP10k...); GCS `noaa-oar-cefi-regional-mom6` (verified) | A G | OAR (GFDL)/NMFS | Regional ocean + biogeochemistry hindcasts and forecasts for fisheries | netCDF, Icechunk/Zarr | G |
| GOBAI (Gridded ocean biogeochemistry from AI) | GCS `noaa-gobai` (404 as named) | G | OAR (PMEL) | ML-derived gridded O2/nutrients | netCDF? | G |
| RFROM (Random-forest ocean maps) | GCP marketplace `noaa-rfrom` | G | OAR | ML-gridded ocean temperature/salinity | netCDF? | G |
| J-SCOPE | `noaa-j-scope-pds` | A | OAR/NMFS (UW/NANOOS) | Seasonal coastal-ocean ecosystem forecasts, Pacific NW | netCDF | G |
| Ocean CDRs (OISST, WHOI SST, sea ice, heat flux, OHC) | `noaa-cdr-sea-surface-temp-optimum-interpolation-pds`, `noaa-cdr-sea-surface-temp-whoi-pds`, `noaa-cdr-sea-ice-concentration-pds`, `noaa-cdr-ocean-heat*`; EE `NOAA_CDR_OISST_V2_1`, etc. | A G Z | NESDIS | Satellite-based ocean climate records | netCDF | G |
| Passive Acoustic Monitoring archive | GCS `noaa-passive-bioacoustic` (verified: NEFSC, AFSC, NRS, MBARC, JASCO, Cornell, BOEM ...); GCP marketplace | G | NESDIS (NCEI)/NMFS | Long-term underwater sound recordings and metadata | WAV/FLAC, BigQuery metadata | O (audio) |

## 6. Coasts / bathymetry / geodesy

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| Marine Critical Minerals (deep-sea) | GCS `noaa-deep-sea-minerals` (verified: `OPR-T900-KR-26/` survey H14280/H14281 + SAS drive, `NCEI_Geology/`, `data_products/{cathx_cog, mb_cog, sasi_4cm_flt_cog}`). The NODD page lists `noaa-mcm`, which returns 404. | G | NOS/NESDIS | 2026 seafloor mineral survey: multibeam, synthetic-aperture sonar, CathX seafloor imagery, geology | COG, raw sonar, PDF | G/S |
| National Bathymetric Source | `noaa-ocs-nationalbathymetry-pds` | A | NOS (OCS) | Best-available high-res bathymetry compilation | BAG, GeoTIFF | G |
| OCS Hydrographic Survey Data | `noaa-ocs-hydrodata-pds` (verified: STAC `catalog.json`, `esd_surveys.fgb`) | A | NOS (OCS) | Hydrographic surveys (BAGs, point data) | BAG, GeoTIFF, FlatGeobuf, STAC | G/Pc |
| Crowdsourced Bathymetry (IHO DCDB) | `noaa-dcdb-bathymetry-pds` | A | NESDIS (NCEI) | Volunteer vessel depth soundings | CSV/GeoJSON, Parquet? | P |
| SCuBA (ICESat-2 satellite-computed bathymetry) | `noaa-nos-scuba-icesat2-pds` | A | NOS (NGS)/NGA | Satellite-derived nearshore bathymetry | GeoTIFF, CSV? | G/P |
| S-102 Bathymetric Surface | `noaa-s102-pds` | A | NOS | IHO S-100 bathymetry for ECDIS | HDF5 (S-102) | G |
| S-104 Water Level | `noaa-s104-pds` | A | NOS | IHO S-100 water-level forecasts | HDF5 (S-104) | G |
| S-111 Surface Currents | `noaa-s111-pds` | A | NOS | IHO S-100 surface-current forecasts | HDF5 (S-111) | G |
| Coastal Lidar | `noaa-nos-coastal-lidar-pds` | A | NOS (OCM) | Topo/bathy lidar point clouds and DEMs, STAC | LAZ, COG, EPT | Pc/G |
| Emergency Response Imagery | `noaa-eri-pds` | A | NOS (NGS) | Post-disaster aerial imagery | COG, JPEG | S |
| Historical Maps and Charts | `noaa-nos-historicalcharts-pds` | A | NOS (OCS) | Scanned historical nautical charts | TIFF/JPEG | S |
| C-CAP regional land cover | Azure PC `noaa-c-cap` | Z | NOS (OCM) | Coastal land cover and change | COG | G |
| Operational Forecast Systems (OFS) | `noaa-nos-ofs-pds`, `noaa-ofs-pds`; Kerchunk refs | A | NOS | Regional ocean forecast models (CBOFS, NGOFS2, WCOFS, Great Lakes...) | netCDF | G (incl. unstructured) |
| STOFS-2D-Global | `noaa-gestofs-pds` | A | NOS | Global storm surge and tide (ADCIRC) | netCDF, GRIB2 | G (unstructured) |
| STOFS-3D-Atlantic | `noaa-nos-stofs3d-pds` | A | NOS | 3-D surge/tide/compound flood (SCHISM) | netCDF | G (unstructured) |
| ECCOFS | `noaa-nos-eccofs-pds` | A | NOS | East Coast community ocean forecast (ROMS) | netCDF | G |
| CORA (Coastal Ocean Reanalysis) | `noaa-nos-cora-pds` | A | NOS | Water level and wave reanalysis, US coasts | netCDF | G (unstructured) |
| IOOS MARACOOS ROMS Doppio | `noaa-ioos-roms-doppio-v3-pds` | A | NOS (IOOS) | Mid-Atlantic ROMS reanalysis 2007- | netCDF | G |
| UFS Coastal | `noaa-ufs-coastal-pds` | A | NOS/NWS | UFS coastal app inputs and test data | netCDF | G |
| ETOPO1 | EE `NOAA_NGDC_ETOPO1` | G | NESDIS (NCEI) | Global relief model, 1 arc-minute | GeoTIFF (EE) | G |

## 7. Fisheries / ecosystems

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| Water-Column Sonar Data archive | `noaa-wcsd-pds` (verified, `data/raw/<ship>/...`) | A | NESDIS (NCEI)/NMFS | Fisheries echosounder (EK60/EK80 etc.) raw data from NOAA, academic and industry ships | Simrad .raw, netCDF | O (acoustic pings) |
| Water-Column Sonar Zarr | `noaa-wcsd-zarr-pds` (verified: level_1/2/2a/5 by ship) | A | NESDIS (NCEI) | Cloud-native Zarr echograms derived from WCSD | Zarr | G (time x depth) |
| NMFS AFSC open data | GCS `nmfs_odp_afsc` (verified: ABL, FMA, MML, RACE/{GAP,MACE,...}, REFM; incl. `RACE/MACE/salmon_pollock_object_detection`) | G | NMFS | Alaska surveys, observer data, marine mammals, ML training imagery | mixed (CSV, images, acoustic) | P/V |
| NMFS NEFSC open data | GCS `nmfs_odp_nefsc` (verified: HabCam/2022/images+metadata, CTD near-real-time, Pamguard, PA models, cruise data) | G | NMFS | Northeast surveys incl. HabCam seafloor imagery, passive acoustics | JPEG/PNG, CSV, netCDF | V/P |
| NMFS NWFSC open data | GCS `nmfs_odp_nwfsc` (verified: CB, EFS, FE, FRAM, OMI) | G | NMFS | Northwest science center divisions' data | mixed | P? |
| NMFS SWFSC open data | GCS `nmfs_odp_swfsc` (verified: ESD, ERD, FED, FRD, MMTD, "Video Survey Data" currently just test files) | G | NMFS | Southwest surveys (incl. CalCOFI-related), video surveys planned | mixed | P/V |
| NMFS SEFSC open data | GCS `nmfs_odp_sefsc` (verified: CEFI, FATESD, FSD, IEA, MMTD, PEMD, SFD) | G | NMFS | Southeast surveys, ecosystem indicators | mixed | P? |
| NMFS PIFSC open data | GCS `nmfs_odp_pifsc` (verified: ESD/{ARP,PRP,SEESP}, FRMD, OMI, PSD, SOD) | G | NMFS | Pacific Islands ecosystem and reef surveys (ARP = acoustic recording packages?) | mixed | P? |
| NMFS GARFO open data | GCS `nmfs_odp_garfo` (verified: dealer permits, gillnet tags, quota monitoring) | G | NMFS | Regional fisheries management / permits data | CSV/tabular | P |
| CEFI regional MOM6 (see Ocean) | as above | A G | OAR/NMFS | Ocean-ecosystem model output built for fisheries | netCDF, Icechunk | G |

## 8. Climate / reanalysis

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| CDR Atmospheric (17 buckets) | `noaa-cdr-{aerosol-optical-thickness, cloud-properties-*, hydrological-properties, outgoing-longwave-radiation-*, ozone-esrl, precip-cmorph, precip-gpcp-*, precip-nexrad-qpe, precip-persiann, solar-spectral/total-solar-irradiance, ocean-near-surface-atmos-profiles}-pds`; Azure PC; EE (PERSIANN etc.) | A G Z | NESDIS | Atmospheric climate data records | netCDF | G |
| CDR Fundamental (FCDR, 16 buckets) | `noaa-cdr-{gridsat-b1, microwave-*-brit-temp, msu-brit-temp, mean-layer-temp-*, polar-pathfinder-*, ir-water-vapor-brit-temp, radiances-and-cloud-properties-*}-pds` | A G | NESDIS | Calibrated long-term radiance/brightness-temp records | netCDF | G/S |
| CDR Oceanic | `noaa-cdr-sea-ice-concentration-pds`, `...-optimum-interpolation-pds`, `...-whoi-pds` | A G Z | NESDIS | Sea ice, OISST, WHOI SST/fluxes | netCDF | G |
| CDR Terrestrial | `noaa-cdr-leaf-area-index-fapar-pds`, `noaa-cdr-ndvi-pds`, `noaa-cdr-snow-cover-ext-north-pds` | A G Z | NESDIS | LAI/FAPAR, NDVI, snow cover | netCDF | G |
| NClimGrid daily/monthly | `noaa-nclimgrid-daily-pds`, `noaa-nclimgrid-monthly-pds`; Azure `noaa-nclimgrid-monthly` | A Z | NESDIS (NCEI) | Gridded CONUS temperature and precipitation from GHCN-D | netCDF, COG | G |
| AORC | `noaa-nws-aorc-v1-1-1km` | A | NWS (OWP) | 1 km hourly CONUS forcing analysis 1979-present | Zarr, netCDF | G |
| CRIS (Climate Resilience Info System) thresholds | `noaa-cris-hist-pds`, `noaa-cris-pds` | A | NESDIS/OAR | Historical + LOCA2/STAR-ESDM projected thresholds | netCDF, COG? | G |
| UWPD CMIP5 downscaling | `noaa-nws-uwpd-cmip5-pds` | A | NWS | Statistically downscaled CMIP5 precip/temp | netCDF | G |
| CFS Reanalysis (CFSR) | EE `NOAA_CFSR` | G | NWS | Coupled reanalysis 1979-2011 | GRIB2 (EE) | G |
| Conventional Obs Reanalysis (CORe) | GCS `noaa-core` (404 as named) | G | NWS (CPC) | Reanalysis assimilating conventional obs only | ? | G |
| NCEP/NCAR Reanalysis (SLP, sfc temp, water vapor) | EE `NCEP_RE_*` | G | OAR (PSL) | Classic R1 reanalysis subsets | netCDF (EE) | G |
| 20th Century Reanalysis v3 | `noaa-reanalyses-pds/20CRv3/` (verified) | A | OAR (PSL) | Surface-pressure-only reanalysis 1836- | netCDF | G |
| IBTrACS | GCP marketplace `hurricanes` | G | NESDIS (NCEI) | Global tropical cyclone best tracks | BigQuery/CSV | P |
| Significant earthquakes / tsunamis | GCP marketplace `noaa-earthquakes`, `tsunamis` | G | NESDIS (NCEI) | Hazard event databases | BigQuery | P |

## 9. Space weather

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| SWPC forecasts and observations | `noaa-swpc-pds` | A | NWS (SWPC) | Space-weather products, indices, alerts | text/JSON, netCDF | P |
| WSA-Enlil | `noaa-wsa-enlil-pds` | A | NWS (SWPC) | Heliospheric solar-wind/CME propagation model | netCDF | G |
| WAM-IPE | `noaa-nws-wam-ipe-pds` | A | NWS (SWPC) | Whole-atmosphere/ionosphere coupled model | netCDF | G |
| GOES SEISS/MAG/EXIS/SUVI, SWFO CCOR-1 | see Satellites | A G | NESDIS | Space-weather instruments on GOES-R and SWFO | netCDF, FITS | P/S |

## 10. Other

| Dataset | Location(s) | Cloud | LO | Description | Format | Shape |
|---|---|---|---|---|---|---|
| UAS OSSE nature run (CONUS) | `noaa-gsl-experimental-pds/uas-osse-nature-run-conus/` (verified) | A | OAR (GSL) | Nature run for uncrewed-aircraft observing system simulation experiments | netCDF? | G |
| NOAA NODD Kerchunk refs | `noaa-nodd-kerchunk-pds` | A | NOS (IOOS) | (see NWP) | JSON/Parquet | O |

### Third-party ARCO copies of NODD data (not NOAA-managed, useful for comparison)
dynamical.org Icechunk Zarr (`dynamical-noaa-{gfs,gefs,hrrr,mrms,refs,rrfs,rrfs-ens,rtma,urma}`), Atmoscale `nexrad-arco` (NEXRAD L2 in Zarr v3/Icechunk), `hrrrzarr` (Univ. Utah), the `noaa-wcsd-zarr-pds` NCEI Zarr, and the existing `arraylake/` Icechunk repos in `noaa-oar-cefi-regional-mom6-pds`.

---

## Candidates per use case

**1. NWP research & testing**
- Radar for verification and DA: **MRMS** (`noaa-mrms-pds`, GRIB2 mosaics, the easiest to ingest), **NEXRAD L2** (`unidata-nexrad-level2`; polar volumes, harder; compare with Atmoscale `nexrad-arco`), **MYRORSS** (multi-year 3-D radar reanalysis).
- Models beyond HRRR: GFS/GEFS, RRFS/REFS (operational Oct 2026), RAP, **AI models** (`noaa-nws-graphcastgfs-pds` EAGLE/AIGFS, `noaa-nws-fourcastnetgfs-pds`, `noaa-oar-mlwp-data` AIWP), GEFSv12 reforecast and GEFSv13 replay.
- Test harness data: `noaa-ufs-regtests-pds`, `noaa-ufs-gdas-pds`, `noaa-epic-global-release-pds`, RTMA/URMA as analysis truth.

**2. Deep sea mining**
- **`gs://noaa-deep-sea-minerals`** (Marine Critical Minerals): multibeam, SAS and CathX imagery already published as COGs, plus raw survey data. This is the direct match.
- `noaa-ocs-nationalbathymetry-pds`, `noaa-ocs-hydrodata-pds` (STAC catalog), `noaa-dcdb-bathymetry-pds`, `noaa-s102-pds`, ETOPO.
- Context: World Ocean Database profiles and `noaa-passive-bioacoustic` for environmental baselines.

**3. Instrument sensor onboarding & validation** ("NOAA observing-system instrument data")
- **GOES-R instrument-level L1b** (ABI radiances, GLM, SEISS, MAG, EXIS, SUVI) and **JPSS RDR/SDR** (ATMS, CrIS, VIIRS, OMPS). These are the satellite instruments themselves, and the most obvious "observing system instrument" data.
- **NNJA** `noaa-reanalyses-pds/observations/reanalysis/*`: per-instrument archives (AMSU-A, ATMS, CrIS, IASI, GPS-RO, conventional). Ideal for showing many instruments with one ingest pattern.
- In-situ instrument networks: NEXRAD L2 (radar), CORS GNSS (RINEX), Global Drifter Program, PMEL KEO/Papa moorings, WOD (CTD/XBT/Argo/glider), NCEI water-column sonar (EK60/EK80).
- Easiest first targets: GOES ABI L1b or GLM (one netCDF per scan, well-defined grid) or PMEL KEO/Papa (small netCDF time series).

**4. Partner / commercial data processed externally**
- **Himawari-8/9 (JMA)** and **GK-2A (KMA)**: foreign-agency satellite data re-hosted by NOAA.
- **Crowdsourced bathymetry** (IHO DCDB, data from commercial and volunteer vessels) and **WCSD** (includes industry vessels such as Fugro).
- CEFI and ECCOFS (university/Fathom Science partnerships), AIWP (CIRA), and TC PRIMED (CIRA). Commercial GNSS-RO is in the NNJA `gps/` folder, but whether commercial RO is included is a guess (unverified). No ECMWF data is published under NODD. ECMWF only appears in the registry through dynamical.org.

**5. Ocean video monitoring**
- **NEFSC HabCam** (`gs://nmfs_odp_nefsc/HabCam/2022/images` + metadata): towed-camera seafloor imagery.
- **AFSC MACE salmon/pollock object detection** (`gs://nmfs_odp_afsc/RACE/MACE/...`): annotated camera imagery for ML.
- `gs://noaa-deep-sea-minerals/data_products/cathx_cog` (seafloor camera mosaics). SWFSC "Video Survey Data" exists but has only test files today. No true video streams were found on NODD.

**6. Fisheries survey data**
- **Water-column sonar** (`noaa-wcsd-pds` raw + `noaa-wcsd-zarr-pds` Zarr): large and already Zarr-shaped, so a strong Icechunk demo.
- **NMFS ODP buckets** (`nmfs_odp_afsc` RACE/GAP trawl surveys, `nmfs_odp_nefsc`, `nmfs_odp_swfsc`, `nmfs_odp_pifsc`) for tabular survey catches. These fit Iceberg.
- **CEFI regional MOM6** (already has Arraylake/Icechunk repos in its bucket) and **passive acoustic monitoring** (`noaa-passive-bioacoustic`).
