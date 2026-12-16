# Hand-off: virtual ingest of AFSC trawl-camera video into Icechunk

Written 2026-12-15. The work so far was research only: nothing has been ingested, no bucket config exists, and no code exists yet.

## Context

We are building an Arraylake demo for NOAA OCIO's "Prototype Use Cases" deck. This task covers the **Ocean Video Monitoring** card ("Ship video, AI + manual analysis, archive data and products"). The broader project plan is `../PLAN.md` (section 5), and `../NODD_DATASETS.md` catalogues NOAA open data.

- Arraylake org: `noaa-ocio-poc`. Repos for the other use cases already live there.
- The Earthmover marketplace has nothing relevant. Searches for video, camera and imagery found no ocean video, so we ingest this ourselves.
- The goal is breadth and an impressive demo, not completeness.

## The dataset

AFSC MACE "salmon and pollock object detection": `gs://nmfs_odp_afsc/RACE/MACE/salmon_pollock_object_detection/`. It is a public GCS bucket (NOAA NODD), so read it anonymously, e.g. `obstore.store.GCSStore("nmfs_odp_afsc", skip_signature=True)`, or over HTTPS at `https://storage.googleapis.com/nmfs_odp_afsc/...`.

It holds camera video from inside trawl nets in the Alaska commercial pollock fishery, used to train salmon-bycatch detectors. Paper: Wilson et al. 2025, ICES JMS, https://doi.org/10.1093/icesjms/fsaf168. Read `documentation/data_info.txt`, `model_info.txt` and `coco_format.txt` in the bucket first.

| Folder | Files | Size | Contents |
|---|---|---|---|
| `tow_data/videos/tow{16,18,20}/REC_00NN.MOV` | 52 (17 / 15 / 20 per tow) | 36.0 GB | Full tow video, about 10 min per file |
| `tow_data/1_best_detections/tow*/T*_REC_00NN.csv` | 52 | 7.5 GB | YOLO11n detections on every frame of each video (AI analysis) |
| `tow_data/1_salmon-only_detections/` | 1 | 0.1 GB | Salmon-only model detections (tow16, file 17) |
| `annotated_data/<year>_t<tow>_vid<n>_<f0>_<f1>/` | 184 clips, 17,184 files | 29.4 GB | Human-annotated frames as PNG plus a custom COCO JSON per clip (manual analysis) |
| `models/` | 46 | 1.0 GB | YOLO11, YOLO12 and EfficientDet weights |

## Primary task: virtual Icechunk repo of the tow videos

### What we verified about the video (ffprobe on `tow16/REC_0001.MOV`)

- **Container:** QuickTime MOV, `major_brand=qt`, written by a "HDDVR-Mobius" recorder (`original_format=DVR-CD`), `creation_time=2019-06-19T17:34:58Z`.
- **Video track:** H.264 Main profile, `avc1` (AVCC: length-prefixed NAL units, with SPS/PPS in the `avcC` box, not in-band). 1280×720, yuv420p, 30 fps constant, 7.9 Mb/s. 601.1 s, 18,033 frames. `avcC` extradata is 27 bytes.
- **GOP:** a keyframe every 15 frames (0.5 s). The rest are P-frames, with **no B-frames** (`has_b_frames=0`).
- **Audio track:** PCM s16le (`sowt`), interleaved with the video.
- **Interleave layout (key finding):** in the first 20 s, the video samples sit in contiguous byte runs of **exactly 30 frames (1 s)**. **Every run starts with a keyframe.** All non-video bytes (audio) fall between runs.

### Why this makes a virtual ingest feasible

A virtual chunk must be a single contiguous byte range that decodes on its own. Each 30-frame run is one, because it starts on a keyframe and P-frames reference only earlier frames within the run. So:

- **Chunk:** one per run, chunk shape `(30, 720, 1280, 3)` uint8 along `time`.
- **Reference:** the chunk is a virtual ref `(file URL, offset, length)` to the run's byte range.
- **Codec config:** the codec gets the `avcC` SPS/PPS.

Then the 52 files become about 940,000 frames (about 2.6 TB if decoded), backed by NOAA's 36 GB, with nothing copied.

No existing Zarr codec decodes H.264, so **a custom, decode-only Zarr v3 codec is required**. A precedent is Sanctsound's FLAC audio codec, `flac-numcodecs @ git+https://github.com/ianhi/flac-numcodecs@zarr3-flac-codec-2026-10-19` (unreleased). The `noaa-ocio-poc/sanctsound` repo uses it.

### Step 1: verify the layout across all 52 files (cheap, do this first)

Parse each file's `moov` sample tables (`stsz`, `stco`/`co64`, `stsc`, `stss`) with a small MOV parser, or with ffprobe `-show_entries packet=pts_time,flags,size,pos`. Note that a full ffprobe packet scan reads the whole file over HTTP, so parsing `moov` is much cheaper. Confirm and record:

- [ ] **Run boundaries:** every contiguous run of video samples starts with a sync sample (`stss`). Record the run lengths: expect 30, with a shorter final run per file.
- [ ] **Decoder header:** the `avcC` (SPS/PPS) bytes are identical in all 52 files. If they differ, options are one array per file or group, or a codec config keyed per file. Report this back before choosing.
- [ ] **Shape:** the resolution, frame rate and pixel format are identical across files.
- [ ] **Timing:** sample durations are constant (CFR) and there are no edit lists (`elst`) that shift timing.
- [ ] **Tow continuity:** the files within a tow are consecutive in time. Use `creation_time` per file, and check for gaps or overlaps between REC_000N and REC_000N+1.

**Stop and report** if any of these fails in a way that breaks the "one run = one decodable chunk" design.

### Step 2: the codec

- **Library:** decode-only Zarr v3 `BytesBytes` or `ArrayBytes` codec, e.g. `h264-numcodecs` or similar. Write it as a standalone package in this directory to begin with.
- **Config:** `avcC` extradata (base64), width, height, and the output format.
- **Decoding:** split the chunk bytes into AVCC length-prefixed NAL units and feed them to libavcodec via PyAV. Use the `avcC` as extradata, or convert to Annex-B with SPS/PPS prepended. Return `(n_frames, 720, 1280, 3)` uint8. `encode` can raise `NotImplementedError` (read-only).
- **Colour:** decoding H.264 is bit-exact, but converting YUV to RGB is a choice. Fix the matrix and range explicitly (check the SPS VUI; BT.601 limited range is a likely default for this DVR) and record it in the codec config and array attrs. Alternatively, store `Y`, `Cb` and `Cr` as separate arrays to stay lossless relative to the stream; that is a design question for the user.
- **Short final run:** each file's last run has fewer than 30 frames. Use uneven chunk sizes along `time`, enabled with `zarr.config.set({"array.rectilinear_chunks": True})` as Sanctsound does. The alternative is the regular chunk grid with padding, but a short run can't be padded virtually, so uneven chunks are probably needed. Check how Sanctsound's arrays are declared.

### Step 3: build the repo

- **Bucket config:** gs, anonymous, for `nmfs_odp_afsc`, plus a public virtual chunk access policy. This follows the Sanctsound pattern in `../sanctsound/copy_store.py` `do_import()`:
  ```python
  c.create_bucket_config(org=ORG, nickname="nmfs-odp-afsc", uri="gs://nmfs_odp_afsc", auth_config={"method": "anonymous"})
  c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname="nmfs-odp-afsc", subprefix="", public=True)
  ```
- **Repo:** suggested name `noaa-ocio-poc/trawl-camera-video`; confirm with the user. Use one group per tow (`tow16`, `tow18`, `tow20`) or one array with a `tow` dimension. Groups are simpler because tows differ in length.
- **Arrays per group:**
  - `video (time, y, x, rgb)` with virtual chunks
  - `time` coordinate: the per-frame timestamp from `creation_time` plus the sample times
  - `source_file` and `frame_in_file` coordinates, so frames can be joined to the detection CSVs, which index frames per file
- **Ingest method:** write the virtual refs directly with `icechunk` (`store.set_virtual_refs` / `set_virtual_ref`) after creating the array metadata with zarr. VirtualiZarr has no MOV reader, so this is hand-built. Use the `icechunk-datacube-ingestion` skill for the general flow and record progress in `INGESTION-PROGRESS.md` here.
- **Metadata:** CF-ish attrs, source URLs, DOI, licence. NOAA data is public domain; we use CC0 for listings.

### Step 4: validate

- [ ] **Pixel match:** for several frames, including first, middle and last of a run, first of a file and the final short run, decode the frame directly from the MOV with PyAV/ffmpeg and assert exact equality with the Icechunk read. Use the same YUV to RGB conversion on both sides.
- [ ] **Frame count:** the total number of frames per tow equals the sum of `nb_frames` over its files.
- [ ] **Timing:** report the time to read one frame and one second of video from Icechunk.

## Secondary tasks (same use case; do after the primary task or hand to another agent)

1. **Iceberg tables** in a new namespace, e.g. `video_monitoring`; confirm the name with the user. Copy the pattern of `../fisheries/common.py` (`catalog`, `write` with a full-refresh overwrite, `report_qc`, microsecond timestamps, day/identity partitions).
   - `mace_tow_detections`: from `tow_data/1_best_detections`, 7.5 GB of CSV, probably tens of millions of rows.
     - The CSVs have **no header**. Columns look like `frame, ?, class, confidence, x1, y1, x2, y2` (normalised 0–1). Some trailing values are empty.
     - Work out the column meanings from the paper or the code linked from it. Add `tow` and `source_file`.
     - Partition by tow.
   - `mace_annotations`: flatten the COCO JSONs. One row per box: `clip, frame, category, bbox, area, track_id, clustered, poor_visibility, occluded, keyframe`.
     - The category list in the JSONs (Pollock, Salmon, Herring, Fish, Shark, …) differs from `coco_format.txt`, which lists only pollock and salmon. Use the JSON.
     - The `file_name` URLs in the JSON point at `.../data/...`, but the files are actually under `.../annotated_data/...`.
   - `mace_frames`: one row per annotated frame, with its `cvat_tags`.
2. **Annotated clip frames (29 GB of PNG):** each PNG is a whole image, so it could be a virtual chunk via an `imagecodecs` PNG codec, if zarr 3 plus Icechunk accept it. Test that first. Otherwise write the frames natively. Use one group per clip, in the same repo as the videos or a separate one; ask the user.
3. **Exchange listing** for each new repo or namespace, on the private exchange https://app.earthmover.io/noaa-ocio-poc/exchange/noaa-ocio-poc:
   - Add an entry to `LISTINGS` in `../exchange_listings.py` and run it. It is published, free and CC0, and skips existing slugs.
   - **Cover image:** for example a frame with salmon and pollock detection boxes drawn on it. Upload it to `s3://arraylake-static-production/marketplace-listings/noaa-ocio-poc/<slug>.<ext>` (AWS profile `AdministratorAccess-842143331303`, `Cache-Control: public, max-age=86400`). Set it as `thumbnail_url` (`https://static.earthmover.io/marketplace-listings/noaa-ocio-poc/...`). The user may need to run `aws sso login --profile AdministratorAccess-842143331303`.
4. **Update `../PLAN.md` section 5** as each step is completed.

## Environment and rules

- **Python environment:** use a uv project per dataset; create `pyproject.toml` here with `arraylake`, `icechunk`, `zarr`, `xarray`, `obstore`, `av` (PyAV), `numpy`. `../deep-sea-mining` is the general env used so far, and `../fisheries` has `arraylake[iceberg]`. ffmpeg and ffprobe are installed through Homebrew.
- **Object storage:** always use `obstore`, never `fsspec`/`s3fs`. For Arraylake buckets prefer `client.get_obstore_for_bucket()`.
- **Packages:** installing unreleased packages from git (e.g. via `uv run --with "pkg @ git+..."`) was blocked by the auto-mode permission check earlier in this project. Ask the user before relying on that, or vendor the codec locally.
- **Compute:** check with the user before starting any Dask or Coiled cluster. The virtual ingest should be small: it only reads `moov` boxes, so it can run locally.
- **Git and GitHub:** never open PRs or issues, or comment on them, without explicit in-the-moment consent. No `Co-Authored-By` or other attribution trailers in commits.
- **Arraylake API notes:**
  - The REST API is at `https://api.earthmover.io` via `arraylake.api_utils.ArraylakeHttpClient` (see `../exchange_listings.py`).
  - A subscription repo cannot back a listing.
  - Iceberg namespaces can't be renamed, so pick names carefully.

## Decisions (2026-12-15)

- The annotated frames go in the **same Icechunk repo** as the videos.
- The Exchange listing must say that this is a use case for **Icechunk 3 data collections**.
- **Codec first:** get the H.264 codec working before deciding where its code lives.

## Open questions for the user

- Repo name (suggested `noaa-ocio-poc/trawl-camera-video`).
- Whether frames are stored as RGB with a fixed colour matrix, or as Y/Cb/Cr planes.
- Where the codec should live: a local package, or a repo on GitHub (decide once it works).
- The Iceberg namespace name.
