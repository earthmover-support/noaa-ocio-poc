# Ingestion progress: trawl-camera video

See `HANDOFF.md` for the plan and decisions.

## Step 1: layout of all 52 MOV files (done 2026-12-15)

`check_layout.py` parses only each file's `moov` (via `movparse.py`) and writes `layout.json`, which holds the per-file runs: `(first_frame, n_frames, offset, length)`.

| Check | Result |
|---|---|
| Codec and `avcC` | `avc1`, the same 27-byte `avcC` in all 52 files |
| Shape | 1280×720 in all files; decodes as `yuv420p` |
| Timing | timescale 30000, every sample delta 1000 (30 fps CFR), no `elst`, no `ctts` |
| GOP | IDR every 15 frames in all files |
| Runs | every run starts on a sync sample; runs are increasing and non-overlapping |
| Run lengths | all 30, except the final run of the 3 tow-final files (18, 11, 13) |

**Data defect: phantom trailing frames.** In each of the 49 full-length (10 min) files, the sample table indexes 2–3 trailing frames (one final run) whose bytes are not in the file: the run starts at or just before the end of `mdat`, so its data would overlap `moov`. ffmpeg also decodes nothing past the last complete run. `movparse.video_runs` drops runs that do not lie wholly inside `mdat`. This leaves 146 of 915,878 indexed frames dropped.

| Tow | Files | Frames (complete) |
|---|---|---|
| tow16 | 17 | 302,381 |
| tow18 | 15 | 266,833 |
| tow20 | 20 | 346,518 |
| **Total** | 52 | **915,732** (about 8.5 h; 2.5 TB as RGB) |

**Timestamps: `creation_time` is the file's end, not its start (resolved 2026-12-15).** The DVR burns a clock into the frame. In tow16/REC_0005, frame 9000 shows `06/19/2019 18:09:57`, and `creation_time` (18:14:58) − 601 s + 300 s = 18:09:57. So file start = `creation_time − duration`. That makes the tow-final files line up too: tow16 REC_0017 starts at 20:12:40 − 463.4 s ≈ 20:04:57, right after REC_0016's last frame. The overlay and `mvhd` use the same clock. It is still unknown whether that clock is UTC or ship-local time; the `Z` in ffprobe's output is not evidence either way.

## Step 2: codec (prototype done and verified 2026-12-15)

`h264-zarr/` (package `h264_zarr`, formerly `h264codec.py`) holds `H264Codec`, a decode-only Zarr v3 `ArrayBytesCodec` registered as `"h264"`.

- **Config:** `avcc` (base64), `output` (`"rgb"` or `"y"`), and for RGB a fixed `color` block: `bt601`, `limited`, `nearest`.
- **Decoding:** a chunk is AVCC NAL units. The codec converts them to Annex-B, prepends SPS/PPS and decodes with PyAV/libavcodec. YUV→RGB is done in numpy, so it doesn't depend on the ffmpeg version.
- **Colour source:** the SPS has no colour description (unspecified matrix, range and primaries; `yuv420p`, not `yuvj`). BT.601 limited range is our choice, not something the stream records.
- **Chunk grid:** chunks are uneven along time (`zarr.config.set({"array.rectilinear_chunks": True})`), one chunk per run.

`test_codec_local.py <layout idx> <local MOV>` builds a local Icechunk repo with virtual refs to `gs://nmfs_odp_afsc/...` (anonymous GCS container). It checks every frame's luma, plus RGB at run, GOP and file edges, against a full sequential PyAV decode of the downloaded file:

- tow16/REC_0001: 18,030/18,030 frames match exactly.
- tow20/REC_0020 (tow-final, 18-frame short run): 3,948/3,948 frames match exactly.

**Read speed from a laptop:** one frame or one 30-frame chunk takes about 1 s:

| Stage | Time |
|---|---|
| GCS fetch (~1 MB) | 0.6 s |
| H.264 decode | 0.14 s |
| numpy RGB conversion | 0.58 s, easy to speed up |

**Icechunk API notes (2.4.2):**
- `authorize_virtual_chunk_access` needs `ic.Credentials.Gcs(ic.gcs_credentials(anonymous=True))`.
- Container: `ic.VirtualChunkContainer("gs://nmfs_odp_afsc/", ic.gcs_store())`.

**Duplicate second at every file boundary.** Each file's first run (frames 0–29) is byte-identical to the previous file's last complete run. This was checked at all 49 boundaries; the clock overlay shows the same second in both files. The repo skips the repeat. Files start exactly 600 s apart with no drift (checked on the overlay), so frame times are first file's start + 600 s × file index + frame / 30. Each file's own `creation_time` agrees to within 1.5 s.

## Step 3: repo (done 2026-12-15)

`build_repo.py create|write|verify`:
- **Bucket config:** `nmfs-odp-afsc` (`gs://nmfs_odp_afsc`, anonymous) with a public virtual chunk access policy.
- **Repo:** `noaa-ocio-poc/trawl-camera-video` (id `6b21d6dc5b351d224571768b`), `main` at commit `TV5PB4N267VEJ753WJT0`.
- **Groups:** `tow16`, `tow18`, `tow20`.
- **Arrays per group:** `video (time, y, x, rgb)` (h264 codec, uneven chunks, one per run), plus `time`, `source_file` and `frame_in_file`. Per-file metadata is in the group attrs.

| Tow | Frames | Chunks | Time (DVR clock) |
|---|---|---|---|
| tow16 | 301,901 | 10,064 | 2019-06-19 17:24:56 to 20:12:40 |
| tow18 | 266,413 | 8,881 | 2019-06-20 17:02:54 to 19:30:55 |
| tow20 | 345,948 | 11,532 | 2019-06-22 09:29:06 to 12:41:18 |
| **Total** | **914,262** | 30,477 | |

**Verification (step 4):** read via `al.Client().get_repo` and xarray. 18 frames (file starts and ends, tow ends, mid-tow) match the codec decode of the source byte range. `time` is strictly increasing. One frame takes about 0.8–1.4 s; one second of video about 0.8–1.1 s.

## Exchange listing (done 2026-12-15)

- **Listing:** `trawl-camera-video` ("Alaska Pollock Trawl Camera Video"), published on the private exchange. Defined in `../exchange_listings.py`, including the Icechunk 3 data collections note.
- **Cover:** `cover/trawl-camera.mp4`, uploaded to `https://static.earthmover.io/marketplace-listings/noaa-ocio-poc/trawl-camera-video.mp4` (`video/mp4`, max-age 86400). Made by `make_cover.py` from tow16 REC_0005 frames 9000–9089, decoded with the codec.

## Codec published (2026-12-15)

- **Repo:** https://github.com/earth-mover/h264-zarr (public), tag `v0.1.0`. Local checkout is `h264-zarr/`, which the trawl-camera project installs as an editable path dependency.
- **Install:** `pip install "h264-zarr @ git+https://github.com/earth-mover/h264-zarr@v0.1.0"`. This mirrors Sanctsound's `ianhi/flac-numcodecs` git install.
- **Registration:** `zarr.codecs` entry point `h264`, so readers don't need to import anything.
- **Tests:** 10 tests on a synthetic libx264 clip, with no network access.
- **Verified:** a clean env with only the pip line reads the live repo.
- **Linked from:**
  - repo root attrs `decoding` and `codec_url` (commit `5N535HK0RD81HT3GNNR0`)
  - the listing readme's "Reading it" section (PATCHed onto the existing listing)

## Next

- Speed up the RGB conversion.
- Find out whether the DVR clock is UTC or local time.
- Add the annotated clips (184 clips of PNG plus COCO JSON) to the same repo, then update the listing readme.
- Iceberg tables for detections and annotations (namespace name still to confirm).
