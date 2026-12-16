"""Minimal QuickTime/MP4 `moov` parser: reads only box headers and the moov box.

Gives, per track, the sample table resolved to (offset, size, is_sync) per sample,
plus the avcC extradata and basic timing.
"""

from __future__ import annotations

import datetime as dt
import struct
from dataclasses import dataclass, field

import numpy as np
import obstore
from obstore.store import GCSStore

BUCKET = "nmfs_odp_afsc"
PREFIX = "RACE/MACE/salmon_pollock_object_detection/"
EPOCH_1904 = dt.datetime(1904, 1, 1, tzinfo=dt.timezone.utc)
CONTAINERS = {b"moov", b"trak", b"mdia", b"minf", b"stbl", b"edts", b"dinf", b"udta"}


def store() -> GCSStore:
    return GCSStore(BUCKET, skip_signature=True)


@dataclass
class Track:
    handler: str = ""
    timescale: int = 0
    duration: int = 0
    width: int = 0
    height: int = 0
    codec: str = ""
    avcc: bytes = b""
    stsd_entry: bytes = b""
    elst: list = field(default_factory=list)
    stts: list = field(default_factory=list)  # (count, delta)
    stss: np.ndarray | None = None  # 1-based sync sample numbers
    stsz: np.ndarray | None = None
    stsc: list = field(default_factory=list)  # (first_chunk, samples_per_chunk, desc_idx)
    chunk_offsets: np.ndarray | None = None
    ctts: list | None = None

    def sample_offsets(self) -> np.ndarray:
        n = len(self.stsz)
        offs = np.empty(n, dtype=np.int64)
        nchunks = len(self.chunk_offsets)
        s = 0
        for i, (first, per, _) in enumerate(self.stsc):
            last = self.stsc[i + 1][0] - 1 if i + 1 < len(self.stsc) else nchunks
            for c in range(first - 1, last):
                pos = int(self.chunk_offsets[c])
                for _ in range(per):
                    offs[s] = pos
                    pos += int(self.stsz[s])
                    s += 1
        assert s == n, (s, n)
        return offs

    def sync_mask(self) -> np.ndarray:
        n = len(self.stsz)
        if self.stss is None:
            return np.ones(n, bool)
        m = np.zeros(n, bool)
        m[self.stss - 1] = True
        return m


@dataclass
class Movie:
    path: str
    size: int
    creation_time: dt.datetime | None = None
    timescale: int = 0
    duration: int = 0
    moov_offset: int = 0
    mdat_offset: int = 0
    mdat_end: int = 0
    tracks: list[Track] = field(default_factory=list)

    @property
    def video(self) -> Track:
        return next(t for t in self.tracks if t.handler == "vide")


def _boxes(buf: bytes, start: int = 0, end: int | None = None):
    end = len(buf) if end is None else end
    p = start
    while p + 8 <= end:
        size, typ = struct.unpack(">I4s", buf[p : p + 8])
        hdr = 8
        if size == 1:
            size = struct.unpack(">Q", buf[p + 8 : p + 16])[0]
            hdr = 16
        elif size == 0:
            size = end - p
        yield typ, p + hdr, p + size
        p += size


def _parse_container(buf, start, end, movie: Movie, track: Track | None):
    for typ, b, e in _boxes(buf, start, end):
        if typ == b"trak":
            t = Track()
            movie.tracks.append(t)
            _parse_container(buf, b, e, movie, t)
        elif typ in CONTAINERS:
            _parse_container(buf, b, e, movie, track)
        elif typ == b"mvhd":
            v = buf[b]
            if v == 1:
                ct, _, ts, dur = struct.unpack(">QQIQ", buf[b + 4 : b + 32])
            else:
                ct, _, ts, dur = struct.unpack(">IIII", buf[b + 4 : b + 20])
            movie.creation_time = EPOCH_1904 + dt.timedelta(seconds=ct)
            movie.timescale, movie.duration = ts, dur
        elif track is None:
            continue
        elif typ == b"hdlr":
            track.handler = track.handler or buf[b + 8 : b + 12].decode()
        elif typ == b"mdhd":
            v = buf[b]
            if v == 1:
                track.timescale, track.duration = struct.unpack(">IQ", buf[b + 20 : b + 32])
            else:
                track.timescale, track.duration = struct.unpack(">II", buf[b + 12 : b + 20])
        elif typ == b"elst":
            v, n = buf[b], struct.unpack(">I", buf[b + 4 : b + 8])[0]
            p = b + 8
            for _ in range(n):
                if v == 1:
                    d, mt = struct.unpack(">Qq", buf[p : p + 16])
                    p += 16
                else:
                    d, mt = struct.unpack(">Ii", buf[p : p + 8])
                    p += 8
                rate = struct.unpack(">i", buf[p : p + 4])[0] / 65536
                p += 4
                track.elst.append((d, mt, rate))
        elif typ == b"stsd":
            # first sample entry
            entry_size, fmt = struct.unpack(">I4s", buf[b + 8 : b + 16])
            eb = b + 8
            track.codec = fmt.decode(errors="replace")
            track.stsd_entry = bytes(buf[eb : eb + entry_size])
            if track.handler == "vide" or fmt in (b"avc1", b"avc3"):
                track.width, track.height = struct.unpack(">HH", buf[eb + 32 : eb + 36])
                # children start after 86-byte visual sample entry
                for ctyp, cb, ce in _boxes(buf, eb + 86, eb + entry_size):
                    if ctyp == b"avcC":
                        track.avcc = bytes(buf[cb:ce])
        elif typ == b"stts":
            n = struct.unpack(">I", buf[b + 4 : b + 8])[0]
            a = np.frombuffer(buf[b + 8 : b + 8 + 8 * n], ">u4").reshape(-1, 2)
            track.stts = [tuple(map(int, r)) for r in a]
        elif typ == b"ctts":
            n = struct.unpack(">I", buf[b + 4 : b + 8])[0]
            track.ctts = np.frombuffer(buf[b + 8 : b + 8 + 8 * n], ">u4").reshape(-1, 2).tolist()
        elif typ == b"stss":
            n = struct.unpack(">I", buf[b + 4 : b + 8])[0]
            track.stss = np.frombuffer(buf[b + 8 : b + 8 + 4 * n], ">u4").astype(np.int64)
        elif typ == b"stsz":
            fixed, n = struct.unpack(">II", buf[b + 4 : b + 12])
            if fixed:
                track.stsz = np.full(n, fixed, np.int64)
            else:
                track.stsz = np.frombuffer(buf[b + 12 : b + 12 + 4 * n], ">u4").astype(np.int64)
        elif typ == b"stsc":
            n = struct.unpack(">I", buf[b + 4 : b + 8])[0]
            a = np.frombuffer(buf[b + 8 : b + 8 + 12 * n], ">u4").reshape(-1, 3)
            track.stsc = [tuple(map(int, r)) for r in a]
        elif typ == b"stco":
            n = struct.unpack(">I", buf[b + 4 : b + 8])[0]
            track.chunk_offsets = np.frombuffer(buf[b + 8 : b + 8 + 4 * n], ">u4").astype(np.int64)
        elif typ == b"co64":
            n = struct.unpack(">I", buf[b + 4 : b + 8])[0]
            track.chunk_offsets = np.frombuffer(buf[b + 8 : b + 8 + 8 * n], ">u8").astype(np.int64)


def read_movie(path: str, st: GCSStore | None = None) -> Movie:
    st = st or store()
    size = obstore.head(st, path)["size"]
    movie = Movie(path=path, size=size)
    pos = 0
    moov = None
    while pos < size:
        hdr = bytes(obstore.get_range(st, path, start=pos, length=min(16, size - pos)))
        bsize, typ = struct.unpack(">I4s", hdr[:8])
        if bsize == 1:
            bsize = struct.unpack(">Q", hdr[8:16])[0]
        elif bsize == 0:
            bsize = size - pos
        if typ == b"moov":
            movie.moov_offset = pos
            moov = bytes(obstore.get_range(st, path, start=pos, length=bsize))
        elif typ == b"mdat":
            movie.mdat_offset = pos
            movie.mdat_end = pos + bsize
        pos += bsize
    if moov is None:
        raise ValueError(f"no moov in {path}")
    _parse_container(moov, 0, len(moov), movie, None)
    return movie


def video_runs(movie: Movie, complete_only: bool = True):
    """Contiguous byte runs of video samples: list of (first_sample, n, offset, length).

    The HDDVR recorder indexes 2-3 trailing frames per full-length file whose bytes
    were never written (they run past the end of `mdat`). With complete_only, runs
    that do not lie entirely inside `mdat` are dropped.
    """
    v = movie.video
    offs = v.sample_offsets()
    sizes = v.stsz
    breaks = np.nonzero(offs[1:] != offs[:-1] + sizes[:-1])[0] + 1
    starts = np.concatenate([[0], breaks])
    ends = np.concatenate([breaks, [len(offs)]])
    runs = [
        (int(s), int(e - s), int(offs[s]), int(offs[e - 1] + sizes[e - 1] - offs[s]))
        for s, e in zip(starts, ends)
    ]
    if complete_only:
        runs = [r for r in runs if movie.mdat_offset < r[2] and r[2] + r[3] <= movie.mdat_end]
    return runs
