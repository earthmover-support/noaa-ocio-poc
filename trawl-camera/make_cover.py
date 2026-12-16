"""Cover clip for the Exchange listing: a few seconds of tow video decoded with the
h264 codec from the same byte ranges the virtual chunks point at.
Writes cover/trawl-camera.mp4, cover/trawl-camera.gif and cover/trawl-camera.jpg."""

import json
import sys

import av
import numpy as np
import obstore
from PIL import Image

from h264_zarr import H264Codec
from movparse import store

FILE = "tow16/REC_0005.MOV"
START = int(sys.argv[1]) if len(sys.argv) > 1 else 9000  # run-aligned
SECONDS = int(sys.argv[2]) if len(sys.argv) > 2 else 3
GIF_W, GIF_FPS = 480, 10

st = store()
r = next(x for x in json.load(open("layout.json")) if x["path"].endswith(FILE))
codec = H264Codec(avcc=bytes.fromhex(r["avcc"]))
frames = []
for first, n, off, ln in r["runs"]:
    if START <= first < START + SECONDS * 30:
        data = bytes(obstore.get_range(st, r["path"], start=off, length=ln))
        frames.extend(codec.decode_chunk(data, (n, 720, 1280, 3)))
print(len(frames), "frames")

# MP4: H.264, yuv420p, 30 fps, 1280x720
with av.open("cover/trawl-camera.mp4", "w") as out:
    s = out.add_stream("libx264", rate=30)
    s.width, s.height, s.pix_fmt = 1280, 720, "yuv420p"
    s.options = {"crf": "23", "preset": "slow"}
    for f in frames:
        for pkt in s.encode(av.VideoFrame.from_ndarray(f, format="rgb24")):
            out.mux(pkt)
    for pkt in s.encode():
        out.mux(pkt)

# GIF: GIF_W px wide at GIF_FPS, one shared adaptive palette
small = [Image.fromarray(f).resize((GIF_W, GIF_W * 720 // 1280), Image.LANCZOS) for f in frames[:: 30 // GIF_FPS]]
palette = small[len(small) // 2].quantize(colors=256, method=Image.Quantize.MEDIANCUT)
gif = [im.quantize(palette=palette, dither=Image.Dither.FLOYDSTEINBERG) for im in small]
gif[0].save("cover/trawl-camera.gif", save_all=True, append_images=gif[1:], duration=1000 // GIF_FPS, loop=0, optimize=True)

# Still: the middle frame
Image.fromarray(frames[len(frames) // 2]).save("cover/trawl-camera.jpg", quality=90)
print("wrote cover/trawl-camera.{mp4,gif,jpg}")
