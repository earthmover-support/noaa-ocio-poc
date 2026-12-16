"""Plot true-colour frames: one decoded from a tow video via the h264 codec, and one
annotated clip frame with its human-drawn boxes. Writes cover/*.png."""

import io
import json
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import numpy as np
import obstore
from PIL import Image

from h264_zarr import H264Codec
from movparse import PREFIX, store

st = store()
COLORS = {"Salmon": "#ff4d6d", "Pollock": "#4dd2ff"}

# 1. A tow-video frame through the codec (the bytes a virtual chunk would point at)
layout = json.load(open("layout.json"))
r = next(x for x in layout if x["path"].endswith("tow16/REC_0005.MOV"))
frame = int(sys.argv[1]) if len(sys.argv) > 1 else 9000
first, n, off, ln = next(run for run in r["runs"] if run[0] <= frame < run[0] + run[1])
data = bytes(obstore.get_range(st, r["path"], start=off, length=ln))
rgb = H264Codec(avcc=bytes.fromhex(r["avcc"])).decode_chunk(data, (n, 720, 1280, 3))[frame - first]
fig, ax = plt.subplots(figsize=(12.8, 7.2), dpi=100)
ax.imshow(rgb)
ax.set_title(f"tow16 REC_0005 frame {frame} (h264 codec, BT.601 limited)")
ax.axis("off")
fig.savefig("cover/tow_frame.png", bbox_inches="tight")
print("wrote cover/tow_frame.png")

# 2. An annotated clip frame with human boxes
clip = "2019_t21_vid16_8848_8907"
j = json.loads(bytes(obstore.get(st, f"{PREFIX}annotated_data/{clip}/{clip}.json").bytes()))
cats = {c["id"]: c["name"] for c in j["categories"]}
img = j["images"][30]
fname = img["file_name"].split("/")[-1]
png = Image.open(io.BytesIO(bytes(obstore.get(st, f"{PREFIX}annotated_data/{clip}/frames/{fname}").bytes())))
fig, ax = plt.subplots(figsize=(12.8, 7.2), dpi=100)
ax.imshow(np.asarray(png.convert("RGB")))
for a in j["annotations"]:
    if a["image_id"] != img["id"]:
        continue
    name = cats[a["category_id"]]
    x, y, w, h = a["bbox"]
    ax.add_patch(mpatches.Rectangle((x, y), w, h, fill=False, lw=1.5, ec=COLORS.get(name, "#ffd166")))
ax.set_title(f"{clip} {fname} (human annotations: salmon red, pollock blue)")
ax.axis("off")
fig.savefig("cover/annotated_frame.png", bbox_inches="tight")
print("wrote cover/annotated_frame.png")
