"""True-color full-disk image from noaa-ocio-poc/goes19 (recipe from the GOES-16 notebook)."""
import sys, time
import arraylake as al, matplotlib.pyplot as plt, numpy as np, xarray as xr, zarr

zarr.config.set({"async.concurrency": 64})
when = sys.argv[1] if len(sys.argv) > 1 else "2026-12-14T17:00"
repo = al.Client().get_repo("noaa-ocio-poc/goes19")
ds = xr.open_zarr(repo.readonly_session("main").store, chunks=None)
t0 = time.time()
sl = ds[["CMI_C01", "CMI_C02", "CMI_C03"]].sel(t=when, method="nearest").load()
print(f"loaded t={sl.t.values} in {time.time()-t0:.1f}s")

blue, red, veggie = sl["CMI_C01"], sl["CMI_C02"], sl["CMI_C03"]  # 0.47, 0.64, 0.86 um
green = 0.45 * red + 0.10 * veggie + 0.45 * blue                  # synthetic green
rgb = np.dstack([red, green, blue]).clip(0, 1) ** (1 / 2.2)       # gamma correction
rgb = np.nan_to_num(rgb)[::2, ::2]                                # 4 km for plotting

fig, ax = plt.subplots(figsize=(8, 8), facecolor="black")
ax.imshow(rgb, interpolation="antialiased"); ax.axis("off")
ax.set_title(f"GOES-19 True Color (ABI L2 MCMIP Full Disk)  {np.datetime_as_string(sl.t.values, unit='m')} UTC\n"
             "virtual Zarr: noaa-ocio-poc/goes19", color="white", fontsize=10)
plt.tight_layout(); out = "goes19_true_color.png"
plt.savefig(out, dpi=120, facecolor="black"); print("saved", out)
