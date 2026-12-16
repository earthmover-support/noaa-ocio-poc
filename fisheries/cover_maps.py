"""Render the trawl/dredge survey cover images for the exchange listings from our own Iceberg tables.
Upload: aws s3 cp <png> s3://arraylake-static-production/marketplace-listings/noaa-ocio-poc/ (see PLAN.md)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import cartopy.crs as ccrs, cartopy.feature as cf
from arraylake import Client
OUT = str(__import__("pathlib").Path(__file__).resolve().parent.parent / "covers")
cat = Client().get_iceberg("noaa-ocio-poc")
def scan(ns, t, cols): return cat.load_table((ns, t)).scan(selected_fields=cols).to_pandas()

def base(extent, proj, title, sub):
    fig = plt.figure(figsize=(12, 9), dpi=100, facecolor="#0b1d2e")  # 4:3, no text (user preference)
    ax = fig.add_axes([0, 0, 1, 1], projection=proj, facecolor="#0b1d2e")
    ax.set_extent(extent, ccrs.PlateCarree())
    ax.set_adjustable("datalim")  # grow the map to fill the frame instead of letterboxing
    ax.spines["geo"].set_visible(False)
    ax.add_feature(cf.LAND.with_scale("50m"), facecolor="#22384d", edgecolor="none")
    ax.add_feature(cf.COASTLINE.with_scale("50m"), edgecolor="#5d7a96", linewidth=0.5)
    return fig, ax

# Trawl surveys: Alaska, West Coast, Northeast
a = scan("trawl_surveys", "afsc_groundfish_haul", ("latitude_dd_start", "longitude_dd_start"))
w = scan("trawl_surveys", "nwfsc_groundfish_haul", ("latitude_dd", "longitude_dd"))
n = scan("trawl_surveys", "nefsc_bottom_trawl_station", ("decdeg_beglat", "decdeg_beglon"))
fig, ax = base([-178, -62, 28, 64], ccrs.LambertConformal(central_longitude=-115, standard_parallels=(33, 55)),
               "NOAA Bottom Trawl Surveys", f"{len(a)+len(w)+len(n):,} tows · Alaska 1982–2026 · West Coast 2003–2025 · Northeast 1963–2026")
kw = dict(s=2.5, alpha=0.6, linewidths=0, transform=ccrs.PlateCarree())
ax.scatter(a.longitude_dd_start, a.latitude_dd_start, c="#4fc3f7", label="Alaska (AFSC)", **kw)
ax.scatter(w.longitude_dd, w.latitude_dd, c="#ffb74d", label="West Coast (NWFSC)", **kw)
ax.scatter(n.decdeg_beglon, n.decdeg_beglat, c="#81c784", label="Northeast (NEFSC)", **kw)
fig.savefig(f"{OUT}/trawl-surveys.png", facecolor=fig.get_facecolor()); plt.close(fig)

# Dredge surveys: Northeast scallop + clam
s = scan("dredge_surveys", "nefsc_sea_scallop_station", ("decdeg_beglat", "decdeg_beglon"))
c = scan("dredge_surveys", "nefsc_surfclam_quahog_station", ("decdeg_beglat", "decdeg_beglon"))
fig, ax = base([-77.5, -64.5, 35, 44.8], ccrs.LambertConformal(central_longitude=-71, standard_parallels=(36, 44)),
               "NOAA Dredge Surveys", f"{len(s)+len(c):,} tows · Sea scallop 1977–2026 · Surf clam / ocean quahog 1982–2024")
kw = dict(s=1.5, alpha=0.6, linewidths=0, transform=ccrs.PlateCarree())
ax.scatter(s.decdeg_beglon, s.decdeg_beglat, c="#ffb74d", label="Sea scallop", **kw)
ax.scatter(c.decdeg_beglon, c.decdeg_beglat, c="#4fc3f7", label="Surf clam / ocean quahog", **kw)
fig.savefig(f"{OUT}/dredge-surveys.png", facecolor=fig.get_facecolor()); plt.close(fig)
print("ok")
