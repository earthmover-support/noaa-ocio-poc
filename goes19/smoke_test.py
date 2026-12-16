"""Smoke test (from the notebook): open_virtual_mfdataset + preprocess on the first few post-switch files. Writes nothing."""
import itertools
import sys
import time

import virtualizarr as vz

from mcmipf import BUCKET, CODEC_CHANGE_MARKER, DEFAULT_LOADABLE_VARIABLES, iter_archive, preprocess, _store
from obspec_utils.registry import ObjectStoreRegistry

n = int(sys.argv[1]) if len(sys.argv) > 1 else 3
urls = list(itertools.islice(iter_archive(start=CODEC_CHANGE_MARKER), n))
print("\n".join(urls))
t0 = time.time()
vds = vz.open_virtual_mfdataset(
    urls,
    registry=ObjectStoreRegistry({BUCKET: _store()}),
    parser=vz.parsers.HDFParser(),
    loadable_variables=list(DEFAULT_LOADABLE_VARIABLES),
    preprocess=preprocess,
    combine="nested", concat_dim="t",
    combine_attrs="drop_conflicts", coords="minimal", compat="override",
)
print(f"opened in {time.time() - t0:.0f}s")
print(vds)
print(vds["t"].values, vds["band"].values, vds["wavelength"].values)
print(vds[["CMI_C01", "DQF_C01"]])
