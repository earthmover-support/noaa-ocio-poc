"""Create the repo (if needed), write the first 3 post-switch files to branch test-3files, verify one against source."""
import itertools
import warnings

import arraylake as al
import virtualizarr as vz
from obspec_utils.registry import ObjectStoreRegistry
from xarray.coding.variables import SerializationWarning

import repo_setup
from mcmipf import (BUCKET, CODEC_CHANGE_MARKER, DEFAULT_LOADABLE_VARIABLES, _store, iter_archive, preprocess,
                    verify_timestep)

BRANCH = "test-3files"
client = al.Client()
if repo_setup.REPO.split("/")[1] not in [r.name for r in client.list_repos(repo_setup.ORG)]:
    repo_setup.create_repo(client)
    print("created", repo_setup.REPO)
print("virtual chunk containers:", client.get_virtual_chunk_containers(repo_setup.REPO))
print("access policies:", client.list_virtual_chunk_access_policies(repo_setup.ORG))

repo = repo_setup.open_for_ingest(client)
if BRANCH not in repo.list_branches():
    repo.create_branch(BRANCH, repo.lookup_branch("main"))

registry = ObjectStoreRegistry({BUCKET: _store()})
urls = list(itertools.islice(iter_archive(start=CODEC_CHANGE_MARKER), 3))
vds = vz.open_virtual_mfdataset(
    urls, registry=registry, parser=vz.parsers.HDFParser(),
    loadable_variables=list(DEFAULT_LOADABLE_VARIABLES), preprocess=preprocess,
    combine="nested", concat_dim="t", combine_attrs="drop_conflicts", coords="minimal", compat="override",
)
session = repo.writable_session(BRANCH)
with warnings.catch_warnings():
    warnings.filterwarnings("ignore", category=SerializationWarning,
                            message=r".*floating point data as an integer dtype without any _FillValue.*")
    vds.vz.to_icechunk(session.store)
print("commit", session.commit("Test: virtualize first 3 post-2026-11-18T20:20Z MCMIPF files"))

# Verify through a fresh repo handle, as a reader would get it (auto-authorized virtual chunks)
reader_repo = al.Client().get_repo(repo_setup.REPO)
print(verify_timestep(repo=reader_repo, group=None, branch=BRANCH, source_url=urls[1], registry=registry,
                      zarr_async_concurrency=16, force_synchronous=True))
