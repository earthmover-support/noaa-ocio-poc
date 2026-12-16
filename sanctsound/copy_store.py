"""Copy a marketplace Icechunk store object-for-object into noaa-ocio-poc's own bucket, then import it as a repo.

For publishers whose stores live in Earthmover-managed buckets (no anonymous access), so they can't be imported in
place. The source is read with the temporary credentials Arraylake vends for our subscription repo
`noaa-ocio-poc/<repo>-subscription`. The destination is our Earthmover-managed bucket config `earthmover-managed`,
prefix `<repo>`, written with temporary write credentials for that bucket. A byte-for-byte copy keeps the stores'
virtual references into NOAA buckets intact (copying through zarr would download all the referenced data).

- sanctsound: earthmover-biology/sanctsound (1.77 GB), virtual audio in gs://noaa-passive-bioacoustic
- gfdl-spear-large-ensembles: GFDL/noaa-gfdl-spear-large-ensembles-pds (1.27 GB, mostly manifests), virtual
  chunks in s3://noaa-gfdl-spear-large-ensembles-pds

Usage:  uv run --project ../deep-sea-mining python copy_store.py <repo> list | copy | import
"""

from __future__ import annotations

import asyncio
import sys

import obstore
from arraylake import AsyncClient, Client
from obstore.store import S3Store

ORG = "noaa-ocio-poc"
DST_NICK = "earthmover-managed"
DST_ENDPOINT = "https://fb2f6581cd1ec5ebd293a04c7b6b5b4e.r2.cloudflarestorage.com"  # our managed R2 bucket

# repo -> source R2 endpoint, source bucket, source prefix, virtual source (nickname, uri, region), description
STORES = {
    "sanctsound": dict(
        endpoint="https://fb2f6581cd1ec5ebd293a04c7b6b5b4e.r2.cloudflarestorage.com",
        bucket="ems-earthmover-biology-b4156153", prefix="9t8llgd7_sanctsound",
        virtual=("noaa-passive-bioacoustic", "gs://noaa-passive-bioacoustic", None),
        description="SanctSound hydrophone recordings, NOAA detections and sound levels (copy of earthmover-biology/sanctsound)"),
    "gfdl-spear-large-ensembles": dict(
        endpoint="https://caa3022c13c9823de0d22b3b6c249494.r2.cloudflarestorage.com",
        bucket="ems-gfdl", prefix="invm8mju_noaa_gfdl_spear_large_ensembles_pds",
        virtual=("noaa-gfdl-spear-large-ensembles-pds", "s3://noaa-gfdl-spear-large-ensembles-pds", "us-east-1"),
        description="GFDL SPEAR large ensembles (copy of GFDL/noaa-gfdl-spear-large-ensembles-pds)"),
}
REPO = SRC_ENDPOINT = SRC_BUCKET = SRC_PREFIX = DST_PREFIX = ""


def select(repo: str) -> None:
    global REPO, SRC_ENDPOINT, SRC_BUCKET, SRC_PREFIX, DST_PREFIX
    cfg = STORES[repo]
    REPO, SRC_ENDPOINT, SRC_BUCKET, SRC_PREFIX, DST_PREFIX = repo, cfg["endpoint"], cfg["bucket"], cfg["prefix"], repo


def s3(bucket: str, creds, endpoint: str) -> S3Store:
    return S3Store(bucket, endpoint=endpoint, region="auto", access_key_id=creds.aws_access_key_id,
                   secret_access_key=creds.aws_secret_access_key, session_token=creds.aws_session_token)


async def stores():
    c = AsyncClient()
    src = s3(SRC_BUCKET, await c._get_s3_delegated_credentials_from_repo(ORG, f"{REPO}-subscription"), SRC_ENDPOINT)
    dst_bucket = next(b for b in await c.list_bucket_configs(ORG) if b.nickname == DST_NICK).name
    dst = s3(dst_bucket, await c._get_s3_delegated_credentials_from_bucket(ORG, DST_NICK, access="write"), DST_ENDPOINT)
    return src, dst


def list_all(store, prefix):
    return [o for batch in obstore.list(store, prefix=prefix + "/", chunk_size=1000) for o in batch]


async def copy(src, dst, objs, concurrency=8):
    sem = asyncio.Semaphore(concurrency)
    done = 0

    async def one(o):
        nonlocal done
        async with sem:
            for attempt in range(6):  # transient network errors: retry with backoff
                try:
                    data = await (await obstore.get_async(src, o["path"])).bytes_async()
                    await obstore.put_async(dst, DST_PREFIX + o["path"][len(SRC_PREFIX):], data)
                    break
                except Exception:
                    if attempt == 5:
                        raise
                    await asyncio.sleep(2 ** attempt)
            done += 1
            if done % 500 == 0:
                print(f"  {done:,}/{len(objs):,}")

    await asyncio.gather(*(one(o) for o in objs))


async def main(cmd: str) -> None:
    src, dst = await stores()
    objs = list_all(src, SRC_PREFIX)
    by_dir = {}
    for o in objs:
        d = o["path"][len(SRC_PREFIX) + 1:].split("/")[0]
        n, b = by_dir.get(d, (0, 0))
        by_dir[d] = (n + 1, b + o["size"])
    print(f"source: {len(objs):,} objects, {sum(o['size'] for o in objs)/1e9:.2f} GB",
          {k: (n, f"{b/1e6:.1f} MB") for k, (n, b) in by_dir.items()})
    if cmd == "list":
        return
    if cmd == "copy":
        # resumable: skip objects already copied with the right size (the destination prefix is ours alone)
        have = {o["path"][len(DST_PREFIX):]: o["size"] for o in list_all(dst, DST_PREFIX)}
        todo = [o for o in objs if have.get(o["path"][len(SRC_PREFIX):]) != o["size"]]
        print(f"{len(objs) - len(todo):,} already copied, {len(todo):,} to go")
        await copy(src, dst, todo)
        copied = list_all(dst, DST_PREFIX)
        same = sorted((o["path"][len(SRC_PREFIX):], o["size"]) for o in objs) == \
            sorted((o["path"][len(DST_PREFIX):], o["size"]) for o in copied)
        print(f"copied {len(copied):,} objects; paths and sizes match source: {same}")


def do_import() -> None:
    c = Client()
    nick, uri, region = STORES[REPO]["virtual"]
    if nick not in {b.nickname for b in c.list_bucket_configs(ORG)}:
        extra = {"region_name": region} if region else {}
        c.create_bucket_config(org=ORG, nickname=nick, uri=uri, auth_config={"method": "anonymous"}, **extra)
        c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=nick, subprefix="", public=True)
    c.import_repo(f"{ORG}/{REPO}", DST_NICK, DST_PREFIX, description=STORES[REPO]["description"],
                  authorize_virtual_chunk_access={f"{uri}/": nick})
    print(f"imported {ORG}/{REPO}")


if __name__ == "__main__":
    select(sys.argv[1])
    cmd = sys.argv[2] if len(sys.argv) > 2 else "list"
    do_import() if cmd == "import" else asyncio.run(main(cmd))
