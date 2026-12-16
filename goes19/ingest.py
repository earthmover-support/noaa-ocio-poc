"""Full ingest of GOES-19 ABI-L2-MCMIPF (2026-11-18T20:20Z -> end of 2026-12-14) into noaa-ocio-poc/goes19.

Runs entirely on one Coiled VM in us-east-1 (driver, parsing, manifest upload, commits, verification), e.g.:

    coiled run --name goes19-ingest --region us-east-1 --vm-type m7g.8xlarge \
        --env ARRAYLAKE_TOKEN="$(cat ~/.arraylake/noaa-ocio-poc-ingest.key)" \
        --file mcmipf.py --file repo_setup.py --file ingest.py \
        python ingest.py --branch main

Follows the notebook's "Ingestion" section: `ingest_all_days` with open_virtual_mfdataset(parallel="dask"),
one commit per batch, auto-resume from the last committed day, sampled round-trip verification. Parsing
fans out over a dask LocalCluster on the VM (parsing is dominated by S3 request latency, so oversubscribe threads).
"""
import argparse
import os

import arraylake as al
from distributed import Client, LocalCluster

import repo_setup
from mcmipf import BUCKET, CODEC_CHANGE_MARKER, ingest_all_days


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--branch", default="main")
    p.add_argument("--batch-size", type=int, default=7)
    p.add_argument("--end-doy", type=int, default=348, help="last day-of-year of 2026 to include (348 = Dec 14)")
    p.add_argument("--threads-per-worker", type=int, default=4)
    p.add_argument("--loop-end-day", type=int, default=None, help="only ingest the first N days (for testing)")
    p.add_argument("--verify-every", type=int, default=500)
    args = p.parse_args()

    # end bound: a URL-shaped string whose scan-start token sorts after every file on the last day
    END = f"{BUCKET}/ABI-L2-MCMIPF/2026/{args.end_doy:03d}/23/OR_ABI-L2-MCMIPF-M6_G19_s2026{args.end_doy:03d}2359599_e0_c0.nc"

    cluster = LocalCluster(n_workers=os.cpu_count(), threads_per_worker=args.threads_per_worker, dashboard_address=None)
    dask_client = Client(cluster)
    print(f"LocalCluster: {os.cpu_count()} workers x {args.threads_per_worker} threads", flush=True)

    try:
        repo = repo_setup.open_for_ingest(al.Client())  # token from ARRAYLAKE_TOKEN when run remotely
        ingest_all_days(
            repo,
            branch=args.branch,
            group=None,
            start=CODEC_CHANGE_MARKER,
            end=END,
            batch_size=args.batch_size,
            loop_end_day=args.loop_end_day,
            verify_every=args.verify_every,
            zarr_async_concurrency=64,
        )
    finally:
        dask_client.close()
        cluster.close()


if __name__ == "__main__":  # required: LocalCluster spawns worker processes that re-import this module
    main()
