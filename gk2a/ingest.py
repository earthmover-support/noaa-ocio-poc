"""Driver: GK-2A AMI full disk 2026-11-15 .. 2026-12-14 into noaa-ocio-poc/gk2a-ami-full-disk.

Local test (one scan time, test branch):
    uv run python ingest.py --branch test --start 2026-11-15T00:00 --end 2026-11-15T00:00
Full run on a Coiled VM in us-east-1 (after `python repo_setup.py setup` locally), launched from a folder without its
own pyproject (Coiled package sync inspects the current project):
    uv run --project <gk2a> coiled run --name gk2a-ingest --region us-east-1 --vm-type m7g.8xlarge \
        --env ARRAYLAKE_TOKEN="$(cat ~/.arraylake/noaa-ocio-poc-ingest.key)" \
        --file ami.py --file repo_setup.py --file ingest.py -- python ingest.py --branch main
Auto-resumes after the last committed scan time.
"""
import argparse
import datetime as dt
import os

import arraylake as al
from distributed import Client, LocalCluster

import ami
import repo_setup


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--branch", default="main")
    p.add_argument("--start", default="2026-11-15T00:00")
    p.add_argument("--end", default="2026-12-14T23:50")
    p.add_argument("--batch-days", type=int, default=3)
    p.add_argument("--max-batches", type=int, default=None)
    p.add_argument("--threads-per-worker", type=int, default=4)
    p.add_argument("--workers", type=int, default=os.cpu_count())
    args = p.parse_args()
    start, end = dt.datetime.fromisoformat(args.start), dt.datetime.fromisoformat(args.end)

    inv = ami.inventory(start, end)
    print(f"inventory: {len(inv):,} files, {inv.time.nunique():,} scan times, {inv['size'].sum() / 1e12:.2f} TB, "
          f"{inv.time.min()} .. {inv.time.max()}", flush=True)
    cluster = LocalCluster(n_workers=args.workers, threads_per_worker=args.threads_per_worker, dashboard_address=None)
    client = Client(cluster)
    try:
        repo = repo_setup.open_for_ingest(al.Client())
        if args.branch not in repo.list_branches():
            repo.create_branch(args.branch, repo.lookup_branch("main"))
        ami.ingest(repo, inv, client, branch=args.branch, batch_days=args.batch_days, max_batches=args.max_batches)
    finally:
        client.close()
        cluster.close()


if __name__ == "__main__":  # LocalCluster spawns worker processes that re-import this module
    main()
