"""Repo creation and ingest-time config for noaa-ocio-poc/gk2a-ami-full-disk (run `setup` locally with a user login:
the Coiled ingest API key can't create bucket configs, access policies or repos)."""
import sys

import arraylake as al
import icechunk as ic

ORG = "noaa-ocio-poc"
REPO = f"{ORG}/gk2a-ami-full-disk"
SOURCE_PREFIX = "s3://noaa-gk2a-pds/"
NICK = "noaa-gk2a-pds"

# one manifest per ~3 days per band at 2 km / 1 km (432 x 16 or 64 refs), one per day for the 0.5 km band (144 x 256)
split_config = ic.ManifestSplittingConfig.from_dict({
    ic.ManifestSplitCondition.name_matches("vi006"): {ic.ManifestSplitDimCondition.DimensionName("time"): 144},
    ic.ManifestSplitCondition.name_matches("(ir|nr|sw|wv|vi00[458])[0-9]*"): {
        ic.ManifestSplitDimCondition.DimensionName("time"): 432},
})
caching_config = ic.config.CachingConfig(num_snapshot_nodes=1_000, num_chunk_refs=50_000_000)


def setup() -> None:
    c = al.Client()
    if NICK not in {b.nickname for b in c.list_bucket_configs(ORG)}:
        c.create_bucket_config(org=ORG, nickname=NICK, uri="s3://noaa-gk2a-pds", region_name="us-east-1",
                               auth_config={"method": "anonymous"})
        print("created bucket config", NICK)
    c.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=NICK, subprefix="", public=True)
    if REPO.split("/")[1] not in {r.name for r in c.list_repos(ORG)}:
        c.create_repo(name=REPO, authorize_virtual_chunk_access={SOURCE_PREFIX: NICK},
                      description="GK-2A AMI L1B full disk, 16 bands, 10-min (KMA via NOAA NODD), virtual references",
                      config=ic.RepositoryConfig(manifest=ic.ManifestConfig(splitting=split_config)))
        print("created repo", REPO)


def open_for_ingest(client: al.Client):
    return client.get_repo(name=REPO, config=ic.RepositoryConfig(
        manifest=ic.ManifestConfig(splitting=split_config), caching=caching_config))


if __name__ == "__main__":
    {"setup": setup}[sys.argv[1]]()
