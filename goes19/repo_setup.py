"""Repo creation + configs, following the notebook's "Set up repo" / "Ingestion" sections."""
import icechunk as ic
import arraylake as al

ORG = "noaa-ocio-poc"
REPO = f"{ORG}/goes19"
SOURCE_PREFIX = "s3://noaa-goes19/"
SOURCE_BUCKET_NICKNAME = "noaa-goes19"

split_config = ic.ManifestSplittingConfig.from_dict(
    {
        ic.ManifestSplitCondition.name_matches("CMI"): {
            ic.ManifestSplitDimCondition.DimensionName("y"): 12,  # 2 splits (y=24 chunks)
            ic.ManifestSplitDimCondition.DimensionName("x"): 12,  # 2 splits (x=24 chunks)
            ic.ManifestSplitDimCondition.DimensionName("t"): 15 * 144,  # ~1 new manifest per 15 days of data
        },
        ic.ManifestSplitCondition.name_matches("DQF"): {
            ic.ManifestSplitDimCondition.DimensionName("y"): 12,
            ic.ManifestSplitDimCondition.DimensionName("x"): 12,
            ic.ManifestSplitDimCondition.DimensionName("t"): 15 * 144,
        },
    }
)

# Ingest-only cache config: evict snapshots/manifests quickly to keep memory low (not stored in the repo).
caching_config = ic.config.CachingConfig(num_snapshot_nodes=1_000, num_chunk_refs=50_000_000)


def create_repo(client: al.Client):
    # manifest splitting is permanently attached to the repo, so every write uses it
    repo = client.create_repo(
        name=REPO,
        description="GOES-19 ABI L2 Multiband Cloud & Moisture Imagery, Full Disk (virtual references to s3://noaa-goes19)",
        authorize_virtual_chunk_access={SOURCE_PREFIX: SOURCE_BUCKET_NICKNAME},
        config=ic.RepositoryConfig(manifest=ic.ManifestConfig(splitting=split_config)),
    )
    # authorize Arraylake repos in this org to read contents from the AWS open data bucket
    client.set_virtual_chunk_access_policy(org=ORG, bucket_nickname=SOURCE_BUCKET_NICKNAME, subprefix="", public=True)
    return repo


def open_for_ingest(client: al.Client):
    return client.get_repo(
        name=REPO,
        config=ic.RepositoryConfig(manifest=ic.ManifestConfig(splitting=split_config), caching=caching_config),
    )
