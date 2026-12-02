
## Day 1 - Ingestion milestone

- Spark Python version mismatch resolved.
- Spark runtime successfully verified.
- Docker engine verified.
- VS Code CLI configured.
- Generated 111,500 synthetic source records.
- Implemented CSV, JSON and SQLite extraction.
- Implemented local Bronze Parquet storage.
- Added ingestion metadata and batch manifests.
- Verified Bronze record counts and metadata.

### Next milestone
- S3-compatible object storage.
- Incremental ingestion and replay protection.
- PySpark data quality transformations.
- Apache Iceberg integration.

## Day 1 - Object storage milestone

- Replaced unavailable MinIO images with SeaweedFS.
- Pinned Docker image using its SHA256 digest.
- Verified S3 connectivity and bucket creation.
- Verified object write, read and deletion.
- Implemented reusable Boto3 storage client.
- Uploaded Bronze datasets into object storage.
- Verified record counts and SHA256 file integrity.
- Published batch manifest after dataset verification.

Next milestone:
- Apache Iceberg configuration.
- PySpark Silver transformations.
- Data quality and quarantine framework.
- Incremental processing and replay protection.
