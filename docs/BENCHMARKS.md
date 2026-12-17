
# Performance and Reliability Benchmarks

Benchmark date: December 17, 2026

## Environment

- macOS ARM64, 16 GB RAM
- Python 3.11.18
- Apache Spark 3.5.5
- Apache Iceberg 1.8.1
- Java 17
- SeaweedFS S3-compatible object storage
- Local Spark execution with two worker threads
- Synthetic e-commerce datasets

Benchmark datasets and object storage buckets are isolated
from the primary application environment.

## Scalability

| Metric | 100K | 1M |
|---|---:|---:|
| Source records | 111,500 | 1,011,500 |
| Source orders | 100,500 | 1,000,500 |
| Generation time | 0.99s | 3.50s |
| Raw storage | 10.30 MiB | 94.54 MiB |
| Bronze storage | 4.44 MiB | 41.47 MiB |
| Bronze ingestion | 0.209s | 1.729s |
| Clean Silver orders | 99,600 | 999,600 |
| Quarantined orders | 900 | 900 |

Chunked SQLite extraction and Parquet compression reduced
storage requirements by approximately 56.14% at the
million-record scale.

## Incremental extraction

The source uses a composite watermark consisting of
updated_at and source_row_id.

An SQLite expression index supports ordered extraction
without scanning the entire source table.

| Metric | 100K | 1M |
|---|---:|---:|
| Original query median | 13.871ms | 115.706ms |
| Indexed query median | 0.926ms | 0.960ms |
| Query acceleration | 14.99x | 120.50x |
| Changed records | 1,500 | 1,500 |
| Extraction volume reduction | 98.52% | 99.85% |

Query timings represent five warm-cache repetitions.
Index creation and source timestamp validation are excluded
from the standalone query benchmark.

Both query implementations returned identical records.

## Full refresh versus incremental processing

| Metric | Full refresh | Incremental |
|---|---:|---:|
| Orders extracted | 1,001,500 | 1,500 |
| Silver processing | 12.40s | 12.08s |
| Final Silver orders | 1,000,600 | 1,000,600 |
| Duplicate orders | 0 | 0 |

The measured Silver runtime improvement was 2.58%.

Combining separately measured Bronze and Silver stages
produced an approximate runtime reduction of 19.45%.

The incremental Bronze timing was obtained from an earlier
execution of the same batch. This comparison is not a
repeated end-to-end latency benchmark.

Full-table reconciliation and Iceberg MERGE operations
remain significant contributors to processing time.

Business values were independently compared across
orders, customers and products. Quarantine identities
and rejection reasons also matched.

## Failure recovery

A failure was deliberately introduced after the Iceberg
MERGE and before checkpoint advancement.

The recovery execution detected that the changes had
already been applied and advanced the checkpoint without
repeating the MERGE.

| Metric | Result |
|---|---:|
| Inserted orders | 1,000 |
| Updated orders | 500 |
| Recovery processing time | 7.76s |
| Completed replay wall time | 0.31s |
| Duplicate orders | 0 |
| Pending source records | 0 |
| Iceberg order snapshots | 2 |

## Analytical query optimization

Queries were rewritten to filter directly on the
order_month partition column.

| Metric | June 2025 | December 2025 |
|---|---:|---:|
| Original median | 188.98ms | 206.66ms |
| Optimized median | 51.83ms | 53.74ms |
| Speedup | 3.65x | 3.85x |
| Potential byte reduction | 91.76% | 91.54% |

Each query was measured five times after warm-up.
Both implementations returned identical aggregate values.

Potential byte reduction is calculated from Iceberg
metadata and does not represent measured physical I/O.

## Data quality

The baseline million-order dataset contained 900
deliberately injected anomalies.

| Rejection reason | Records |
|---|---:|
| Duplicate orders | 500 |
| Missing customer IDs | 200 |
| Invalid total amounts | 100 |
| Invalid product IDs | 100 |

All injected anomalies were detected and quarantined.

The baseline order acceptance rate was 99.91%.
No duplicate orders or invalid foreign key references
remained in the curated Silver dataset.

## Automated testing

- 25 existing upload workspace tests
- 11 storage configuration tests
- 8 incremental extraction tests
- 44 passing Python unit tests
- Observed unit test duration: 0.48 seconds

The project also has 28 previously verified dbt data tests.

## Limitations

- Benchmarks use a single local machine and synthetic data.
- The million-record benchmark covers the Bronze and
  Silver layers, not the complete Snowflake and dbt stack.
- The public analytics application uses an earlier snapshot.
- The Iceberg Hadoop catalog supports local single-writer use.
- Incremental processing does not handle source deletes
  or arbitrary late-arriving changes.
- AWS storage configuration is optional and unverified.
- AWS Iceberg writes require a cloud-safe catalog.
- The original 60% pipeline runtime reduction target
  was not achieved.
