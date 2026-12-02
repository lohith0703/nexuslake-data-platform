# NexusLake

## Live Application

[![Launch NexusLake](https://img.shields.io/badge/Live_Demo-Launch_NexusLake-0EA5E9?style=for-the-badge)](https://nexuslake-data-platform.streamlit.app/)

**Public URL:** [https://nexuslake-data-platform.streamlit.app/](https://nexuslake-data-platform.streamlit.app/)

Explore the platform directly in your browser without
installing any software.

- Interactive analytics and business intelligence
- Customer segmentation and sales analysis
- Data quality inspection and quarantine exploration
- Historical Airflow pipeline monitoring
- Custom CSV and JSON dataset processing
- Downloadable analytics and validation reports

The public application uses synthetic warehouse snapshots.
Custom datasets are processed within individual sessions.


**[Launch Live Demo](https://nexuslake-data-platform.streamlit.app/)**


### Enterprise Cloud Lakehouse & Analytics Platform

NexusLake is an end-to-end data engineering platform integrating multi-source ingestion, incremental lakehouse processing, cloud data warehousing, dimensional modeling, workflow orchestration, and interactive business analytics.

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache_Spark-3.5-orange)
![Iceberg](https://img.shields.io/badge/Apache_Iceberg-Lakehouse-blue)
![Snowflake](https://img.shields.io/badge/Snowflake-Cloud_Warehouse-29B5E8)
![dbt](https://img.shields.io/badge/dbt-Analytics_Engineering-orange)
![Airflow](https://img.shields.io/badge/Apache_Airflow-Orchestration-green)
![Streamlit](https://img.shields.io/badge/Streamlit-Analytics-red)
![CI](https://github.com/lohith0703/nexuslake-data-platform/actions/workflows/ci.yml/badge.svg)

## Engineering Results

| Metric | Observed Result |
|---|---:|
| Synthetic source records | 112,600 |
| Source orders | 101,600 |
| Validated Silver orders | 100,700 |
| Quarantined orders | 900 |
| Order quality pass rate | 99.11% |
| Order validation rules | 14 |
| Duplicate Silver order IDs | 0 |
| Incremental extraction reduction | 99.85% |
| dbt models | 11 |
| dbt data tests passed | 28 |
| Python unit tests passed | 25 |
| Combined passed tests | 53 |
| Python test execution time | 0.58 seconds |
| Observed successful Airflow runs | 4/4 |
| Average observed pipeline duration | 57.2 seconds |

All metrics reflect observed development runs using synthetic e-commerce data. Incremental extraction reduction measures records extracted, not runtime or database scan reduction.

## System Architecture

~~~mermaid
flowchart TD
    A[Customers CSV] --> D[Python Ingestion]
    B[Products JSON] --> D
    C[SQLite Orders] --> D
    D --> E[Bronze - SeaweedFS]
    E --> F[Spark Validation]
    F --> G[Silver - Apache Iceberg]
    F --> H[Quarantine]
    C --> I[Incremental Extraction]
    I --> J[Watermark Checkpoint]
    J --> K[Iceberg MERGE]
    K --> G
    G --> L[Snowflake RAW]
    L --> M[dbt STAGING]
    M --> N[Snowflake GOLD]
    N --> O[Streamlit Analytics]
    H --> P[Quality Reports]
    P --> O
    Q[Apache Airflow] -.-> I
    Q -.-> L
    Q -.-> M
    Q -.-> O
    R[Custom File Uploads] --> S[Pandas Validation]
    S --> T[Session Analytics and Exports]
~~~

## Core Capabilities

### Multi-Source Ingestion

- Ingests CSV customer records, JSON product records, and SQLite transactions.
- Generates batch identifiers, ingestion manifests, and record counts.
- Stores raw Parquet datasets in S3-compatible object storage.
- Verifies uploaded objects using checksums and file-size reconciliation.

### Lakehouse Processing

- Performs transformations and validation using Apache Spark.
- Stores validated datasets in Apache Iceberg tables.
- Partitions transactional records by order month.
- Separates invalid records into a quarantine layer.
- Preserves Iceberg snapshots for historical inspection.

### Incremental Processing and Recovery

- Extracts changed records using composite timestamp and source-row watermarks.
- Applies inserts and updates through Iceberg MERGE operations.
- Advances checkpoints only after successful reconciliation.
- Supports retry-safe processing and duplicate prevention for tested batches.

### Cloud Data Warehousing

- Integrates Apache Iceberg with Snowflake.
- Uses temporary staging tables for bulk loading.
- Validates record counts and referential integrity before publication.
- Publishes warehouse tables within a transaction.
- Reconciles financial totals between Iceberg and Snowflake.

### Analytics Engineering

| Layer | Models |
|---|---|
| Staging | stg_customers, stg_products, stg_orders |
| Dimensions | dim_customers, dim_products, dim_date |
| Facts | fact_orders |
| Analytics marts | mart_daily_sales, mart_product_performance, mart_customer_segments, mart_regional_sales |

The dbt layer includes 28 data tests covering uniqueness, null constraints, relationships, accepted values, record counts, and financial reconciliation.

### Workflow Orchestration

Apache Airflow coordinates the processing lifecycle:

1. Process incremental source changes.
2. Synchronize Snowflake warehouse tables.
3. Verify warehouse integrity.
4. Build dbt analytics models and execute tests.
5. Verify Gold analytics.
6. Export data quality reports.

The DAG includes task retries, execution timeouts, dependency management, and operational monitoring.

## Interactive Application

### Sample Dataset

| Module | Functionality |
|---|---|
| Executive Overview | Business KPIs and monthly sales trends |
| Sales Analytics | Date, category, region, and status filters |
| Customer Intelligence | Purchasing behavior and customer segmentation |
| Data Quality | Validation metrics and quarantine inspection |
| Pipeline Monitor | Airflow execution history and task durations |

### Upload Your Own Data

Users can download sample templates or upload compatible files:

- Customers CSV
- Products JSON or CSV
- Orders CSV

The custom workspace performs schema validation, duplicate removal, referential integrity checks, transaction validation, and business analytics.

Users can download cleaned datasets and rejected records.

Custom uploads use session-scoped Pandas processing and do not modify the sample Snowflake warehouse or enter the Spark lakehouse pipeline.

## Data Quality

The platform implements 14 order validation rules covering:

- Invalid or missing identifiers
- Duplicate transactions
- Customer and product references
- Quantities and prices
- Transaction amounts
- Financial reconciliation
- Order statuses and payment methods
- Order dates and update timestamps

Rejected records retain their primary rejection reason for investigation.

## Technology Stack

| Component | Technology |
|---|---|
| Programming | Python, SQL |
| Processing | Apache Spark, PySpark |
| Lakehouse | Apache Iceberg |
| Object storage | SeaweedFS, S3-compatible API |
| Source database | SQLite |
| Cloud warehouse | Snowflake |
| Analytics engineering | dbt |
| Orchestration | Apache Airflow |
| Application | Streamlit, Plotly |
| Custom processing | Pandas, NumPy |
| Containerization | Docker Compose |
| Testing | Pytest, dbt data tests |
| Code quality | Ruff |
| Continuous integration | GitHub Actions |

## Repository Structure

~~~text
nexuslake-data-platform/
├── .github/workflows/
├── .streamlit/
├── configs/
├── dashboard/
│   ├── assets/
│   ├── services/
│   ├── views/
│   └── app.py
├── data/
├── docs/
├── orchestration/dags/
├── scripts/
├── src/
│   ├── ingestion/
│   ├── quality/
│   ├── storage/
│   ├── transformations/
│   └── utils/
├── tests/
├── warehouse/dbt/
├── docker-compose.yml
├── requirements.txt
└── README.md
~~~

## Local Development

### Prerequisites

- Python 3.11
- Java 17
- Docker and Docker Compose
- Snowflake account for warehouse functionality
- Separate Python environments for Airflow and dbt

### Installation

~~~bash
git clone https://github.com/lohith0703/nexuslake-data-platform.git
cd nexuslake-data-platform

conda create -n nexuslake python=3.11 -y
conda activate nexuslake
pip install -r requirements.txt
~~~

### Environment Configuration

~~~bash
cp .env.example .env
~~~

Configure object storage and Snowflake using your own credentials. Never commit environment files or private keys.

### Start Object Storage

~~~bash
docker compose up -d
~~~

### Generate and Ingest Data

~~~bash
python -m scripts.generate_data
python -m src.ingestion.bronze_ingestion
python -m scripts.upload_bronze
~~~

### Run Silver Processing

~~~bash
python -m src.transformations.silver_pipeline
python -m scripts.verify_lakehouse
~~~

### Launch Application

~~~bash
python -m streamlit run dashboard/app.py
~~~

Open http://localhost:8501.

The custom upload workspace can operate independently of Spark and Snowflake. Sample analytics require a configured and populated Snowflake warehouse. Quality and monitoring pages require local reports and Airflow metadata.

These commands describe the main development stages rather than a complete fresh-install warehouse provisioning procedure.

## Automated Testing

~~~bash
python -m pytest tests/unit/test_upload_workspace.py -v
ruff check .
~~~

GitHub Actions is configured to execute the upload-engine unit tests and associated static analysis.

Cloud warehouse and lakehouse integration checks are executed separately in the configured development environment.

## Security and Data Handling

- Uses synthetic e-commerce datasets.
- Keeps credentials and private keys outside version control.
- Supports Snowflake key-pair authentication.
- Reads Airflow metadata through a read-only connection.
- Keeps custom upload results scoped to the application session.

## Current Scope and Limitations

- Spark executes locally rather than on a multi-node cluster.
- Object storage is locally hosted and S3-compatible.
- Snowflake is a cloud-hosted warehouse.
- Iceberg uses a single-writer development configuration.
- Incremental processing handles tested inserts and updates, not general CDC or source deletes.
- Snowflake synchronization currently publishes full warehouse snapshots.
- Airflow uses a local development configuration.
- Custom uploads require predefined schemas.
- Customer segmentation uses deterministic business rules.
- Public hosting is separate from local engineering infrastructure.

## Roadmap

- Publicly accessible analytics demo
- Server-side analytics filtering and pagination
- Managed orchestration and object storage
- Broader integration testing
- Additional incremental processing scenarios
- Larger-scale performance benchmarking

## Author

Lohith Chennaboina

Master of Engineering in Computer Science
University of Cincinnati

GitHub: https://github.com/lohith0703

## Application Screenshots

The public demo uses synthetic warehouse snapshots. Custom uploads are processed within the user session.

### Executive Overview

Business KPIs and warehouse analytics.

![Executive Overview](docs/screenshots/executive-overview.png)

### Sales Analytics

Interactive transaction and sales analysis.

![Sales Analytics](docs/screenshots/sales-analytics.png)

### Customer Intelligence

Rule-based customer segmentation.

![Customer Intelligence](docs/screenshots/customer-intelligence.png)

### Data Quality Inspector

Validation metrics and quarantine analysis.

![Data Quality Inspector](docs/screenshots/data-quality.png)

### Pipeline Monitor

Historical Airflow execution metrics.

![Pipeline Monitor](docs/screenshots/pipeline-monitor.png)

### Custom Data Workspace

Session-based dataset validation and analytics.

![Custom Data Workspace](docs/screenshots/custom-dataset.png)

