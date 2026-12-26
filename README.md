# NYC Taxi — Geospatial Big Data Pipeline

An end-to-end Big Data engineering project for ingesting, validating, enriching, storing and analyzing New York City Yellow Taxi trip records. The pipeline demonstrates simulated real-time data processing and historical geospatial analytics using an open-source technology stack.

**Dataset:** NYC Taxi & Limousine Commission (TLC), Yellow Taxi Trip Records, January 2025.

## 1. Project objectives

- Replay historical taxi records through Kafka to simulate real-time ingestion.
- Validate records, isolate rejected messages and enrich valid trips with spatial information.
- Store enriched trips in PostGIS and MongoDB and verify consistency between the databases.
- Evaluate producer throughput, end-to-end latency and database query performance.
- Analyze taxi demand, fares, temporal patterns and origin–destination routes.
- Orchestrate quality and analytics tasks with DolphinScheduler.
- Present results through an interactive Kepler.gl map and a Streamlit dashboard.

## 2. Architecture

```mermaid
flowchart TD
    A[NYC TLC January 2025 Parquet] --> B[Data preparation and replay producer]
    B --> C[Kafka raw topic]
    C --> D[Spark and Sedona validation]
    D -->|Rejected| E[Kafka errors topic]
    D -->|Accepted| F[Kafka clean topic]
    F --> G[Geospatial enrichment]
    G --> H[Kafka processed topic]
    H --> I[(PostGIS)]
    H --> J[(MongoDB)]
    I --> K[Business and spatial analytics]
    J --> K
    E --> L[Quality and performance reports]
    H --> L
    I --> L
    J --> L
    K --> M[Streamlit dashboard]
    L --> M
    I --> N[Geospatial export]
    N --> O[Kepler.gl]
    P[DolphinScheduler] -.-> L
    P -.-> K
```

## 3. Technologies

| Technology | Role |
|---|---|
| Apache Kafka | Message ingestion and streaming transport |
| Apache Spark | Distributed micro-batch processing |
| Apache Sedona | Geospatial processing and enrichment |
| PostgreSQL / PostGIS | Relational and spatial storage and queries |
| MongoDB | Document storage and geospatial queries |
| Apache DolphinScheduler | Workflow orchestration and retry testing |
| Python | Data preparation, consumers, validation and analytics |
| Streamlit / Plotly | Interactive reporting dashboard |
| Kepler.gl | Interactive spatial and temporal visualization |
| Docker / Docker Compose | Local service deployment |

## 4. Repository structure

```text
NYC_Taxi_Pipeline/
├── analytics/           # Business and geospatial analysis scripts
├── dashboard/           # Streamlit application
├── data/                # Data exploration, preparation and geographic inputs
├── kafka/               # Kafka producers and related scripts
├── mongodb/             # MongoDB storage and verification
├── orchestration/       # Workflow diagrams and container runtime scripts
├── postgis/             # Spatial database initialization and storage
├── quality/             # Validation and performance reporting
├── reports/             # Saved quality, performance and analytics results
├── sedona/              # Spark / Sedona processing
├── visualization/       # Geospatial exports and saved Kepler.gl map
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

Raw Parquet data, local Python virtual environments and Spark checkpoints are excluded from version control. Saved reports and the Kepler.gl map are retained for demonstration.

## 5. Dataset and experimental scope

Download the January 2025 Yellow Taxi trip record file from the NYC TLC Trip Record Data portal and place it in:

```text
data/raw/yellow_tripdata_2025-01.parquet
```

The January 2025 source file contains 3,475,226 trip records. For the tested local pipeline, a reproducible sample of 1,000 records was replayed through Kafka. One accepted message was subsequently replayed to test duplicate prevention.

Results below describe the tested sample, not all January 2025 taxi trips. The streaming demonstration uses historical replay rather than a live NYC taxi feed.

## 6. Local execution

### Prerequisites

- Docker Desktop and Docker Compose
- Python 3.12 (the project was tested with Python 3.12.10)
- Python dependencies listed in the requirements file
- NYC TLC dataset and taxi zone geographic inputs
- Local database and Kafka configuration

### Python environment (Windows PowerShell)

From the project root:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
```

The virtual environment used for the demonstrated run passed the dependency consistency check.

### Load local database credentials (Windows PowerShell)

Create a private `.env` file from `.env.example` and supply the current database credentials. Never commit `.env`.

From the project root, load the credentials before running Python scripts that connect to the databases:

```powershell
. .\load_env.ps1
```

Repeat this in each new PowerShell session. The loader maps the MongoDB root password to the existing Python variable `MONGO_PASSWORD`; no additional Python dependency is required. For a new DolphinScheduler deployment, provide `POSTGRES_PASSWORD` and `MONGO_PASSWORD` securely in the worker task environment before running the sanitized runtime scripts. The local migration does not alter scripts already deployed inside running containers.

### Infrastructure and pipeline

Inspect the Docker services:

```powershell
docker compose ps
```

The pipeline uses Kafka topic names for the 2025 run and a dedicated 2025 PostGIS database. For a fresh installation, configure credentials and service endpoints, initialize the Kafka topics and database schemas, import taxi zones, and start the processing and storage consumers before replaying the sample. Use the initialization and processing scripts in their respective directories.

DolphinScheduler is deployed separately from the core Docker Compose services. Its task scripts use container-specific connection settings and dependencies.

The tested workflow ran in a configured local environment; this document does not claim that an untouched clone provides a one-command deployment. Verify the initialization settings and credentials before starting a fresh environment. Do not delete existing Docker volumes to reproduce the demonstration.

### Launch the dashboard

With the saved CSV/TXT reports available:

```powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard/nyc_taxi_dashboard.py
```

Open **http://localhost:8501**. The dashboard reads saved reports without requiring active Kafka consumers or database connections.

### Verify storage

When PostGIS and MongoDB are running and correctly configured:

```powershell
.\.venv\Scripts\python.exe mongodb/verify_storage.py |
    Tee-Object -FilePath reports/storage_verification.txt
```

### Open the interactive map

1. Open the Kepler.gl demo.
2. Select **Add Data** and load the saved map:
   `visualization/maps/nyc_taxi_2025_kepler.json`.
3. Explore the pickup and drop-off layers, density heatmap, origin–destination connections, taxi zones and temporal filter.

The saved map was successfully re-imported with its datasets and configuration.

## 7. Data quality and consistency results

| Metric | Measured result |
|---|---:|
| Initial messages delivered by producer | 1,000 |
| Raw messages after duplicate replay | 1,001 |
| Clean messages | 799 |
| Processed messages | 799 |
| Rejected messages | 202 |
| Message acceptance rate | 79.82% |
| Message rejection rate | 20.18% |
| Enrichment rate among accepted messages | 100.00% |
| Unique stored trips in PostGIS | 798 |
| Unique stored trips in MongoDB | 798 |
| Matching trip IDs | 798 |
| Duplicate MongoDB trip IDs | 0 |
| Unmatched trip IDs between databases | 0 |

The difference between 799 processed messages and 798 unique stored trips is consistent with the intentional duplicate replay. The storage verification reported no duplicate or unmatched trip IDs.

### Validation errors

| Rule | Violations |
|---|---:|
| Invalid passenger count | 165 |
| Invalid fare | 42 |
| Invalid distance | 26 |
| Invalid coordinates | 11 |

A rejected record can violate several rules. Error counts therefore exceed the number of rejected messages.

## 8. Performance evaluation

### Producer benchmark

| Metric | Result |
|---|---:|
| Messages delivered | 1,000 |
| Failed messages | 0 |
| Ingestion duration | 12.67 s |
| Producer throughput | 78.91 messages/s |

### End-to-end latency

| Metric | PostGIS | MongoDB |
|---|---:|---:|
| Measured trips | 798 | 798 |
| Mean latency | 18.52 s | 17.70 s |
| Median latency | 18.56 s | 17.53 s |
| 95th-percentile latency | 26.18 s | 24.91 s |

These latencies include Kafka transport, micro-batch processing and database storage. They are not isolated database write timings.

### Database index benchmark

| Database | Median without index | Median with index | Median speedup |
|---|---:|---:|---:|
| PostGIS | 3.3261 ms | 2.8683 ms | 1.16× |
| MongoDB | 4.7951 ms | 4.3568 ms | 1.10× |

The tested query matched 41 trips in each database. These are small-sample measurements on a local environment; they do not establish universal database performance rankings. MongoDB's mean query time increased slightly with the index in this particular test even though its median improved.

## 9. Business analytics

| Indicator | Result |
|---|---:|
| Unique stored trips | 798 |
| Passengers | 1,045 |
| Recorded fare revenue | $13,757.30 |
| Average fare | $17.24 |
| Total distance | 3,926.72 km |
| Average distance | 4.92 km |
| Average duration | 14.17 min |
| Mean trip speed | 17.85 km/h |
| Mean individual fare per km | $4.95/km |

The analytics support taxi activity analysis by day and hour, demand by zone and borough, origin–destination flows, payment distribution and fare/distance analysis. Recorded fare revenue is the sum of recorded fares, not profit or total driver earnings.

## 10. Workflow orchestration

The main DolphinScheduler workflow coordinates report generation and verification:

```mermaid
flowchart LR
    A[Quality Metrics] --> B[Error Analysis]
    B --> C[Storage Verification]
    C --> D[Export Analytics]
```

- **Taxi_Quality_Analytics_Workflow:** sequential quality, error, storage and analytics tasks.
- **Taxi_Retry_Test_Workflow:** separate workflow for demonstrating retry behavior.

Exported workflow diagrams and container runtime script copies are stored under `orchestration/`. The diagrams are PNG documentation, not importable workflow definitions; recreate workflow tasks and their dependencies in DolphinScheduler when deploying to a new instance.

## 11. Final visualization

**Streamlit dashboard:** four sections cover business metrics, data quality, performance and storage consistency. It reads report snapshots and provides access to the saved Kepler.gl map.

**Kepler.gl map:** combines 798 stored trips and 263 taxi zones, with pickup/drop-off visualization, demand density, zone-level analysis and temporal exploration.

Trip points represent taxi-zone locations rather than exact GPS pickup and drop-off coordinates. Origin–destination arcs visualize connections between zones, not actual driven paths. Zone-level precomputed aggregates do not dynamically change with the trip time filter.

## 12. Limitations and future work

- Historical replay simulates a real-time source.
- The benchmark uses a 1,000-record sample on local hardware.
- Dashboard and map use saved data snapshots, not live database or Kafka monitoring.
- Perform larger-scale benchmarks and compare query plans across representative workloads.
- Automate infrastructure initialization and configuration for reproducible fresh deployments.
- Extend the common trip schema to incorporate additional dataset-specific fields where useful.

## Conclusion

The project demonstrates a complete geospatial Big Data processing chain, from historical trip replay to validation, enrichment, dual-database storage, analysis, orchestration and visualization. The tested run provides matching trip identifiers across the two databases, measurable performance results and reusable analytical outputs.
