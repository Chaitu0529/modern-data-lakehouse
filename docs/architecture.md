# Modern Data Lakehouse — Architecture Document

## Project Title
Modern Data Lakehouse using Azure, Apache Spark, Snowflake, Apache Airflow, Docker, and Power BI

## Objective
Build an enterprise-grade, fully automated cloud data pipeline that ingests live weather data,
stores and transforms it through medallion-layered Azure Blob Storage, loads it into Snowflake,
visualizes it in Power BI, orchestrates the workflow with Apache Airflow, packages everything
in Docker, and validates quality through GitHub Actions CI/CD.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                 │
│                   Open-Meteo REST API (free, no key)                │
└────────────────────────────┬────────────────────────────────────────┘
                             │  HTTP GET /forecast
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    INGESTION LAYER (Python)                         │
│           scripts/extract_weather.py                                │
│  • Fetches hourly weather for configurable cities                   │
│  • Normalizes JSON payload                                          │
│  • Writes timestamped .json files to data/raw/                      │
└────────────────────────────┬────────────────────────────────────────┘
                             │  azure-storage-blob SDK
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│              STORAGE — RAW LAYER (Azure Blob Storage)               │
│           Container: raw                                            │
│  • Immutable, append-only landing zone                              │
│  • Partitioned by date: raw/YYYY/MM/DD/<city>_<timestamp>.json      │
└────────────────────────────┬────────────────────────────────────────┘
                             │  PySpark read JSON
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│               TRANSFORMATION LAYER (Apache Spark)                   │
│           spark/transform_weather.py + spark/clean_data.py          │
│                                                                     │
│  Bronze  →  Raw data ingested as-is into Spark DataFrame            │
│  Silver  →  Cleaned, deduplicated, type-cast, enriched              │
│  Gold    →  Aggregated metrics per city per day                     │
└────────────────────────────┬────────────────────────────────────────┘
                             │  azure-storage-blob SDK
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│           STORAGE — PROCESSED LAYER (Azure Blob Storage)            │
│           Containers: processed (silver), gold                      │
│  • Parquet/JSON output from Spark                                   │
│  • Partitioned by date for efficient Snowflake COPY INTO            │
└────────────────────────────┬────────────────────────────────────────┘
                             │  Snowflake COPY INTO via external stage
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│              DATA WAREHOUSE LAYER (Snowflake)                       │
│           snowflake/ SQL scripts                                    │
│  • Database: WEATHER_LAKEHOUSE                                      │
│  • Schema:   WEATHER                                                │
│  • Tables:   RAW_WEATHER, WEATHER_SILVER, WEATHER_GOLD              │
│  • Views:    V_DAILY_SUMMARY, V_CITY_STATS                          │
│  • Stage:    AZURE_STAGE (points to Azure Blob gold container)      │
└────────────────────────────┬────────────────────────────────────────┘
                             │  DirectQuery / Import
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│               VISUALIZATION LAYER (Power BI)                        │
│           dashboard/                                                │
│  • Temperature trends by city                                       │
│  • Humidity and pressure KPIs                                       │
│  • Wind speed analysis                                              │
│  • Data freshness timestamp                                         │
└─────────────────────────────────────────────────────────────────────┘

           ┌──────────────────────────────────────────┐
           │         ORCHESTRATION (Airflow)           │
           │      airflow/dags/weather_pipeline.py     │
           │                                           │
           │  Task 1: extract_weather                  │
           │  Task 2: upload_raw_to_blob               │
           │  Task 3: spark_transform                  │
           │  Task 4: upload_processed_to_blob         │
           │  Task 5: load_snowflake                   │
           │  Task 6: validate_data_quality            │
           │                                           │
           │  Schedule: @daily (UTC midnight)          │
           └──────────────────────────────────────────┘

           ┌──────────────────────────────────────────┐
           │         CONTAINERIZATION (Docker)         │
           │      docker-compose.yml                   │
           │                                           │
           │  Services: airflow, spark, fastapi,       │
           │             postgres (Airflow metadata)   │
           └──────────────────────────────────────────┘

           ┌──────────────────────────────────────────┐
           │         CI/CD (GitHub Actions)            │
           │    .github/workflows/ci.yml               │
           │                                           │
           │  • Lint with flake8                       │
           │  • Run pytest unit tests                  │
           │  • Build Docker image                     │
           └──────────────────────────────────────────┘
```

---

## Medallion Architecture (Delta / Layered)

| Layer   | Storage Location           | Description                                          |
|---------|----------------------------|------------------------------------------------------|
| Bronze  | Azure Blob: raw/           | Unmodified API responses, JSON, append-only          |
| Silver  | Azure Blob: processed/     | Cleaned, typed, deduplicated, enriched               |
| Gold    | Azure Blob: gold/          | Business-level aggregates, ready for Snowflake load  |

---

## Technology Decisions

| Technology          | Role                                      | Why                                                    |
|---------------------|-------------------------------------------|--------------------------------------------------------|
| Open-Meteo API      | Data source                               | Free, no API key, rich weather attributes              |
| Azure Blob Storage  | Object storage for all layers             | Enterprise-grade, native Snowflake integration         |
| Apache Spark        | Distributed data transformation           | Industry standard; handles large-scale transformations |
| Snowflake           | Cloud data warehouse                      | ANSI SQL, separation of storage/compute, scalable      |
| Apache Airflow      | Pipeline orchestration                    | DAG-based scheduling, retries, monitoring              |
| Power BI            | Business intelligence dashboards          | Most widely used BI tool in enterprise                 |
| Docker              | Containerization and local reproducibility| Dev/prod parity; simplifies onboarding                 |
| GitHub Actions      | CI/CD                                     | Native GitHub integration, free for public repos       |
| FastAPI             | Data serving REST API                     | Async, typed, auto-docs at /docs                       |
| Python 3.13         | Primary language                          | Ecosystem breadth, Spark/Snowflake/Azure SDK support   |

---

## Data Flow (Step-by-Step)

1. **Extract** — `scripts/extract_weather.py` calls Open-Meteo API for configured cities.
   Saves `{city}_{timestamp}.json` to `data/raw/`.

2. **Upload Raw** — `scripts/upload_to_blob.py` uploads all files in `data/raw/` to
   Azure Blob Storage container `raw`.

3. **Transform** — `spark/transform_weather.py` reads raw JSON, runs bronze → silver → gold
   transformations using PySpark, and writes output JSON files to `data/processed/` and `data/gold/`.

4. **Upload Processed** — `scripts/upload_to_blob.py` uploads silver output to container `processed`
   and gold output to container `gold`.

5. **Load Snowflake** — Snowflake `COPY INTO` command reads from Azure external stage pointing
   to the `gold` container and loads `WEATHER_GOLD` table.

6. **Serve** — FastAPI reads gold-layer JSON files and exposes `/weather/summary` endpoint.

7. **Visualize** — Power BI connects to Snowflake `V_DAILY_SUMMARY` view for dashboards.

8. **Orchestrate** — Airflow DAG `weather_pipeline` chains all tasks with dependencies and
   runs on a daily schedule.

---

## Environment Variables

| Variable                        | Purpose                                        |
|---------------------------------|------------------------------------------------|
| AZURE_STORAGE_CONNECTION_STRING | Azure Blob Storage authentication              |
| CONTAINER_RAW                   | Blob container name for raw layer              |
| CONTAINER_PROCESSED             | Blob container name for processed/silver layer |
| CONTAINER_GOLD                  | Blob container name for gold layer             |
| SNOWFLAKE_ACCOUNT               | Snowflake account identifier                   |
| SNOWFLAKE_USER                  | Snowflake login username                       |
| SNOWFLAKE_PASSWORD              | Snowflake login password                       |
| SNOWFLAKE_DATABASE              | Target Snowflake database                      |
| SNOWFLAKE_SCHEMA                | Target Snowflake schema                        |
| SNOWFLAKE_WAREHOUSE             | Snowflake virtual warehouse name               |
| SNOWFLAKE_ROLE                  | Snowflake role (e.g. SYSADMIN)                 |
| CITIES                          | Comma-separated list of cities to ingest       |
| ENVIRONMENT                     | development / staging / production             |
| API_BASE_URL                    | Open-Meteo base URL                            |

---

## Directory Structure

```
modern-data-lakehouse/
├── .env                          # Secrets (not committed)
├── .env.example                  # Template (committed)
├── .gitignore
├── requirements.txt
├── docker-compose.yml
├── README.md
│
├── config/
│   ├── config.py                 # Path constants
│   └── settings.py               # Environment variable loader
│
├── scripts/
│   ├── extract_weather.py        # Open-Meteo API ingestion
│   ├── upload_to_blob.py         # Azure Blob upload
│   ├── download_from_blob.py     # Azure Blob download
│   └── utils.py                  # Shared utilities (logging, dirs)
│
├── spark/
│   ├── spark_config.py           # SparkSession factory
│   ├── clean_data.py             # Bronze / Silver / Gold builders
│   ├── transform_weather.py      # ETL orchestrator
│   └── spark_utils.py            # Spark helper utilities
│
├── snowflake/
│   ├── create_database.sql
│   ├── create_schema.sql
│   ├── create_stage.sql
│   ├── create_tables.sql
│   ├── create_views.sql          (renamed from views.sql)
│   └── load_data.sql
│
├── airflow/
│   ├── dags/
│   │   └── weather_pipeline.py   # Full production DAG
│   ├── logs/
│   └── plugins/
│
├── api/
│   ├── main.py
│   ├── routers/weather.py
│   └── schemas/weather.py
│
├── dashboard/
│   ├── export_powerbi_data.py
│   ├── powerbi_schema.json
│   └── README.md
│
├── docker/
│   ├── airflow/Dockerfile
│   ├── spark/Dockerfile
│   └── postgres/init.sql
│
├── tests/
│   ├── test_api.py
│   ├── test_blob.py
│   ├── test_spark.py
│   └── test_snowflake.py
│
├── docs/
│   ├── architecture.md           ← this file
│   ├── project_design.md
│   ├── setup.md
│   └── deployment.md
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── gold/
│
└── logs/
```
