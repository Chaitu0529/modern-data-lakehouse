# Modern Data Lakehouse

End-to-end weather data lakehouse built on the **medallion architecture** (Bronze → Silver → Gold).

![CI](https://github.com/Chaitu0529/modern-data-lakehouse/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5.1-orange)
![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29B5E8)
![Azure](https://img.shields.io/badge/Azure-Blob%20Storage-0078D4)
![Airflow](https://img.shields.io/badge/Airflow-2.9.2-017CEE)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![License](https://img.shields.io/badge/License-MIT-green)

---

## Architecture

```
Open-Meteo API
      │
      ▼
scripts/extract_weather.py     ← Phase 2  (geocoding + weather fetch)
      │ raw JSON
      ▼
Azure Blob: raw/               ← Phase 3  (upload_to_blob.py)
      │
      ▼
PySpark ETL                    ← Phase 4  (spark/transform_weather.py)
  Bronze → Silver → Gold
      │
      ├── Azure Blob: processed/, gold/
      │
      ▼
Snowflake                      ← Phase 5  (snowflake/snowflake_loader.py)
  WEATHER_SILVER, WEATHER_GOLD
      │
      ├── FastAPI /weather/summary  ← Phase 7 (api/)
      │
      └── Power BI Dashboard        ← Phase 7 (dashboard/)

Apache Airflow DAG              ← Phase 6  (airflow/dags/weather_pipeline.py)
Docker Compose                  ← Phase 8  (docker-compose.yml)
GitHub Actions CI               ← Phase 9  (.github/workflows/ci.yml)
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python, Open-Meteo API (free, no key needed) |
| Storage | Azure Blob Storage (raw / processed / gold containers) |
| Processing | PySpark 3.5.1, pandas, pyarrow |
| Warehouse | Snowflake (WEATHER_LAKEHOUSE database) |
| Orchestration | Apache Airflow 2.9.2 |
| API | FastAPI, uvicorn |
| Dashboard | Power BI Desktop (CSV or direct Snowflake) |
| Containerization | Docker, Docker Compose |
| CI/CD | GitHub Actions |
| Testing | pytest, 13+ test modules |
| Logging | Python logging with rotating file handlers |

---

## Project Structure

```
modern-data-lakehouse/
├── airflow/
│   ├── dags/
│   │   └── weather_pipeline.py   ← Full 7-task DAG
│   ├── logs/
│   └── plugins/
├── api/
│   ├── main.py                   ← FastAPI app
│   ├── routers/weather.py        ← /weather/* endpoints
│   └── schemas/weather.py        ← Pydantic response models
├── config/
│   ├── config.py                 ← Path constants
│   └── settings.py               ← .env loader (singleton)
├── dashboard/
│   ├── export_powerbi_data.py    ← CSV export for Power BI
│   └── powerbi_schema.json       ← Table schema
├── data/
│   ├── raw/weather/              ← Raw JSON from Open-Meteo
│   └── processed/
│       ├── bronze/               ← Typed raw copy (Parquet + JSON)
│       ├── silver/               ← Cleaned + enriched (Parquet)
│       └── gold/                 ← Aggregated (Parquet + data.json)
├── dbt/                          ← dbt project (analytics layer)
├── docker/
│   ├── airflow/Dockerfile
│   ├── fastapi/Dockerfile
│   └── spark/Dockerfile
├── docker-compose.yml            ← Full stack
├── docs/
│   ├── architecture.md
│   ├── setup.md
│   └── setup_snowflake.md
├── great_expectations/           ← Data quality (GE)
├── logs/                         ← pipeline.log, error.log, execution.log
├── scripts/
│   ├── extract_weather.py        ← Ingestion pipeline
│   ├── upload_to_blob.py         ← Azure Blob upload
│   ├── download_from_blob.py     ← Azure Blob download
│   ├── logging_config.py         ← Enterprise logging
│   ├── run_snowflake.py          ← Snowflake CLI runner
│   └── utils.py                  ← Shared utilities
├── snowflake/
│   ├── create_database.sql
│   ├── create_schema.sql
│   ├── create_file_format.sql
│   ├── create_stage.sql          ← ⚠ Add your SAS token
│   ├── create_tables.sql
│   ├── create_views.sql
│   └── snowflake_loader.py
├── spark/
│   ├── clean_data.py             ← Bronze / Silver / Gold builders
│   ├── spark_config.py           ← SparkSession factory
│   ├── spark_utils.py            ← Spark helpers
│   └── transform_weather.py      ← ETL orchestrator
└── tests/                        ← 13 test modules
```

---

## Quick Start

### 1. Clone and set up

```bash
git clone https://github.com/your-org/modern-data-lakehouse.git
cd modern-data-lakehouse
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
```

### 2. Configure environment

```bash
copy .env.example .env
# Edit .env and fill in:
#   SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD
#   (Azure credentials already set for demo)
```

### 3. Run the pipeline manually

```bash
# Step 1: Extract weather data
py -3.11 -m scripts.extract_weather

# Step 2: Upload raw to Azure Blob
py -3.11 -m scripts.upload_to_blob

# Step 3: Spark ETL (Bronze → Silver → Gold)
py -3.11 -m spark.transform_weather

# Step 4: Load Snowflake (DDL + COPY INTO)
py -3.11 scripts/run_snowflake.py

# Step 5: Start FastAPI
uvicorn api.main:app --reload
# Open: http://localhost:8000/docs
```

### 4. Run with Docker

```bash
docker compose up -d

# Services:
#   Airflow UI:  http://localhost:8080  (admin / admin)
#   FastAPI:     http://localhost:8000/docs
#   MinIO:       http://localhost:9001  (minioadmin / minioadmin)
#   Spark UI:    http://localhost:8081

# Trigger the DAG:
docker compose exec airflow-scheduler airflow dags trigger weather_pipeline
```

### 5. Run tests

```bash
pytest tests/ -v --timeout=120
pytest tests/ -m "not azure and not snowflake"   # skip live service tests
```

---

## Airflow DAG

**DAG ID:** `weather_pipeline`  
**Schedule:** Daily at 06:00 UTC  
**URL:** http://localhost:8080/dags/weather_pipeline

| Task | Description |
|---|---|
| `extract` | Ingest weather from Open-Meteo for all configured cities |
| `upload_raw` | Upload raw JSON → Azure Blob (raw container) |
| `spark_transform` | Bronze → Silver → Gold medallion ETL |
| `upload_processed` | Upload gold Parquet + JSON → Azure Blob (gold container) |
| `snowflake_load` | COPY INTO WEATHER_SILVER and WEATHER_GOLD |
| `validate` | Verify all output files exist and have data |
| `notify` | Write structured execution record to logs/execution.log |

---

## FastAPI Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/health` | API liveness check |
| GET | `/weather/health` | Weather router + data availability |
| GET | `/weather/summary` | All cities — gold layer aggregates |
| GET | `/weather/cities` | List of available cities |
| GET | `/weather/summary/{city}` | Single city summary (case-insensitive) |
| GET | `/docs` | Swagger UI |

---

## Power BI

### Option A: CSV import

```bash
python dashboard/export_powerbi_data.py
# Opens: Power BI Desktop → Get Data → Text/CSV → dashboard/weather_powerbi_export.csv
```

### Option B: Direct Snowflake connection

1. Power BI Desktop → Home → Get Data → Snowflake
2. Server: `<your-account>.snowflakecomputing.com`
3. Database: `WEATHER_LAKEHOUSE` → Schema: `WEATHER`
4. Tables: `WEATHER_GOLD` or Views: `V_DAILY_SUMMARY`, `V_CITY_STATS`, `V_LATEST_READINGS`

### Dashboard pages

- **Current Temperature** — Card visuals per city
- **Humidity** — Gauge / bar chart
- **Wind Speed** — Bar chart with `dominant_wind_category` slicer
- **Rainfall** — Waterfall or bar for `total_precipitation_mm`
- **Pressure** — Line chart over time
- **Daily Trends** — Multi-line `record_date` vs temperature by city
- **Forecast Analysis** — Conditional formatting on weather code

---

## Logging

Three rotating log files in `logs/`:

| File | Content | Rotation |
|---|---|---|
| `pipeline.log` | All INFO+ messages from every stage | Daily, 30-day retention |
| `error.log` | ERROR+ only — fast failure triage | Daily, 30-day retention |
| `execution.log` | Structured JSON records per run | Append (never rotated) |

---

## Configuration

Everything is driven by `.env`. Never hardcode credentials.

| Variable | Purpose |
|---|---|
| `CITIES` | Comma-separated city names to ingest |
| `API_BASE_URL` | Open-Meteo base URL |
| `AZURE_STORAGE_CONNECTION_STRING` | Azure Blob auth |
| `CONTAINER_RAW` / `_PROCESSED` / `_GOLD` | Container names |
| `SNOWFLAKE_ACCOUNT` | Snowflake account identifier |
| `SNOWFLAKE_USER` | Snowflake username |
| `SNOWFLAKE_PASSWORD` | Snowflake password |
| `SNOWFLAKE_DATABASE` | Default: `WEATHER_LAKEHOUSE` |
| `SNOWFLAKE_SCHEMA` | Default: `WEATHER` |

---

## CI/CD

GitHub Actions runs on every push and PR to `main`:

1. **Lint** — flake8 code quality check  
2. **Test** — pytest unit tests (offline, no credentials needed)  
3. **Build** — Docker image build for FastAPI, Airflow, Spark  
4. **API test** — FastAPI endpoint tests post-build  

---

## 📊 Power BI Dashboard

The Power BI dashboard visualizes the processed weather analytics data generated from the Modern Data Lakehouse pipeline.

Data flows end-to-end through:

```
Open-Meteo API → Azure Blob Storage → Apache Spark ETL → Snowflake → Power BI Dashboard
```

The dashboard connects directly to the **WEATHER_GOLD** table in Snowflake (or via CSV export from `dashboard/weather_powerbi_export.csv`) and provides real-time interactive weather analytics across 5 global cities: **London, Paris, New York, Tokyo, Mumbai**.

---

### Dashboard Features

| Feature | Description |
|---|---|
| 🌡️ **Average Temperature** | Current average temperature (°C) across all cities |
| 💧 **Average Humidity** | Average relative humidity (%) across all cities |
| 💨 **Average Wind Speed** | Average wind speed (km/h) with city-level breakdown |
| 🔵 **Average Pressure** | Mean sea-level atmospheric pressure (hPa) |
| 📈 **Temperature Trend** | Line chart — temperature over time by record date |
| 🏙️ **Wind Speed by City** | Horizontal bar chart comparing wind speed per city |
| 🥧 **Humidity Distribution** | Pie chart showing humidity share per city |
| 🗺️ **Interactive Weather Map** | Bing Maps visual showing temperature by city location |

---

### How to Connect Power BI

**Option A — Direct Snowflake Connection:**
1. Power BI Desktop → Home → **Get Data** → **Snowflake**
2. Server: `<your-account>.snowflakecomputing.com`
3. Warehouse: `COMPUTE_WH`
4. Database: `WEATHER_LAKEHOUSE` → Schema: `WEATHER`
5. Select table: `WEATHER_GOLD` or view: `V_DAILY_SUMMARY`

**Option B — CSV Import:**
```bash
python dashboard/export_powerbi_data.py
# Then: Power BI Desktop → Get Data → Text/CSV → dashboard/weather_powerbi_export.csv
```

---

### Dashboard Preview

#### Dashboard Overview
![Dashboard Overview](dashboard/dashboard_overview.png)

#### Dashboard Visualizations
![Dashboard Visualizations](dashboard/dashboard_visualizations.png)

---

## License

MIT
