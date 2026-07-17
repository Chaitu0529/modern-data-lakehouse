# Deployment Guide — Modern Data Lakehouse

## Prerequisites

| Tool | Version | Check |
|---|---|---|
| Python | 3.11.x | `py -3.11 --version` |
| Docker Desktop | 25+ | `docker --version` |
| Java | 17+ (for Spark) | `java -version` |
| Git | Any | `git --version` |

---

## Phase 1 — Local Setup

### 1.1 Clone

```bash
git clone https://github.com/your-org/modern-data-lakehouse.git
cd modern-data-lakehouse
```

### 1.2 Virtual environment

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
source .venv/bin/activate       # macOS/Linux
pip install -r requirements.txt
```

### 1.3 Environment variables

```bash
copy .env.example .env          # Windows
cp .env.example .env            # macOS/Linux
```

Edit `.env` and fill in:

```
SNOWFLAKE_ACCOUNT=abc12345.us-east-1
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
```

Azure credentials are pre-configured in `.env` for the demo account `mdlakehousechaithanya`.

---

## Phase 2 — Run Pipeline Manually

```bash
# Ingest weather data (5 cities)
py -3.11 -m scripts.extract_weather

# Upload raw JSON to Azure Blob
py -3.11 -c "
from config.config import RAW_WEATHER_DIR
from config.settings import settings
from scripts.upload_to_blob import upload_directory
report = upload_directory(RAW_WEATHER_DIR, container=settings.container_raw, blob_prefix='weather')
print(f'Uploaded: {report.uploaded}, Failed: {report.failed}')
"

# Spark ETL: Bronze → Silver → Gold
py -3.11 -m spark.transform_weather

# Snowflake DDL + COPY INTO (first run only — includes DDL)
py -3.11 scripts/run_snowflake.py

# Subsequent daily runs (skip DDL)
py -3.11 scripts/run_snowflake.py --no-ddl

# Start FastAPI
uvicorn api.main:app --host 0.0.0.0 --port 8000 --reload
```

---

## Phase 3 — Run with Docker Compose

### 3.1 Build and start

```bash
docker compose up -d --build
```

### 3.2 Check service health

```bash
docker compose ps
docker compose logs fastapi
docker compose logs airflow-webserver
```

### 3.3 Service URLs

| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8080 | admin / admin |
| FastAPI Swagger | http://localhost:8000/docs | none |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI | http://localhost:8081 | none |

### 3.4 Trigger the DAG

```bash
# Via CLI
docker compose exec airflow-scheduler \
  airflow dags trigger weather_pipeline

# Or visit http://localhost:8080 → weather_pipeline → Trigger DAG
```

### 3.5 Tear down

```bash
docker compose down          # stops containers, keeps volumes
docker compose down -v       # stops containers AND deletes volumes
```

---

## Phase 4 — Snowflake Setup (one-time)

See `docs/setup_snowflake.md` for the full Snowflake guide.

Quick summary:

```bash
# 1. Fill in SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD in .env
# 2. Generate Azure SAS token (Azure Portal → Storage Account → SAS)
# 3. Paste SAS token into snowflake/create_stage.sql
# 4. Run DDL
py -3.11 scripts/run_snowflake.py
```

---

## Phase 5 — Power BI

### Option A: CSV
```bash
python dashboard/export_powerbi_data.py
# Then: Power BI Desktop → Get Data → Text/CSV → dashboard/weather_powerbi_export.csv
```

### Option B: Direct Snowflake
1. Power BI Desktop → Home → Get Data → Snowflake
2. Server: `<account>.snowflakecomputing.com`
3. Warehouse: `COMPUTE_WH`
4. Database: `WEATHER_LAKEHOUSE` → Schema: `WEATHER`
5. Import `WEATHER_GOLD` or views `V_DAILY_SUMMARY`, `V_CITY_STATS`

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `HADOOP_HOME unset` | Use `py -3.11` not `python` |
| `Connection reset` (Spark) | Ensure `PYSPARK_PYTHON=python3.11` |
| `250001 Could not connect` (Snowflake) | Remove `.snowflakecomputing.com` from SNOWFLAKE_ACCOUNT |
| `390100 Incorrect username` | Check SNOWFLAKE_USER and SNOWFLAKE_PASSWORD |
| `Stage has no Parquet files` | Run ETL first, then Snowflake load |
| `FastAPI 404 on /weather/summary` | Run ETL to generate data.json |
| Docker `permission denied` | Run Docker Desktop as Administrator |
| Airflow DAG not visible | Wait 30s for scheduler to scan dags/ folder |
