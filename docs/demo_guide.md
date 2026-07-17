# 15-Minute Demo Guide — Modern Data Lakehouse

## Setup (before the demo, 5 minutes)

```bash
# Start services
docker compose up -d

# Or run pipeline manually to pre-populate data
py -3.11 -m scripts.extract_weather
py -3.11 -m spark.transform_weather
uvicorn api.main:app --port 8000 &
```

---

## Demo Script

### Minute 0–2: Project Introduction

> "This is an end-to-end data engineering project built on the medallion architecture.
> It ingests real-time weather data for 5 global cities, transforms it through
> Bronze, Silver, and Gold layers using PySpark, stores it in Snowflake, and
> serves it via a FastAPI REST API and Power BI dashboard."

**Show:** Project folder structure in VS Code / Kiro

---

### Minute 2–4: Configuration

> "Everything is driven by a single `.env` file. No credentials are hardcoded anywhere."

**Show:** `.env` file (minus Snowflake password)

> "The `config/settings.py` singleton loads all environment variables once at startup.
> Every module imports from settings — never from `os.getenv` directly."

**Show:** `config/settings.py` — `settings.cities`, `settings.snowflake_configured`

---

### Minute 4–6: Extraction (Phase 2)

> "Phase 2: We call the Open-Meteo geocoding API to get coordinates,
> then the weather API for current conditions. Full retry logic with exponential backoff."

**Show/Run:**
```bash
py -3.11 -m scripts.extract_weather
```
**Show:** `data/raw/weather/london_*.json` — open one file

---

### Minute 6–9: Spark ETL (Phase 4)

> "Phase 4: PySpark transforms raw JSON through three medallion layers.
> Bronze is a typed copy. Silver adds timestamp parsing, wind categories,
> heat index, and deduplication. Gold aggregates by city and date."

**Show/Run:**
```bash
py -3.11 -m spark.transform_weather
```

**Show:**
- `data/processed/bronze/weather_bronze.parquet`
- `data/processed/silver/weather_silver.parquet`
- `data/processed/gold/data.json` — open and walk through the fields

---

### Minute 9–10: FastAPI (Phase 7)

> "The FastAPI serves the gold layer directly as a REST API."

**Open browser:** http://localhost:8000/docs

**Demo:**
- `GET /health` → 200 OK
- `GET /weather/summary` → 5 city records
- `GET /weather/summary/london` → single city
- `GET /weather/cities` → sorted list

---

### Minute 10–11: Airflow (Phase 6)

**Open browser:** http://localhost:8080

> "The Airflow DAG orchestrates the full pipeline daily at 06:00 UTC.
> Seven tasks: extract, upload raw, Spark transform, upload processed,
> Snowflake load, validate, and notify."

**Show:** DAG graph view — 7 tasks wired in sequence

---

### Minute 11–12: Snowflake (Phase 5)

> "Gold and Silver Parquet files are loaded into Snowflake via COPY INTO.
> The tables are pre-built with a medallion schema matching the Spark output."

**Show Snowflake worksheet:**
```sql
SELECT * FROM WEATHER_LAKEHOUSE.WEATHER.V_DAILY_SUMMARY;
SELECT * FROM WEATHER_LAKEHOUSE.WEATHER.V_CITY_STATS;
```

---

### Minute 12–13: Power BI (Phase 7)

**Open Power BI Desktop** (pre-built .pbix if available)

**Show dashboards:**
- Current Temperature by city (Card + Bar chart)
- Humidity gauge
- Daily Trends line chart
- Wind Speed bar
- Rainfall waterfall

> "Power BI connects directly to Snowflake or reads the CSV export."

---

### Minute 13–14: CI/CD (Phase 9)

**Open GitHub:** `.github/workflows/ci.yml`

> "GitHub Actions runs on every push:
> 1. flake8 linting
> 2. pytest unit tests — 100% offline, no credentials
> 3. Docker build for all 3 images
> 4. FastAPI container health check"

---

### Minute 14–15: Logging & Tests (Phase 10)

**Show:**
```bash
cat logs/pipeline.log
cat logs/execution.log | python -m json.tool  # pretty-print
pytest tests/ -v --timeout=120 -q
```

> "13 test modules covering extract, blob, Spark, Snowflake, API, Airflow, and integration.
> Enterprise logging writes to pipeline.log, error.log, and execution.log."

---

## Q&A Prompts

- "Why did you choose Open-Meteo over OpenWeatherMap?" → Free, no API key, reliable
- "Why PySpark instead of pandas?" → Horizontal scalability, Snowflake COPY INTO compatibility
- "Why Snowflake?" → Cloud-native, pay-per-query, COPY INTO from blob, views for Power BI
- "How would you scale this?" → Spark cluster mode, Airflow KEDA autoscaler, Snowflake multi-cluster
- "How do you handle schema changes?" → Bronze stores raw schema; Silver/Gold use explicit schemas
