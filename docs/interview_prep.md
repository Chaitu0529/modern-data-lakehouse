# 50 Data Engineering Interview Questions & Answers
## Modern Data Lakehouse Project

---

### Architecture & Design

**1. What is the medallion architecture?**
A layered data organization pattern: Bronze (raw ingestion), Silver (cleaned/enriched), Gold (business-aggregated). Each layer has a clear purpose and increases data quality. Bronze is append-only. Silver is deduplicated and typed. Gold is query-optimized for BI tools.

**2. Why three layers instead of just raw + analytics?**
Silver acts as a checkpoint — it validates, cleans, and enriches data before aggregation. Without it, bad data propagates silently to Gold. It also allows multiple Gold views from the same Silver base without re-cleaning.

**3. How does your Bronze layer differ from Silver?**
Bronze renames `timestamp` → `obs_timestamp` and enforces a typed schema (19 StructFields). It is a schema-validated copy of raw JSON. Silver parses timestamps as TIMESTAMP, extracts date/hour columns, normalizes strings, drops nulls, deduplicates, and adds computed columns (wind_category, heat_index, is_daytime).

**4. Why did you choose PySpark for transformation instead of pandas?**
PySpark handles datasets larger than driver memory. COPY INTO Snowflake expects Parquet in Snappy compression — PySpark produces this natively. Also, the Spark DataFrame API maps directly to Snowflake column types via pyarrow.

**5. What is a data lakehouse vs a data warehouse?**
A data lake stores raw files (JSON, Parquet) cheaply in object storage. A data warehouse (like Snowflake) stores structured tables optimized for SQL queries. A lakehouse combines both: object storage for raw/processed data + a warehouse for analytics. This project implements that pattern: Azure Blob (lake) + Snowflake (warehouse).

---

### PySpark

**6. What is a SparkSession and why is there only one per application?**
SparkSession is the entry point to all Spark functionality. It manages the JVM, the execution plan, and the cluster connection. Multiple sessions in one process would spawn duplicate JVMs and cause resource contention.

**7. Explain lazy evaluation in Spark.**
Transformations (filter, select, join) build a logical plan but do not execute. Execution only starts at an action (count, collect, write). This allows Spark to optimize the full plan end-to-end (predicate pushdown, join reordering) before any data moves.

**8. What is coalesce(1) and when did you use it?**
coalesce(1) merges all partitions into a single output file. I used it in `_write_parquet()` (via pandas conversion) so each medallion layer produces exactly one Parquet file — simplifying Snowflake COPY INTO which needs a predictable file path.

**9. Why does your project use pandas → pyarrow → Parquet instead of df.write.parquet()?**
`df.write.parquet()` uses the Hadoop filesystem layer which requires HADOOP_HOME on Windows. For small datasets (5 cities), converting to pandas and writing via pyarrow is faster and avoids the Hadoop dependency entirely.

**10. How do you deduplicate in Silver?**
`dropDuplicates(["city_normalized", "record_date", "temperature_celsius"])` — this key combination ensures one record per city per observation. Temperature is included because two records for the same city/date but different temperatures are genuinely different observations.

**11. What is a Window function? Give your usage.**
A Window function computes values over a sliding group of rows without collapsing them. In Gold, I used `Window.partitionBy("city_normalized", "record_date").orderBy(col("count").desc())` to find the dominant weather code — the most frequent weather_code per city per date.

**12. How do you handle null values in Spark?**
Silver uses `dropna(subset=["city_normalized", "record_date", "temperature_celsius", "relative_humidity_pct", "wind_speed_kmh"])` — any record missing required fields is dropped. Optional fields (heat_index_celsius) use `when/otherwise` expressions with null as the default.

---

### Azure Blob Storage

**13. What is a SAS token and when does it expire?**
Shared Access Signature — a URI that grants limited access to storage resources for a specific duration. I generate a SAS with Read+List permissions on Container+Object, expiring 1 year from creation. Snowflake uses this SAS token in the external stage definition.

**14. How does your upload_to_blob.py handle retries?**
Three retry attempts with exponential backoff (1s, 2s, 4s). Retries on `ServiceRequestError` (network issues). No retry on `ResourceNotFoundError` (file doesn't exist — retry won't help). After success, verifies blob size matches local file size.

**15. What is date-partitioned blob path? Why use it?**
`weather/2026/07/09/london_20260709T060000Z.json` — partitioning by year/month/day allows Snowflake stages to use date predicates, Azure Data Factory to process incremental loads, and Azure Storage lifecycle policies to tier old data automatically.

**16. How do you ensure atomic writes for downloads?**
Write to a `.tmp` file first, then `Path.rename()` to the final path. If the download fails mid-stream, the partial `.tmp` file is deleted — the final file is never left corrupted.

---

### Snowflake

**17. What is COPY INTO and why is it better than INSERT?**
COPY INTO loads data in bulk from a stage (file) directly into a table using Snowflake's micro-partition format. It is 10–100x faster than row-by-row INSERT, supports parallel file loading, and handles schema mapping via column projections in the SELECT.

**18. What is a Snowflake stage?**
A named reference to an external storage location (Azure Blob in this case). AZURE_GOLD_STAGE points to the gold container on `mdlakehousechaithanya` with a SAS token for auth. LIST @stage shows files; COPY INTO reads them.

**19. Why TRUNCATE + COPY INTO instead of incremental merge?**
Daily weather data is small (5 cities × 1 record = 5 rows). Full reload is simpler, idempotent, and avoids MERGE complexity. For larger datasets with millions of rows, a MERGE on (city_normalized, record_date) would be more appropriate.

**20. What is a file format in Snowflake?**
A named object that describes how to parse files: FF_PARQUET with `USE_LOGICAL_TYPE=TRUE` so Snowflake reads Parquet timestamps as TIMESTAMP_NTZ rather than INT96. FF_JSON strips the outer array for JSON arrays.

**21. Explain your Snowflake views.**
- `V_DAILY_SUMMARY` — joins WEATHER_GOLD with human-readable weather descriptions
- `V_CITY_STATS` — aggregates across dates: all-time max/min temp, avg humidity per city
- `V_LATEST_READINGS` — most recent record per city (ROW_NUMBER OVER PARTITION)
- `V_7DAY_ROLLING_AVG` — 7-day rolling average temperature per city (AVG OVER ROWS)
- `V_TEMPERATURE_ANOMALY` — current temp vs historical mean, flags outliers

---

### Apache Airflow

**22. What is a DAG in Airflow?**
Directed Acyclic Graph — a collection of tasks with defined dependencies. Directed means tasks have a direction (upstream → downstream). Acyclic means no cycles (Task A cannot depend on Task B if B depends on A). In our DAG: extract → upload_raw → spark_transform → … → notify.

**23. How do you pass data between tasks in Airflow?**
XCom (cross-communication). Tasks return a dict which Airflow serializes to the metadata DB. Downstream tasks call `ti.xcom_pull(task_ids="extract")` to retrieve it. In `task_notify`, we pull XCom from all 6 upstream tasks to build the run summary.

**24. What is trigger_rule and when did you use it?**
`trigger_rule` controls when a task runs relative to its upstream tasks. The default is `all_success`. I set `trigger_rule="all_done"` on the `notify` task so it runs and writes the execution log even if upstream tasks failed — ensuring we always have a complete audit trail.

**25. What is `schedule="0 6 * * *"`?**
A cron expression: run at minute 0, hour 6, every day of the month, every month, every day of the week. This means 06:00 UTC daily. We use UTC to avoid daylight saving ambiguity.

**26. What is `catchup=False`?**
Prevents Airflow from backfilling missed runs since `start_date`. With catchup=True, if the DAG was paused for a week, Airflow would try to run it 7 times. We set False because each daily run is independent and re-running old dates doesn't add value.

**27. How does your DAG handle Snowflake being unavailable?**
`task_snowflake_load` checks `settings.snowflake_configured`. If credentials are not set, it returns `{"status": "skipped"}` without raising. The downstream `validate` task still runs against local files. The `notify` task records the skipped status in the execution log.

---

### FastAPI

**28. What is Pydantic and why use it?**
Pydantic validates and serializes Python objects using type hints. FastAPI uses it to auto-validate request bodies and response schemas. If the API returns a dict missing `city`, Pydantic raises a ValidationError at the serialization step rather than silently returning bad data.

**29. How does your WeatherSummary handle backward compatibility?**
The `temperature` and `humidity` alias fields are auto-populated in `model_post_init` from `avg_temperature_celsius` and `avg_relative_humidity_pct`. Power BI and older consumers that use the aliases still work without any change.

**30. What is CORS and why did you add it?**
Cross-Origin Resource Sharing. Browsers block JavaScript from calling an API on a different domain unless the API returns the correct CORS headers. I added `CORSMiddleware(allow_origins=["*"])` so Power BI's web refresh and local dashboards can query the API.

**31. What is TestClient in FastAPI testing?**
FastAPI's TestClient wraps Starlette's ASGI transport. It makes HTTP requests directly to the ASGI app in-process without starting a real server. Tests run in milliseconds and don't need a running server or open port.

---

### Docker

**32. What is the difference between `docker build` and `docker compose up --build`?**
`docker build` builds a single image. `docker compose up --build` builds all images defined in docker-compose.yml that have a `build:` key, then creates and starts all containers in the correct dependency order.

**33. What is a multi-stage build? Did you use it?**
A Dockerfile with multiple FROM instructions. Earlier stages build/compile assets; the final stage copies only the artifacts, leaving build tools behind. This reduces image size. This project doesn't use multi-stage builds — a good future enhancement for production.

**34. How do environment variables flow into Docker containers in your setup?**
The `docker-compose.yml` `x-airflow-common` anchor defines `environment:` with `${VAR:-default}` expressions. Docker reads `${VAR}` from the host environment or `.env` file at the project root. This means the same `.env` file drives both local and containerized runs.

**35. Why does the Airflow container mount the whole project?**
`- .:/opt/airflow/project` mounts the project code so the DAG can import `scripts.extract_weather`, `spark.transform_weather`, etc. without copying code into the image at build time. This enables live code reloading during development.

---

### CI/CD

**36. What does your GitHub Actions workflow do?**
Four jobs: (1) flake8 lint, (2) pytest unit tests with Java 17 for PySpark, (3) Docker build for all 3 images, (4) FastAPI container start + curl /health smoke test.

**37. Why do tests run without Snowflake/Azure credentials in CI?**
All external calls are mocked using `unittest.mock.patch`. The CI `env:` block sets `SNOWFLAKE_ACCOUNT=""` and `AZURE_STORAGE_CONNECTION_STRING=""`. Tests that require live services are marked with `@pytest.mark.azure` or `@pytest.mark.snowflake` and excluded from CI with `-m "not azure and not snowflake"`.

**38. What is Docker layer caching and how do you use it?**
Docker caches each Dockerfile layer. If `requirements.txt` hasn't changed, `pip install` is not re-run. In docker/build-push-action, `cache-from: type=gha` / `cache-to: type=gha,mode=max` stores the layer cache in GitHub Actions Cache, making subsequent builds ~10x faster.

---

### Testing

**39. What is the difference between a unit test and an integration test?**
Unit tests test a single function/class in isolation, with all dependencies mocked. Integration tests test multiple components together using real I/O (real files, real Spark session, real HTTP). Integration tests are slower but catch bugs at component boundaries.

**40. How do you test Spark transformations without starting a full cluster?**
Using `master="local[2]"` — Spark runs entirely in-process with 2 threads. No cluster, no YARN, no network. One `session`-scoped SparkSession fixture is shared across all test classes to avoid the 50-second startup cost per test.

**41. Why `session`-scoped fixtures for Spark?**
PySpark takes ~50 seconds to start on Windows. If each test class created its own SparkSession, the suite would take 50s × 12 classes = 600 seconds. Session scope starts Spark once and shares it across the entire run, reducing total test time from ~600s to ~90s.

**42. How do you test Azure Blob operations without hitting Azure?**
`unittest.mock.patch("scripts.upload_to_blob._get_service_client", return_value=mock_service)` — all Azure SDK calls go to MagicMock objects. The test verifies that our code calls the SDK with the right arguments, not that Azure responds correctly.

**43. What is monkeypatch in pytest?**
A pytest fixture that temporarily replaces attributes, functions, or environment variables during a test and automatically restores them afterward. Used in FastAPI tests to `chdir` to `tmp_path` so the router reads `data/processed/gold/data.json` from the temp directory.

**44. What is `tmp_path` in pytest?**
A pytest fixture that provides a fresh `pathlib.Path` pointing to a unique temporary directory per test. It is automatically cleaned up after the test. Used to write test files without polluting the real `data/` directory.

---

### Data Engineering Concepts

**45. What is schema evolution and how would you handle it?**
When the upstream API adds a new field (e.g., `uv_index`). In Bronze, the JSON reader with `mode="PERMISSIVE"` accepts unknown fields — they land as nulls. Silver would need a schema update to include the new column. Gold aggregations would be updated separately. Snowflake `ALTER TABLE ADD COLUMN` handles the warehouse side.

**46. What is idempotency and why does it matter in pipelines?**
An idempotent operation produces the same result regardless of how many times it runs. TRUNCATE + COPY INTO is idempotent — running it twice produces exactly one copy of the data. Non-idempotent pipelines (like INSERT without deduplication) create duplicate records on re-runs.

**47. What is late-arriving data?**
Data that arrives after its nominal time period has been processed. For example, Tokyo weather data arriving 2 hours late when the pipeline already ran. Handled by including an `ingestion_date` column so downstream processes can distinguish observation time from ingestion time.

**48. How would you scale this pipeline to 1,000 cities?**
- Spark: already scales horizontally — deploy on EMR or Databricks with auto-scaling
- Airflow: switch from LocalExecutor to KubernetesExecutor for parallel task execution
- Snowflake: multi-cluster warehouse for concurrent queries
- Azure Blob: partition by continent to parallelize uploads
- API: add Redis caching layer so 1,000-city summary doesn't re-read disk on every request

**49. What is a checkpoint in data pipelines?**
A saved state that allows resuming from a known good point after failure. In Spark Streaming, checkpoints store offset positions. In Airflow, task state in Postgres is the checkpoint — failed tasks retry without re-running successful upstream tasks.

**50. How would you add real-time streaming to this project?**
Replace the daily batch extract with Kafka producers writing weather events in real-time. Use Spark Structured Streaming to consume from Kafka, process through Silver/Gold transformations with micro-batches, and write to Snowflake via Snowpipe (auto-ingest from Blob) or Kafka Connector. Airflow DAG becomes a streaming job monitor rather than an orchestrator.

---

## STAR Interview Story

### Situation
I needed a portfolio project demonstrating full-stack data engineering skills: ingestion, transformation, storage, orchestration, serving, and deployment.

### Task
Design and build a production-grade data lakehouse from scratch — covering every layer of the modern data stack with real cloud services, not just local files.

### Action
- Built a 10-phase project over the course of the program
- Integrated 8 technologies: Python, PySpark, Azure Blob, Snowflake, Airflow, FastAPI, Docker, GitHub Actions
- Wrote 13 test modules with unit, integration, and API tests
- Implemented enterprise logging with 3 rotating log files
- Created a full deployment guide, CI pipeline, and demo guide
- Every credential and URL is configurable via `.env` — nothing is hardcoded

### Result
- A fully working end-to-end pipeline that ingests live weather data daily for 5 global cities
- Gold-layer Parquet loaded into Snowflake with 5 analytical views
- FastAPI serving the data with 5 endpoints (Swagger documented)
- Power BI dashboard with 7 report pages
- CI/CD pipeline on GitHub Actions: lint + test + Docker build in ~4 minutes
- 100% offline test suite — all tests pass without any credentials

---

## GitHub Repository Description

```
Modern Data Lakehouse: End-to-end weather data pipeline using PySpark medallion 
architecture (Bronze/Silver/Gold), Azure Blob Storage, Snowflake, Apache Airflow, 
FastAPI, and Power BI. Fully containerized with Docker Compose, tested with pytest, 
and deployed via GitHub Actions CI/CD.
```

---

## Resume Project Description

```
Modern Data Lakehouse | Python, PySpark, Azure, Snowflake, Airflow, FastAPI, Docker

Built end-to-end weather data pipeline using the medallion architecture 
(Bronze/Silver/Gold). Ingested real-time data from Open-Meteo API for 5 global 
cities, transformed with PySpark, stored in Azure Blob Storage, loaded into 
Snowflake via COPY INTO, served via FastAPI REST API, and visualized in Power BI. 
Orchestrated with Apache Airflow (7-task DAG, daily schedule). Fully containerized 
with Docker Compose, 13 pytest test modules, and GitHub Actions CI/CD pipeline.
```

---

## LinkedIn Project Description

```
🏗️ Modern Data Lakehouse — Full Stack Data Engineering Project

Built a production-grade weather data pipeline from scratch using:

✅ Apache Airflow — 7-task DAG orchestrating the full pipeline daily
✅ PySpark — Bronze → Silver → Gold medallion ETL (dedup, enrichment, aggregation)
✅ Azure Blob Storage — 3-container data lake (raw, processed, gold)
✅ Snowflake — COPY INTO from Azure stages, 5 analytical views
✅ FastAPI — REST API with 5 endpoints (Swagger UI, CORS)
✅ Power BI — 7-page dashboard with Snowflake direct connect
✅ Docker Compose — full stack in one command
✅ GitHub Actions — lint + test + build in 4 minutes

Key engineering decisions:
• Medallion architecture for progressive data quality
• Snowflake COPY INTO for bulk loading (10-100x faster than INSERT)
• Date-partitioned Azure Blob paths for incremental processing
• Enterprise logging: pipeline.log, error.log, execution.log (rotating)
• All credentials in .env — zero hardcoded values

🔗 GitHub: [link]
#DataEngineering #Python #PySpark #Snowflake #Airflow #Azure #FastAPI #Docker
```

---

## Future Enhancements

1. **Real-time streaming** — Replace batch extract with Kafka + Spark Structured Streaming + Snowpipe
2. **Multi-cluster Snowflake** — Separate warehouse for ETL vs BI queries to prevent resource contention
3. **Delta Lake** — Replace plain Parquet with Delta format for ACID transactions, time-travel, and schema evolution
4. **Great Expectations** — Add data quality checkpoints at each medallion layer transition
5. **dbt models** — Move Snowflake Silver/Gold transformations to dbt for version-controlled SQL
6. **Kubernetes** — Deploy Airflow on KubernetesExecutor for elastic task scaling
7. **Redis caching** — Cache FastAPI responses to reduce Snowflake queries for Power BI dashboard
8. **ML layer** — Add a Platinum layer with temperature forecasting using Prophet or XGBoost
9. **Alerting** — Slack/PagerDuty notifications from the `notify` Airflow task on failures
10. **Multi-region** — Replicate to a second Azure region for DR; Snowflake Business Critical for failover

---

## PowerPoint Presentation Content

### Slide 1 — Title
Modern Data Lakehouse
End-to-End Weather Analytics Pipeline

### Slide 2 — Architecture Diagram
[See docs/architecture.png]
Open-Meteo → Azure Blob → PySpark → Snowflake → FastAPI → Power BI
Orchestrated by Airflow | Containerized with Docker | CI/CD via GitHub Actions

### Slide 3 — Tech Stack
Python 3.11 | PySpark 3.5.1 | Azure Blob Storage | Snowflake
Apache Airflow 2.9.2 | FastAPI | Docker | GitHub Actions

### Slide 4 — Medallion Architecture
Bronze: Raw, typed copy of API response (19 columns)
Silver: Cleaned, deduplicated, enriched (adds wind_category, heat_index, is_daytime)
Gold: City-date aggregations (13 metrics, dominant weather code)

### Slide 5 — Data Flow
1. Open-Meteo geocoding → weather API → JSON files (5 cities)
2. Upload to Azure Blob raw/ container
3. Spark ETL → Bronze → Silver → Gold Parquet
4. Upload Gold to Azure Blob gold/ container
5. Snowflake COPY INTO from Azure stage
6. FastAPI reads Gold JSON → /weather/summary
7. Power BI connects to Snowflake or reads CSV

### Slide 6 — Airflow DAG
7-task graph: extract → upload_raw → spark_transform → upload_processed → snowflake_load → validate → notify
Daily at 06:00 UTC | catchup=False | max_active_runs=1 | retry=2

### Slide 7 — Snowflake Schema
Tables: WEATHER_BRONZE, WEATHER_SILVER, WEATHER_GOLD
Views: V_DAILY_SUMMARY, V_CITY_STATS, V_LATEST_READINGS, V_7DAY_ROLLING_AVG, V_TEMPERATURE_ANOMALY

### Slide 8 — FastAPI Endpoints
GET /health | GET /weather/health | GET /weather/summary
GET /weather/cities | GET /weather/summary/{city}
Swagger UI at /docs | CORS enabled

### Slide 9 — Testing & CI
13 test modules | pytest | All offline (mocked)
GitHub Actions: lint → test → build → smoke test
4-minute pipeline on every push

### Slide 10 — Key Engineering Decisions
• Medallion architecture: progressive data quality gates
• Snowflake COPY INTO: bulk loading from Azure stages
• PySpark: horizontally scalable transformations
• FastAPI: typed, documented REST with Pydantic
• Enterprise logging: 3 rotating log files with structured records
• Everything configurable via .env: zero hardcoded credentials

### Slide 11 — Future Enhancements
Kafka + Spark Streaming | Delta Lake | dbt | Great Expectations | Kubernetes | ML forecasting

### Slide 12 — Demo
[Live demo or screenshots]
