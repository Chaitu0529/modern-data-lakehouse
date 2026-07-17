"""
api/main.py
-----------
FastAPI application entry point for the Modern Data Lakehouse.

Endpoints:
  GET /health           — API liveness check
  GET /weather/health   — Weather router liveness + data availability
  GET /weather/summary  — Gold-layer summary for all cities
  GET /weather/cities   — List available cities
  GET /weather/summary/{city} — Summary for a specific city
  GET /docs             — Swagger UI (auto-generated)
  GET /redoc            — ReDoc UI (auto-generated)
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.routers.weather import router as weather_router

app = FastAPI(
    title="Modern Data Lakehouse API",
    description=(
        "REST API serving gold-layer weather analytics from the Modern Data Lakehouse. "
        "Data flows: Open-Meteo → Azure Blob → PySpark → Snowflake → FastAPI → Power BI."
    ),
    version="1.0.0",
    contact={
        "name": "Data Engineering",
        "url": "https://github.com/your-org/modern-data-lakehouse",
    },
    license_info={"name": "MIT"},
)

# Allow Power BI and local dashboard to call the API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

app.include_router(weather_router)


@app.get("/health", summary="API liveness")
def health_check():
    """Returns 200 OK when the API is running."""
    return {"status": "ok", "service": "modern-data-lakehouse-api"}
