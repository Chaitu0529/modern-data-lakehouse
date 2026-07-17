"""
api/schemas/weather.py
-----------------------
Pydantic response schema for the /weather/summary endpoint.

Mirrors the gold-layer DataFrame produced by spark/clean_data.py
→ build_gold_dataframe() and written to data/processed/gold/data.json
by spark/transform_weather.py → _write_gold_json_for_api().

Alias fields (temperature, humidity) exist for backward compatibility
with Power BI and older API consumers.
"""

from typing import Optional

from pydantic import BaseModel, Field


class WeatherSummary(BaseModel):
    # Identity
    city: str
    city_normalized: str
    record_date: str

    # Core aggregations (gold layer)
    avg_temperature_celsius: float
    avg_humidity_pct: float = Field(
        default=0.0,
        description="Average relative humidity (%). Alias for avg_relative_humidity_pct.",
    )
    avg_relative_humidity_pct: float = 0.0
    avg_wind_speed_kmh: Optional[float] = None
    max_wind_speed_kmh: Optional[float] = None
    max_temperature_celsius: Optional[float] = None
    min_temperature_celsius: Optional[float] = None
    stddev_temperature: Optional[float] = None
    avg_apparent_temp_celsius: Optional[float] = None
    total_precipitation_mm: Optional[float] = None
    avg_cloud_cover_pct: Optional[float] = None
    avg_pressure_msl_hpa: Optional[float] = None
    observation_count: Optional[int] = None
    dominant_weather_code: Optional[int] = None
    dominant_wind_category: Optional[str] = None
    country: Optional[str] = None
    country_code: Optional[str] = None

    # Backward-compat aliases (Power BI and older consumers use these)
    temperature: Optional[float] = None
    humidity: Optional[float] = None

    def model_post_init(self, __context) -> None:
        """Populate alias fields and cross-fill avg_humidity_pct."""
        if self.temperature is None:
            object.__setattr__(self, "temperature", self.avg_temperature_celsius)
        if self.humidity is None:
            # Prefer avg_relative_humidity_pct if it has a real value
            if self.avg_relative_humidity_pct and self.avg_relative_humidity_pct != 0.0:
                object.__setattr__(self, "humidity", self.avg_relative_humidity_pct)
            else:
                object.__setattr__(self, "humidity", self.avg_humidity_pct)
        # Cross-fill avg_humidity_pct from avg_relative_humidity_pct
        if self.avg_humidity_pct == 0.0 and self.avg_relative_humidity_pct != 0.0:
            object.__setattr__(self, "avg_humidity_pct", self.avg_relative_humidity_pct)
        if self.avg_relative_humidity_pct == 0.0 and self.avg_humidity_pct != 0.0:
            object.__setattr__(self, "avg_relative_humidity_pct", self.avg_humidity_pct)

    model_config = {"populate_by_name": True}
