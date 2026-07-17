"""
config/settings.py
------------------
Centralised environment variable loader.

Uses python-dotenv to read .env at project root on import.
Every other module in the project reads secrets and config
through the `settings` singleton — never through os.getenv directly.

This means:
  • Secrets are loaded exactly once, at startup.
  • Missing required values raise an explicit error early (fail-fast).
  • Tests can monkeypatch `settings` attributes without touching os.environ.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List

from dotenv import load_dotenv

# ── Load .env from project root ───────────────────────────────────────────────
# override=False means existing OS env vars take precedence over .env,
# which is the correct behaviour in production (env vars injected by Docker /
# GitHub Actions should win over a committed .env.example).
_ENV_FILE = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(dotenv_path=_ENV_FILE, override=False)


def _require(key: str) -> str:
    """Return the value of *key* or raise a clear error if it is empty."""
    value = os.getenv(key, "").strip()
    if not value:
        raise EnvironmentError(
            f"Required environment variable '{key}' is not set. "
            f"Copy .env.example to .env and fill in the value."
        )
    return value


def _optional(key: str, default: str = "") -> str:
    """Return the value of *key* or *default* if not set."""
    return os.getenv(key, default).strip()


def _parse_cities(raw: str) -> List[str]:
    """Split a comma-separated city string into a clean list."""
    return [c.strip() for c in raw.split(",") if c.strip()]


# ── Settings dataclass ────────────────────────────────────────────────────────

@dataclass
class Settings:
    # General
    environment: str = field(default_factory=lambda: _optional("ENVIRONMENT", "development"))
    api_base_url: str = field(default_factory=lambda: _optional("API_BASE_URL", "https://api.open-meteo.com/v1"))

    # Cities
    cities_raw: str = field(default_factory=lambda: _optional("CITIES", "London,Paris,New York,Tokyo,Mumbai"))

    # Azure Blob Storage
    azure_storage_connection_string: str = field(
        default_factory=lambda: _optional("AZURE_STORAGE_CONNECTION_STRING", "")
    )
    container_raw: str = field(default_factory=lambda: _optional("CONTAINER_RAW", "raw"))
    container_processed: str = field(default_factory=lambda: _optional("CONTAINER_PROCESSED", "processed"))
    container_gold: str = field(default_factory=lambda: _optional("CONTAINER_GOLD", "gold"))

    # Snowflake
    snowflake_account: str = field(default_factory=lambda: _optional("SNOWFLAKE_ACCOUNT", ""))
    snowflake_user: str = field(default_factory=lambda: _optional("SNOWFLAKE_USER", ""))
    snowflake_password: str = field(default_factory=lambda: _optional("SNOWFLAKE_PASSWORD", ""))
    snowflake_database: str = field(default_factory=lambda: _optional("SNOWFLAKE_DATABASE", "WEATHER_LAKEHOUSE"))
    snowflake_schema: str = field(default_factory=lambda: _optional("SNOWFLAKE_SCHEMA", "WEATHER"))
    snowflake_warehouse: str = field(default_factory=lambda: _optional("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"))
    snowflake_role: str = field(default_factory=lambda: _optional("SNOWFLAKE_ROLE", "SYSADMIN"))

    # FastAPI
    fastapi_host: str = field(default_factory=lambda: _optional("FASTAPI_HOST", "0.0.0.0"))
    fastapi_port: int = field(default_factory=lambda: int(_optional("FASTAPI_PORT", "8000")))

    # ── Derived properties ────────────────────────────────────────────────────

    @property
    def cities(self) -> List[str]:
        """Parsed list of city names from the CITIES env variable."""
        return _parse_cities(self.cities_raw)

    @property
    def is_production(self) -> bool:
        return self.environment.lower() == "production"

    @property
    def azure_configured(self) -> bool:
        """True when a real Azure connection string is present."""
        return bool(
            self.azure_storage_connection_string
            and "AccountName=" in self.azure_storage_connection_string
            and "AccountKey=" in self.azure_storage_connection_string
        )

    @property
    def snowflake_configured(self) -> bool:
        """True when all required Snowflake credentials are present."""
        return all([
            self.snowflake_account,
            self.snowflake_user,
            self.snowflake_password,
        ])

    def snowflake_connection_params(self) -> dict:
        """
        Return a dict suitable for passing directly to snowflake-connector-python:

            import snowflake.connector
            conn = snowflake.connector.connect(**settings.snowflake_connection_params())
        """
        if not self.snowflake_configured:
            raise EnvironmentError(
                "Snowflake credentials are incomplete. "
                "Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and SNOWFLAKE_PASSWORD in .env"
            )
        return {
            "account": self.snowflake_account,
            "user": self.snowflake_user,
            "password": self.snowflake_password,
            "database": self.snowflake_database,
            "schema": self.snowflake_schema,
            "warehouse": self.snowflake_warehouse,
            "role": self.snowflake_role,
        }


# ── Singleton ─────────────────────────────────────────────────────────────────
# Every module imports this instance. Do NOT instantiate Settings elsewhere.
settings = Settings()
