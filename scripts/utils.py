"""
scripts/utils.py
----------------
Shared utility functions used across all pipeline scripts.

Covers:
  • Directory management
  • Structured logging setup (writes to logs/ and stdout)
  • Timestamp helpers
  • File listing helpers
  • Connection string validation
"""

import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

from config.config import LOGS_DIR


# ── Logging ───────────────────────────────────────────────────────────────────

def get_logger(name: str, log_file: Optional[str] = None) -> logging.Logger:
    """
    Create and return a logger that writes to stdout AND an optional log file.

    Parameters
    ----------
    name : str
        Logger name — typically __name__ of the calling module.
    log_file : str, optional
        Filename (not path) for the log file inside the logs/ directory.
        If None, file logging is skipped.

    Returns
    -------
    logging.Logger
        Configured logger instance.

    Example
    -------
    >>> logger = get_logger(__name__, "extract_weather.log")
    >>> logger.info("Starting extraction for London")
    """
    logger = logging.getLogger(name)

    # Avoid adding duplicate handlers if the logger already exists
    if logger.handlers:
        return logger

    logger.setLevel(logging.DEBUG)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )

    # Console handler — INFO and above
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    # File handler — DEBUG and above (full trace)
    if log_file:
        log_path = LOGS_DIR / log_file
        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


# ── Directory helpers ─────────────────────────────────────────────────────────

def ensure_directory(path) -> Path:
    """
    Create a directory (and all parents) if it does not exist.

    Parameters
    ----------
    path : str | Path
        Directory path to create.

    Returns
    -------
    Path
        Resolved Path object for the directory.
    """
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


# ── Timestamp helpers ─────────────────────────────────────────────────────────

def utc_now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def utc_now_compact() -> str:
    """Return the current UTC timestamp in compact format: 20240701T153000Z."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def today_date_str() -> str:
    """Return today's UTC date as YYYY-MM-DD."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# ── File helpers ──────────────────────────────────────────────────────────────

def list_json_files(directory) -> List[Path]:
    """
    Return a sorted list of all .json files in *directory*.

    Parameters
    ----------
    directory : str | Path
        Directory to scan.

    Returns
    -------
    List[Path]
        Sorted list of .json Path objects (empty list if directory missing).
    """
    dir_path = Path(directory)
    if not dir_path.exists():
        return []
    return sorted(dir_path.glob("*.json"))


def list_files_by_extension(directory, extension: str) -> List[Path]:
    """
    Return a sorted list of all files with a given extension in *directory*.

    Parameters
    ----------
    directory : str | Path
        Directory to scan.
    extension : str
        File extension to filter by, e.g. ".parquet" or ".json".

    Returns
    -------
    List[Path]
        Sorted list of matching Path objects.
    """
    dir_path = Path(directory)
    if not dir_path.exists():
        return []
    ext = extension if extension.startswith(".") else f".{extension}"
    return sorted(dir_path.glob(f"*{ext}"))


# ── Validation helpers ────────────────────────────────────────────────────────

def validate_azure_connection_string(connection_string: str) -> bool:
    """
    Return True if *connection_string* looks like a valid Azure Blob Storage
    connection string. Does NOT make a network call.

    A valid connection string contains at minimum:
      DefaultEndpointsProtocol, AccountName, AccountKey, EndpointSuffix
    """
    required_parts = [
        "DefaultEndpointsProtocol=",
        "AccountName=",
        "AccountKey=",
        "EndpointSuffix=",
    ]
    return all(part in connection_string for part in required_parts)


def safe_city_name(city: str) -> str:
    """
    Convert a city name to a safe filename component.

    Example: "New York" → "new_york"
    """
    return city.strip().lower().replace(" ", "_").replace(",", "")
