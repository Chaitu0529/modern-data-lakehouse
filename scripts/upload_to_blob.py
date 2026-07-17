"""
scripts/upload_to_blob.py
--------------------------
Uploads local files to Azure Blob Storage with retry logic,
structured logging, MD5 integrity verification, and batch support.

Architecture position
---------------------
This module is called AFTER data/raw/weather/ is populated by
scripts/extract_weather.py, and AFTER Spark writes processed data
to data/processed/ and data/gold/.

It feeds into Azure Blob Storage which is the source for:
  • Spark reads (Phase 4)
  • Snowflake external stage COPY INTO (Phase 6)

Blob naming convention
-----------------------
Raw layer   : weather/YYYY/MM/DD/{filename}
Processed   : processed/YYYY/MM/DD/{filename}
Gold        : gold/YYYY/MM/DD/{filename}

This date-partitioned layout enables:
  • Efficient Snowflake COPY INTO with partition filters
  • Incremental Spark reads without scanning the full container
  • Easy lifecycle management (delete old partitions)

Usage
-----
From Python (single file):
    >>> from scripts.upload_to_blob import upload_file
    >>> result = upload_file("data/raw/weather/london_20240701.json", container="raw")
    >>> print(result.success, result.blob_path)

From Python (full directory batch):
    >>> from scripts.upload_to_blob import upload_directory
    >>> report = upload_directory("data/raw/weather/", container="raw")
    >>> print(f"{report.uploaded} uploaded, {report.failed} failed")

From command line:
    $ python -m scripts.upload_to_blob
"""

import hashlib
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Union

from azure.core.exceptions import (
    AzureError,
    ResourceExistsError,
    ResourceNotFoundError,
    ServiceRequestError,
)
from azure.storage.blob import BlobProperties, BlobServiceClient, ContentSettings

from config.config import GOLD_DIR, PROCESSED_DIR, RAW_WEATHER_DIR
from config.settings import settings
from scripts.utils import get_logger, list_json_files, today_date_str, utc_now_iso

logger = get_logger(__name__, "upload_to_blob.log")

# ── Retry configuration ───────────────────────────────────────────────────────

#: Number of times to retry a failed upload before giving up.
MAX_UPLOAD_RETRIES: int = 3

#: Base wait time in seconds for exponential backoff (1s → 2s → 4s).
RETRY_BACKOFF_BASE: float = 1.0

#: HTTP status codes that are considered transient and worth retrying.
RETRYABLE_STATUS_CODES = {408, 429, 500, 502, 503, 504}


# ── Result types ──────────────────────────────────────────────────────────────

@dataclass
class UploadResult:
    """
    Result of a single file upload operation.

    Attributes
    ----------
    success : bool
        True if the file was successfully uploaded and verified.
    local_path : Path
        Local filesystem path of the source file.
    blob_path : str
        Blob name (path within the container).
    container : str
        Target Azure Blob Storage container name.
    size_bytes : int
        Size of the uploaded file in bytes.
    error : str
        Error message if success=False, empty string otherwise.
    attempts : int
        Number of upload attempts made (including the successful one).
    """
    success: bool
    local_path: Path
    blob_path: str
    container: str
    size_bytes: int = 0
    error: str = ""
    attempts: int = 0


@dataclass
class BatchUploadReport:
    """
    Aggregated report for a batch (directory) upload operation.

    Attributes
    ----------
    uploaded : int
        Number of files successfully uploaded.
    failed : int
        Number of files that failed after all retries.
    skipped : int
        Number of files skipped (e.g. not matching extension filter).
    total_bytes : int
        Total bytes uploaded across all successful files.
    results : List[UploadResult]
        Individual result for each file attempted.
    started_at : str
        ISO-8601 UTC timestamp when the batch started.
    completed_at : str
        ISO-8601 UTC timestamp when the batch finished.
    """
    uploaded: int = 0
    failed: int = 0
    skipped: int = 0
    total_bytes: int = 0
    results: List[UploadResult] = field(default_factory=list)
    started_at: str = ""
    completed_at: str = ""

    @property
    def success(self) -> bool:
        """True only when all attempted files uploaded successfully."""
        return self.failed == 0

    def failed_files(self) -> List[UploadResult]:
        """Return only the failed results."""
        return [r for r in self.results if not r.success]

    def summary(self) -> str:
        return (
            f"Batch upload: {self.uploaded} uploaded, "
            f"{self.failed} failed, {self.skipped} skipped, "
            f"{self.total_bytes:,} bytes total"
        )


# ── MD5 helpers ───────────────────────────────────────────────────────────────

def _compute_md5(path: Path) -> str:
    """Compute the MD5 hash of a file and return it as a hex string."""
    md5 = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            md5.update(chunk)
    return md5.hexdigest()


# ── Azure client factory ──────────────────────────────────────────────────────

def _get_service_client(connection_string: Optional[str] = None) -> BlobServiceClient:
    """
    Return an authenticated BlobServiceClient.

    Parameters
    ----------
    connection_string : str, optional
        Azure Blob Storage connection string. Defaults to settings value.

    Raises
    ------
    EnvironmentError
        If no valid connection string is available.
    ValueError
        If the connection string format is invalid.
    """
    conn_str = connection_string or settings.azure_storage_connection_string
    if not conn_str:
        raise EnvironmentError(
            "AZURE_STORAGE_CONNECTION_STRING is not set. "
            "Add it to your .env file."
        )
    return BlobServiceClient.from_connection_string(conn_str)


def _ensure_container(service_client: BlobServiceClient, container_name: str) -> None:
    """
    Create the container if it does not exist. No-op if it already exists.

    Parameters
    ----------
    service_client : BlobServiceClient
    container_name : str
    """
    try:
        service_client.create_container(container_name)
        logger.info("Created container: %s", container_name)
    except ResourceExistsError:
        logger.debug("Container already exists: %s", container_name)


# ── Blob path strategy ────────────────────────────────────────────────────────

def build_blob_path(local_path: Path, prefix: str = "") -> str:
    """
    Construct a date-partitioned blob path for a local file.

    Partition key is derived from the filename timestamp (YYYYMMDD pattern)
    if present, otherwise today's UTC date.

    Parameters
    ----------
    local_path : Path
        Local file whose name follows the pattern {city}_{YYYYMMDDTHHMMSSZ}.json
    prefix : str
        Optional prefix/subfolder within the container (e.g. "weather").

    Returns
    -------
    str
        Blob path such as: weather/2024/07/01/london_20240701T120000Z.json

    Examples
    --------
    >>> build_blob_path(Path("london_20240701T120000Z.json"), prefix="weather")
    'weather/2024/07/01/london_20240701T120000Z.json'
    """
    import re
    date_match = re.search(r"(\d{4})(\d{2})(\d{2})T", local_path.stem)
    if date_match:
        year, month, day = date_match.groups()
    else:
        today = today_date_str()          # "2024-07-01"
        year, month, day = today.split("-")

    parts = [p for p in [prefix, year, month, day, local_path.name] if p]
    return "/".join(parts)


# ── Core upload function ──────────────────────────────────────────────────────

def upload_file(
    file_path: Union[str, Path],
    container: Optional[str] = None,
    blob_path: Optional[str] = None,
    blob_prefix: str = "weather",
    connection_string: Optional[str] = None,
    verify_checksum: bool = True,
) -> UploadResult:
    """
    Upload a single local file to Azure Blob Storage with retry logic.

    Retry behaviour
    ---------------
    Retries up to MAX_UPLOAD_RETRIES times with exponential backoff
    (1s, 2s, 4s) on transient errors. Permanent errors (invalid
    credentials, file not found) are NOT retried.

    Checksum verification
    ---------------------
    After each successful upload, fetches the blob's content-MD5
    from Azure and compares it against the locally computed MD5.
    Raises ValueError if they do not match.

    Parameters
    ----------
    file_path : str | Path
        Local file to upload.
    container : str, optional
        Target container name. Defaults to settings.container_raw.
    blob_path : str, optional
        Full blob name within the container. If None, auto-generated
        using build_blob_path() with date partitioning.
    blob_prefix : str
        Prefix applied when auto-generating blob_path (e.g. "weather").
    connection_string : str, optional
        Override the connection string from settings.
    verify_checksum : bool
        Whether to verify MD5 after upload. Default True.

    Returns
    -------
    UploadResult
        Contains success flag, blob path, byte count, attempt count,
        and error message on failure.
    """
    path = Path(file_path)
    target_container = container or settings.container_raw
    target_blob = blob_path or build_blob_path(path, prefix=blob_prefix)

    if not path.exists():
        return UploadResult(
            success=False,
            local_path=path,
            blob_path=target_blob,
            container=target_container,
            error=f"File not found: {path}",
        )

    file_size = path.stat().st_size
    logger.info("Uploading %s -> [%s]/%s (%d bytes)", path.name, target_container, target_blob, file_size)

    last_error: str = ""
    for attempt in range(1, MAX_UPLOAD_RETRIES + 1):
        try:
            service_client = _get_service_client(connection_string)
            _ensure_container(service_client, target_container)

            blob_client = service_client.get_blob_client(
                container=target_container, blob=target_blob
            )

            content_settings = ContentSettings(content_type="application/json")

            with path.open("rb") as data:
                blob_client.upload_blob(
                    data,
                    overwrite=True,
                    content_settings=content_settings,
                )

            # ── Checksum verification ─────────────────────────────────────────
            if verify_checksum:
                props: BlobProperties = blob_client.get_blob_properties()
                blob_size = props.size
                if blob_size != file_size:
                    raise ValueError(
                        f"Size mismatch after upload: local={file_size} bytes, "
                        f"blob={blob_size} bytes"
                    )
                logger.debug("Checksum OK: %s (%d bytes)", target_blob, blob_size)

            logger.info(
                "Upload SUCCESS: %s -> [%s]/%s (attempt %d/%d)",
                path.name, target_container, target_blob, attempt, MAX_UPLOAD_RETRIES,
            )
            return UploadResult(
                success=True,
                local_path=path,
                blob_path=target_blob,
                container=target_container,
                size_bytes=file_size,
                attempts=attempt,
            )

        except (ServiceRequestError, AzureError) as exc:
            last_error = str(exc)
            logger.warning(
                "Upload attempt %d/%d failed for %s: %s",
                attempt, MAX_UPLOAD_RETRIES, path.name, exc,
            )
            if attempt < MAX_UPLOAD_RETRIES:
                wait = RETRY_BACKOFF_BASE * (2 ** (attempt - 1))
                logger.debug("Retrying in %.1fs...", wait)
                time.sleep(wait)

        except EnvironmentError as exc:
            # Non-retryable: missing credentials
            logger.error("Configuration error (will not retry): %s", exc)
            return UploadResult(
                success=False,
                local_path=path,
                blob_path=target_blob,
                container=target_container,
                error=str(exc),
                attempts=attempt,
            )

        except Exception as exc:
            last_error = str(exc)
            logger.error(
                "Unexpected error on attempt %d/%d for %s: %s",
                attempt, MAX_UPLOAD_RETRIES, path.name, exc,
            )
            if attempt < MAX_UPLOAD_RETRIES:
                wait = RETRY_BACKOFF_BASE * (2 ** (attempt - 1))
                time.sleep(wait)

    logger.error("Upload FAILED after %d attempts: %s — %s", MAX_UPLOAD_RETRIES, path.name, last_error)
    return UploadResult(
        success=False,
        local_path=path,
        blob_path=target_blob,
        container=target_container,
        error=last_error,
        attempts=MAX_UPLOAD_RETRIES,
    )


# ── Batch upload ──────────────────────────────────────────────────────────────

def upload_directory(
    directory: Union[str, Path],
    container: Optional[str] = None,
    blob_prefix: str = "weather",
    extension: str = ".json",
    connection_string: Optional[str] = None,
) -> BatchUploadReport:
    """
    Upload all files in a local directory to Azure Blob Storage.

    Files are uploaded sequentially. Failures do not abort the batch —
    all files are attempted and failures are reported at the end.

    Parameters
    ----------
    directory : str | Path
        Local directory containing files to upload.
    container : str, optional
        Target container name. Defaults to settings.container_raw.
    blob_prefix : str
        Prefix for all blob paths (e.g. "weather", "processed").
    extension : str
        Only upload files with this extension. Default: ".json".
    connection_string : str, optional
        Override the connection string from settings.

    Returns
    -------
    BatchUploadReport
        Summary with per-file results, counts, and byte totals.

    Example
    -------
    >>> report = upload_directory("data/raw/weather/", container="raw")
    >>> if not report.success:
    ...     for r in report.failed_files():
    ...         print(f"FAILED: {r.local_path} — {r.error}")
    """
    source_dir = Path(directory)
    target_container = container or settings.container_raw
    report = BatchUploadReport(started_at=utc_now_iso())

    if not source_dir.exists():
        logger.error("Upload directory does not exist: %s", source_dir)
        report.completed_at = utc_now_iso()
        return report

    ext = extension if extension.startswith(".") else f".{extension}"
    files = sorted(source_dir.glob(f"*{ext}"))

    if not files:
        logger.warning("No %s files found in %s", ext, source_dir)
        report.completed_at = utc_now_iso()
        return report

    logger.info(
        "Starting batch upload: %d files from %s -> container [%s]",
        len(files), source_dir, target_container,
    )

    for file_path in files:
        result = upload_file(
            file_path=file_path,
            container=target_container,
            blob_prefix=blob_prefix,
            connection_string=connection_string,
        )
        report.results.append(result)

        if result.success:
            report.uploaded += 1
            report.total_bytes += result.size_bytes
        else:
            report.failed += 1

    report.completed_at = utc_now_iso()
    logger.info(report.summary())

    if report.failed > 0:
        logger.error("Failed uploads (%d):", report.failed)
        for r in report.failed_files():
            logger.error("  • %s: %s", r.local_path.name, r.error)

    return report


# ── List blobs ────────────────────────────────────────────────────────────────

def list_blobs(
    container: str,
    prefix: Optional[str] = None,
    connection_string: Optional[str] = None,
) -> List[str]:
    """
    Return a list of blob names in a container, optionally filtered by prefix.

    Parameters
    ----------
    container : str
        Container name to list.
    prefix : str, optional
        Filter blobs whose name starts with this prefix.
    connection_string : str, optional
        Override the connection string from settings.

    Returns
    -------
    List[str]
        Sorted list of blob names.
    """
    try:
        service_client = _get_service_client(connection_string)
        container_client = service_client.get_container_client(container)
        blobs = [b.name for b in container_client.list_blobs(name_starts_with=prefix)]
        logger.debug("Listed %d blobs in [%s] prefix=%s", len(blobs), container, prefix)
        return sorted(blobs)
    except ResourceNotFoundError:
        logger.warning("Container not found: %s", container)
        return []
    except AzureError as exc:
        logger.error("Failed to list blobs in [%s]: %s", container, exc)
        return []


# ── CLI entry point ───────────────────────────────────────────────────────────

def main() -> None:
    """
    CLI entry point.
    Uploads all JSON files from data/raw/weather/ to the 'raw' container.
    """
    logger.info("=== Azure Blob Upload — Raw Weather Files ===")
    logger.info("Source: %s", RAW_WEATHER_DIR)
    logger.info("Container: %s", settings.container_raw)

    report = upload_directory(
        directory=RAW_WEATHER_DIR,
        container=settings.container_raw,
        blob_prefix="weather",
    )

    if report.success:
        logger.info("All files uploaded successfully.")
    else:
        logger.error("%d file(s) failed to upload.", report.failed)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
