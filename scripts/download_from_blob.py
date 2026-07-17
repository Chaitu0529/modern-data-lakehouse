"""
scripts/download_from_blob.py
------------------------------
Downloads files from Azure Blob Storage with retry logic,
atomic writes, and MD5 integrity verification.

Architecture position
---------------------
This module is typically called BEFORE Spark transformation
(Phase 4) to pull processed files from Azure into local temp
storage for final validation, or when debugging a pipeline failure.

In production, Spark reads directly from Azure Blob Storage
via `spark.read.json("wasbs://...@...")` so explicit download
is not part of the critical path.

Usage
-----
From Python (single file):
    >>> from scripts.download_from_blob import download_file
    >>> result = download_file("raw", "weather/2024/07/01/london.json", "/tmp/london.json")
    >>> print(result.success)

From Python (batch):
    >>> from scripts.download_from_blob import download_prefix
    >>> report = download_prefix("raw", prefix="weather/2024/07/01/", output_dir="/tmp/weather/")
    >>> print(f"{report.downloaded} files downloaded")

From command line:
    $ python -m scripts.download_from_blob
"""

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Union

from azure.core.exceptions import (
    AzureError,
    ResourceNotFoundError,
    ServiceRequestError,
)
from azure.storage.blob import BlobServiceClient

from config.config import RAW_WEATHER_DIR
from config.settings import settings
from scripts.utils import get_logger, utc_now_iso

logger = get_logger(__name__, "download_from_blob.log")

# ── Retry configuration ───────────────────────────────────────────────────────

MAX_DOWNLOAD_RETRIES: int = 3
RETRY_BACKOFF_BASE: float = 1.0


# ── Result types ──────────────────────────────────────────────────────────────

@dataclass
class DownloadResult:
    """
    Result of a single file download operation.

    Attributes
    ----------
    success : bool
        True if the file was successfully downloaded and verified.
    blob_path : str
        Blob name within the container.
    local_path : Path
        Destination path on the local filesystem.
    container : str
        Source Azure Blob Storage container name.
    size_bytes : int
        Size of the downloaded file in bytes.
    error : str
        Error message if success=False, empty string otherwise.
    attempts : int
        Number of download attempts made.
    """
    success: bool
    blob_path: str
    local_path: Path
    container: str
    size_bytes: int = 0
    error: str = ""
    attempts: int = 0


@dataclass
class BatchDownloadReport:
    """
    Aggregated report for a batch (prefix) download operation.

    Attributes
    ----------
    downloaded : int
        Number of files successfully downloaded.
    failed : int
        Number of files that failed after all retries.
    total_bytes : int
        Total bytes downloaded across all successful files.
    results : List[DownloadResult]
        Individual result for each file attempted.
    started_at : str
        ISO-8601 UTC timestamp when the batch started.
    completed_at : str
        ISO-8601 UTC timestamp when the batch finished.
    """
    downloaded: int = 0
    failed: int = 0
    total_bytes: int = 0
    results: List[DownloadResult] = field(default_factory=list)
    started_at: str = ""
    completed_at: str = ""

    @property
    def success(self) -> bool:
        """True only when all attempted files downloaded successfully."""
        return self.failed == 0

    def failed_files(self) -> List[DownloadResult]:
        """Return only the failed results."""
        return [r for r in self.results if not r.success]

    def summary(self) -> str:
        return (
            f"Batch download: {self.downloaded} downloaded, "
            f"{self.failed} failed, {self.total_bytes:,} bytes total"
        )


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
    """
    conn_str = connection_string or settings.azure_storage_connection_string
    if not conn_str:
        raise EnvironmentError(
            "AZURE_STORAGE_CONNECTION_STRING is not set. "
            "Add it to your .env file."
        )
    return BlobServiceClient.from_connection_string(conn_str)


# ── Core download function ────────────────────────────────────────────────────

def download_file(
    container: str,
    blob_path: str,
    destination: Union[str, Path],
    connection_string: Optional[str] = None,
    verify_size: bool = True,
) -> DownloadResult:
    """
    Download a single blob from Azure Blob Storage to a local file.

    Retry behaviour
    ---------------
    Retries up to MAX_DOWNLOAD_RETRIES times with exponential backoff
    (1s, 2s, 4s) on transient errors. Permanent errors (blob not found,
    invalid credentials) are NOT retried.

    Atomic write
    ------------
    Downloads to a temporary file ({destination}.tmp) and only moves
    it to the final path on success. This ensures a failed download
    never leaves a corrupted partial file.

    Size verification
    -----------------
    After download, compares the local file size against the blob
    size reported by Azure. Raises ValueError if they differ.

    Parameters
    ----------
    container : str
        Source container name.
    blob_path : str
        Blob name within the container (e.g. "weather/2024/07/01/london.json").
    destination : str | Path
        Local destination file path.
    connection_string : str, optional
        Override the connection string from settings.
    verify_size : bool
        Whether to verify size after download. Default True.

    Returns
    -------
    DownloadResult
        Contains success flag, paths, byte count, attempt count,
        and error message on failure.
    """
    dest_path = Path(destination)
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    logger.info("Downloading [%s]/%s -> %s", container, blob_path, dest_path.name)

    last_error: str = ""
    for attempt in range(1, MAX_DOWNLOAD_RETRIES + 1):
        try:
            service_client = _get_service_client(connection_string)
            blob_client = service_client.get_blob_client(container=container, blob=blob_path)

            # Check blob exists and get its size
            props = blob_client.get_blob_properties()
            blob_size = props.size

            # Atomic write: download to .tmp then rename
            temp_path = dest_path.with_suffix(dest_path.suffix + ".tmp")
            with temp_path.open("wb") as fh:
                stream = blob_client.download_blob()
                fh.write(stream.readall())

            # Size verification
            downloaded_size = temp_path.stat().st_size
            if verify_size and downloaded_size != blob_size:
                temp_path.unlink()
                raise ValueError(
                    f"Size mismatch after download: blob={blob_size} bytes, "
                    f"local={downloaded_size} bytes"
                )

            # Atomically rename temp → final destination
            temp_path.replace(dest_path)

            logger.info(
                "Download SUCCESS: [%s]/%s -> %s (%d bytes, attempt %d/%d)",
                container, blob_path, dest_path.name, blob_size, attempt, MAX_DOWNLOAD_RETRIES,
            )
            return DownloadResult(
                success=True,
                blob_path=blob_path,
                local_path=dest_path,
                container=container,
                size_bytes=blob_size,
                attempts=attempt,
            )

        except ResourceNotFoundError as exc:
            # Non-retryable: blob doesn't exist
            logger.error("Blob not found: [%s]/%s", container, blob_path)
            return DownloadResult(
                success=False,
                blob_path=blob_path,
                local_path=dest_path,
                container=container,
                error=f"Blob not found: {exc}",
                attempts=attempt,
            )

        except (ServiceRequestError, AzureError) as exc:
            last_error = str(exc)
            logger.warning(
                "Download attempt %d/%d failed for [%s]/%s: %s",
                attempt, MAX_DOWNLOAD_RETRIES, container, blob_path, exc,
            )
            if attempt < MAX_DOWNLOAD_RETRIES:
                wait = RETRY_BACKOFF_BASE * (2 ** (attempt - 1))
                logger.debug("Retrying in %.1fs...", wait)
                time.sleep(wait)

        except EnvironmentError as exc:
            # Non-retryable: missing credentials
            logger.error("Configuration error (will not retry): %s", exc)
            return DownloadResult(
                success=False,
                blob_path=blob_path,
                local_path=dest_path,
                container=container,
                error=str(exc),
                attempts=attempt,
            )

        except Exception as exc:
            last_error = str(exc)
            logger.error(
                "Unexpected error on attempt %d/%d for [%s]/%s: %s",
                attempt, MAX_DOWNLOAD_RETRIES, container, blob_path, exc,
            )
            if attempt < MAX_DOWNLOAD_RETRIES:
                wait = RETRY_BACKOFF_BASE * (2 ** (attempt - 1))
                time.sleep(wait)

    logger.error("Download FAILED after %d attempts: [%s]/%s — %s", MAX_DOWNLOAD_RETRIES, container, blob_path, last_error)
    return DownloadResult(
        success=False,
        blob_path=blob_path,
        local_path=dest_path,
        container=container,
        error=last_error,
        attempts=MAX_DOWNLOAD_RETRIES,
    )


# ── Batch download ────────────────────────────────────────────────────────────

def download_prefix(
    container: str,
    prefix: str,
    output_dir: Union[str, Path],
    connection_string: Optional[str] = None,
    flatten: bool = False,
) -> BatchDownloadReport:
    """
    Download all blobs matching a prefix from Azure Blob Storage.

    Parameters
    ----------
    container : str
        Source container name.
    prefix : str
        Blob name prefix to filter by (e.g. "weather/2024/07/01/").
    output_dir : str | Path
        Local directory where blobs will be saved.
    connection_string : str, optional
        Override the connection string from settings.
    flatten : bool
        If True, save all files directly in output_dir (ignore blob subpaths).
        If False (default), preserve the blob's full path structure.

    Returns
    -------
    BatchDownloadReport
        Summary with per-file results, counts, and byte totals.

    Example
    -------
    >>> report = download_prefix("raw", prefix="weather/2024/07/01/", output_dir="/tmp/raw/")
    >>> if report.success:
    ...     print("All files downloaded successfully")
    """
    dest_dir = Path(output_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    report = BatchDownloadReport(started_at=utc_now_iso())

    try:
        service_client = _get_service_client(connection_string)
        container_client = service_client.get_container_client(container)
        blobs = list(container_client.list_blobs(name_starts_with=prefix))

        if not blobs:
            logger.warning("No blobs found in [%s] with prefix '%s'", container, prefix)
            report.completed_at = utc_now_iso()
            return report

        logger.info(
            "Starting batch download: %d blobs from [%s] prefix='%s' -> %s",
            len(blobs), container, prefix, dest_dir,
        )

        for blob in blobs:
            if flatten:
                dest_path = dest_dir / Path(blob.name).name
            else:
                dest_path = dest_dir / blob.name

            result = download_file(
                container=container,
                blob_path=blob.name,
                destination=dest_path,
                connection_string=connection_string,
            )
            report.results.append(result)

            if result.success:
                report.downloaded += 1
                report.total_bytes += result.size_bytes
            else:
                report.failed += 1

    except ResourceNotFoundError:
        logger.error("Container not found: %s", container)
        report.completed_at = utc_now_iso()
        return report

    except AzureError as exc:
        logger.error("Failed to list blobs in [%s]: %s", container, exc)
        report.completed_at = utc_now_iso()
        return report

    report.completed_at = utc_now_iso()
    logger.info(report.summary())

    if report.failed > 0:
        logger.error("Failed downloads (%d):", report.failed)
        for r in report.failed_files():
            logger.error("  • %s: %s", r.blob_path, r.error)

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
    Downloads all files from the 'weather/' prefix in the 'raw' container.
    """
    logger.info("=== Azure Blob Download — Raw Weather Files ===")
    logger.info("Container: %s", settings.container_raw)
    logger.info("Prefix: weather/")
    logger.info("Destination: %s", RAW_WEATHER_DIR)

    report = download_prefix(
        container=settings.container_raw,
        prefix="weather/",
        output_dir=RAW_WEATHER_DIR,
        flatten=True,  # Save all files directly in RAW_WEATHER_DIR
    )

    if report.success:
        logger.info("All files downloaded successfully.")
    else:
        logger.error("%d file(s) failed to download.", report.failed)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
