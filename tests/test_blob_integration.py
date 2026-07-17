"""
tests/test_blob_integration.py
-------------------------------
Live integration tests against real Azure Blob Storage.

These tests are SKIPPED automatically when AZURE_STORAGE_CONNECTION_STRING
is not configured (e.g. in CI on forks that don't have secrets).
They are intended to be run manually to verify the full Azure round-trip:

    $ python -m pytest tests/test_blob_integration.py -v -s

Prerequisites:
  • .env file with a valid AZURE_STORAGE_CONNECTION_STRING
  • Azure containers 'raw', 'processed', 'gold' must be creatable
"""
import json
import uuid
from pathlib import Path

import pytest

from config.settings import settings
from scripts.download_from_blob import download_file
from scripts.upload_to_blob import list_blobs, upload_file

# Skip the entire module if Azure is not configured
pytestmark = pytest.mark.skipif(
    not settings.azure_configured,
    reason="AZURE_STORAGE_CONNECTION_STRING not configured — skipping live integration tests",
)


@pytest.fixture
def unique_blob_prefix() -> str:
    """Return a unique prefix to isolate test blobs from production data."""
    return f"integration-test/{uuid.uuid4().hex}/"


@pytest.fixture
def sample_json_file(tmp_path) -> Path:
    data = {
        "city": "IntegrationTestCity",
        "temperature_celsius": 99.9,
        "test_run": True,
    }
    p = tmp_path / "integration_20240701T120000Z.json"
    p.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return p


class TestAzureBlobRoundTrip:
    def test_upload_then_download_matches_original(self, sample_json_file, tmp_path, unique_blob_prefix):
        blob_name = unique_blob_prefix + sample_json_file.name

        # Upload
        upload_result = upload_file(
            file_path=sample_json_file,
            container=settings.container_raw,
            blob_path=blob_name,
        )
        assert upload_result.success, f"Upload failed: {upload_result.error}"
        assert upload_result.size_bytes == sample_json_file.stat().st_size

        # Verify blob is listed
        blobs = list_blobs(settings.container_raw, prefix=unique_blob_prefix)
        assert blob_name in blobs, f"Uploaded blob not found in listing: {blob_name}"

        # Download
        dest = tmp_path / "downloaded.json"
        download_result = download_file(
            container=settings.container_raw,
            blob_path=blob_name,
            destination=dest,
        )
        assert download_result.success, f"Download failed: {download_result.error}"
        assert dest.exists()

        # Integrity check
        original = json.loads(sample_json_file.read_text(encoding="utf-8"))
        downloaded = json.loads(dest.read_text(encoding="utf-8"))
        assert original == downloaded, "Downloaded content does not match original"

    def test_download_nonexistent_blob_returns_failure(self, tmp_path):
        result = download_file(
            container=settings.container_raw,
            blob_path="does/not/exist/file_xyz_999.json",
            destination=tmp_path / "out.json",
        )
        assert result.success is False
        assert not (tmp_path / "out.json").exists()
