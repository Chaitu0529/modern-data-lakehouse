"""
tests/test_blob.py
-------------------
Unit tests for upload_to_blob.py and download_from_blob.py.

All Azure SDK calls are fully mocked — no network access required.
Tests cover retry logic, error paths, atomic writes, batch operations,
blob path generation, and size verification.
"""
import json
import time
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError, ServiceRequestError

from scripts.download_from_blob import (
    BatchDownloadReport,
    DownloadResult,
    download_file,
    download_prefix,
    list_blobs as download_list_blobs,
)
from scripts.upload_to_blob import (
    BatchUploadReport,
    UploadResult,
    build_blob_path,
    list_blobs as upload_list_blobs,
    upload_directory,
    upload_file,
)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_blob_client_mock(size: int = 512) -> MagicMock:
    """Return a mock BlobClient with realistic properties."""
    mock_props = MagicMock()
    mock_props.size = size
    client = MagicMock()
    client.get_blob_properties.return_value = mock_props
    client.upload_blob.return_value = None
    stream = MagicMock()
    stream.readall.return_value = b"x" * size
    client.download_blob.return_value = stream
    return client


def _make_service_client_mock(blob_client: MagicMock = None) -> MagicMock:
    """Return a mock BlobServiceClient."""
    if blob_client is None:
        blob_client = _make_blob_client_mock()
    service = MagicMock()
    service.get_blob_client.return_value = blob_client
    container_client = MagicMock()
    container_client.list_blobs.return_value = []
    service.get_container_client.return_value = container_client
    service.create_container.return_value = None
    return service


@pytest.fixture
def sample_json_file(tmp_path) -> Path:
    p = tmp_path / "london_20240701T120000Z.json"
    p.write_text(json.dumps({"city": "London", "temperature_celsius": 22.5}), encoding="utf-8")
    return p


@pytest.fixture
def sample_directory(tmp_path) -> Path:
    """Directory with three JSON files."""
    for city in ["london", "paris", "tokyo"]:
        f = tmp_path / f"{city}_20240701T120000Z.json"
        f.write_text(json.dumps({"city": city}), encoding="utf-8")
    return tmp_path


# ── build_blob_path ───────────────────────────────────────────────────────────

class TestBuildBlobPath:
    def test_extracts_date_from_filename(self):
        p = Path("london_20240701T120000Z.json")
        result = build_blob_path(p, prefix="weather")
        assert result == "weather/2024/07/01/london_20240701T120000Z.json"

    def test_no_prefix(self):
        p = Path("london_20240701T120000Z.json")
        result = build_blob_path(p, prefix="")
        assert result == "2024/07/01/london_20240701T120000Z.json"

    def test_falls_back_to_today_when_no_date_in_name(self):
        p = Path("myfile.json")
        with patch("scripts.upload_to_blob.today_date_str", return_value="2024-07-15"):
            result = build_blob_path(p, prefix="weather")
        assert result == "weather/2024/07/15/myfile.json"

    def test_different_date_in_filename(self):
        p = Path("paris_20231225T000000Z.json")
        result = build_blob_path(p, prefix="raw")
        assert result == "raw/2023/12/25/paris_20231225T000000Z.json"

    def test_preserves_original_filename(self):
        p = Path("new_york_20240701T120000Z.json")
        result = build_blob_path(p, prefix="weather")
        assert result.endswith("new_york_20240701T120000Z.json")


# ── upload_file ───────────────────────────────────────────────────────────────

class TestUploadFile:
    def test_success_returns_upload_result(self, sample_json_file):
        file_size = sample_json_file.stat().st_size
        blob_mock = _make_blob_client_mock(size=file_size)
        svc_mock = _make_service_client_mock(blob_mock)

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            result = upload_file(sample_json_file, container="raw")

        assert isinstance(result, UploadResult)
        assert result.success is True
        assert result.container == "raw"
        assert result.size_bytes == file_size
        assert result.attempts == 1
        assert result.error == ""

    def test_blob_path_uses_date_partition(self, sample_json_file):
        file_size = sample_json_file.stat().st_size
        blob_mock = _make_blob_client_mock(size=file_size)
        svc_mock = _make_service_client_mock(blob_mock)

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            result = upload_file(sample_json_file, container="raw", blob_prefix="weather")

        assert "weather/2024/07/01/" in result.blob_path
        assert result.blob_path.endswith("london_20240701T120000Z.json")

    def test_custom_blob_path_respected(self, sample_json_file):
        file_size = sample_json_file.stat().st_size
        blob_mock = _make_blob_client_mock(size=file_size)
        svc_mock = _make_service_client_mock(blob_mock)

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            result = upload_file(sample_json_file, container="raw", blob_path="custom/path/file.json")

        assert result.blob_path == "custom/path/file.json"

    def test_file_not_found_returns_failure(self, tmp_path):
        missing = tmp_path / "missing.json"
        result = upload_file(missing, container="raw")

        assert result.success is False
        assert "not found" in result.error.lower()
        assert result.attempts == 0

    def test_size_mismatch_fails(self, sample_json_file):
        actual_size = sample_json_file.stat().st_size
        # Report different size than actual
        blob_mock = _make_blob_client_mock(size=actual_size + 100)
        svc_mock = _make_service_client_mock(blob_mock)

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.upload_to_blob.time.sleep"):
                result = upload_file(sample_json_file, container="raw", verify_checksum=True)

        assert result.success is False
        assert result.attempts == 3   # exhausted all retries

    def test_missing_connection_string_fails_immediately(self, sample_json_file):
        with patch("scripts.upload_to_blob.settings") as mock_settings:
            mock_settings.azure_storage_connection_string = ""
            mock_settings.container_raw = "raw"
            result = upload_file(sample_json_file, container="raw", connection_string=None)

        assert result.success is False
        assert result.attempts == 1   # no retry for config error

    def test_transient_error_retries_three_times(self, sample_json_file):
        file_size = sample_json_file.stat().st_size
        blob_mock = _make_blob_client_mock(size=file_size)
        svc_mock = _make_service_client_mock(blob_mock)
        # First two calls raise transient error, third succeeds
        svc_mock.get_blob_client.side_effect = [
            ServiceRequestError("Connection reset"),
            ServiceRequestError("Timeout"),
            blob_mock,
        ]

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.upload_to_blob.time.sleep"):
                result = upload_file(sample_json_file, container="raw")

        assert result.success is True
        assert result.attempts == 3

    def test_all_retries_exhausted_returns_failure(self, sample_json_file):
        svc_mock = MagicMock()
        svc_mock.get_blob_client.side_effect = ServiceRequestError("Persistent failure")

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.upload_to_blob.time.sleep"):
                result = upload_file(sample_json_file, container="raw")

        assert result.success is False
        assert result.attempts == 3
        assert "Persistent failure" in result.error


# ── upload_directory ──────────────────────────────────────────────────────────

class TestUploadDirectory:
    def test_uploads_all_json_files(self, sample_directory):
        def make_result(file_path, **kwargs):
            size = Path(file_path).stat().st_size
            return UploadResult(success=True, local_path=Path(file_path),
                                blob_path="weather/2024/07/01/" + Path(file_path).name,
                                container="raw", size_bytes=size, attempts=1)

        with patch("scripts.upload_to_blob.upload_file", side_effect=make_result):
            report = upload_directory(sample_directory, container="raw")

        assert isinstance(report, BatchUploadReport)
        assert report.uploaded == 3
        assert report.failed == 0
        assert report.success is True
        assert report.total_bytes > 0

    def test_continues_on_partial_failure(self, sample_directory):
        calls = [0]

        def make_result(file_path, **kwargs):
            calls[0] += 1
            if calls[0] == 2:   # second file fails
                return UploadResult(success=False, local_path=Path(file_path),
                                    blob_path="x", container="raw", error="timeout")
            size = Path(file_path).stat().st_size
            return UploadResult(success=True, local_path=Path(file_path),
                                blob_path="w/f", container="raw", size_bytes=size, attempts=1)

        with patch("scripts.upload_to_blob.upload_file", side_effect=make_result):
            report = upload_directory(sample_directory, container="raw")

        assert report.uploaded == 2
        assert report.failed == 1
        assert report.success is False
        assert len(report.failed_files()) == 1

    def test_empty_directory_returns_zero_counts(self, tmp_path):
        report = upload_directory(tmp_path, container="raw")
        assert report.uploaded == 0
        assert report.failed == 0

    def test_nonexistent_directory_returns_zero_counts(self, tmp_path):
        missing = tmp_path / "does_not_exist"
        report = upload_directory(missing, container="raw")
        assert report.uploaded == 0
        assert report.failed == 0

    def test_non_json_files_skipped(self, tmp_path):
        (tmp_path / "file.csv").write_text("a,b,c")
        (tmp_path / "file.txt").write_text("hello")
        report = upload_directory(tmp_path, container="raw", extension=".json")
        assert report.uploaded == 0
        assert report.skipped == 0   # skipped because glob found nothing

    def test_report_has_timestamps(self, sample_directory):
        with patch("scripts.upload_to_blob.upload_file",
                   return_value=UploadResult(success=True, local_path=Path("."),
                                             blob_path="x", container="raw", size_bytes=1, attempts=1)):
            report = upload_directory(sample_directory, container="raw")

        assert report.started_at != ""
        assert report.completed_at != ""


# ── download_file ─────────────────────────────────────────────────────────────

class TestDownloadFile:
    def test_success_returns_download_result(self, tmp_path):
        blob_mock = _make_blob_client_mock(size=128)
        svc_mock = _make_service_client_mock(blob_mock)
        dest = tmp_path / "out.json"

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            result = download_file("raw", "weather/2024/07/01/london.json", dest)

        assert isinstance(result, DownloadResult)
        assert result.success is True
        assert result.container == "raw"
        assert result.size_bytes == 128
        assert result.attempts == 1
        assert result.local_path == dest
        assert dest.exists()

    def test_atomic_write_creates_tmp_then_renames(self, tmp_path):
        blob_mock = _make_blob_client_mock(size=64)
        svc_mock = _make_service_client_mock(blob_mock)
        dest = tmp_path / "out.json"

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            download_file("raw", "blob.json", dest)

        # The .tmp file should not exist after successful download
        assert not (dest.with_suffix(".json.tmp")).exists()
        assert dest.exists()

    def test_blob_not_found_returns_failure(self, tmp_path):
        svc_mock = MagicMock()
        blob_mock = MagicMock()
        blob_mock.get_blob_properties.side_effect = ResourceNotFoundError("not found")
        svc_mock.get_blob_client.return_value = blob_mock
        dest = tmp_path / "out.json"

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            result = download_file("raw", "missing.json", dest)

        assert result.success is False
        assert "not found" in result.error.lower()
        assert result.attempts == 1   # no retry for not found
        assert not dest.exists()

    def test_size_mismatch_fails(self, tmp_path):
        # Properties report 100 bytes but download returns 50
        blob_mock = MagicMock()
        props = MagicMock()
        props.size = 100
        blob_mock.get_blob_properties.return_value = props
        stream = MagicMock()
        stream.readall.return_value = b"x" * 50
        blob_mock.download_blob.return_value = stream
        svc_mock = _make_service_client_mock(blob_mock)
        dest = tmp_path / "out.json"

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.download_from_blob.time.sleep"):
                result = download_file("raw", "blob.json", dest, verify_size=True)

        assert result.success is False
        assert result.attempts == 3
        assert not dest.exists()

    def test_transient_error_retries_three_times(self, tmp_path):
        blob_mock = _make_blob_client_mock(size=64)
        svc_mock = _make_service_client_mock(blob_mock)
        svc_mock.get_blob_client.side_effect = [
            ServiceRequestError("timeout"),
            ServiceRequestError("timeout"),
            blob_mock,
        ]
        dest = tmp_path / "out.json"

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.download_from_blob.time.sleep"):
                result = download_file("raw", "blob.json", dest)

        assert result.success is True
        assert result.attempts == 3

    def test_all_retries_exhausted_returns_failure(self, tmp_path):
        svc_mock = MagicMock()
        svc_mock.get_blob_client.side_effect = ServiceRequestError("persistent")
        dest = tmp_path / "out.json"

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.download_from_blob.time.sleep"):
                result = download_file("raw", "blob.json", dest)

        assert result.success is False
        assert result.attempts == 3
        assert "persistent" in result.error

    def test_creates_destination_directory(self, tmp_path):
        nested = tmp_path / "a" / "b" / "c" / "out.json"
        blob_mock = _make_blob_client_mock(size=32)
        svc_mock = _make_service_client_mock(blob_mock)

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            download_file("raw", "blob.json", nested)

        assert nested.parent.exists()
        assert nested.exists()


# ── download_prefix ───────────────────────────────────────────────────────────

class TestDownloadPrefix:
    def _make_blob_item(self, name: str) -> MagicMock:
        b = MagicMock()
        b.name = name
        return b

    def test_downloads_all_matching_blobs(self, tmp_path):
        blob_items = [
            self._make_blob_item("weather/2024/07/01/london.json"),
            self._make_blob_item("weather/2024/07/01/paris.json"),
        ]
        svc_mock = MagicMock()
        container_mock = MagicMock()
        container_mock.list_blobs.return_value = blob_items
        svc_mock.get_container_client.return_value = container_mock

        def fake_download(container, blob_path, destination, **kwargs):
            Path(destination).parent.mkdir(parents=True, exist_ok=True)
            Path(destination).write_bytes(b"data")
            return DownloadResult(success=True, blob_path=blob_path,
                                  local_path=Path(destination),
                                  container=container, size_bytes=4, attempts=1)

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.download_from_blob.download_file", side_effect=fake_download):
                report = download_prefix("raw", prefix="weather/2024/07/01/", output_dir=tmp_path)

        assert report.downloaded == 2
        assert report.failed == 0
        assert report.success is True

    def test_no_blobs_found_returns_zero_counts(self, tmp_path):
        svc_mock = MagicMock()
        container_mock = MagicMock()
        container_mock.list_blobs.return_value = []
        svc_mock.get_container_client.return_value = container_mock

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            report = download_prefix("raw", prefix="empty/", output_dir=tmp_path)

        assert report.downloaded == 0
        assert report.failed == 0

    def test_flatten_saves_to_output_dir_directly(self, tmp_path):
        blob_items = [self._make_blob_item("a/b/c/london.json")]
        svc_mock = MagicMock()
        container_mock = MagicMock()
        container_mock.list_blobs.return_value = blob_items
        svc_mock.get_container_client.return_value = container_mock

        captured_dest = []

        def fake_download(container, blob_path, destination, **kwargs):
            captured_dest.append(Path(destination))
            return DownloadResult(success=True, blob_path=blob_path,
                                  local_path=Path(destination),
                                  container=container, size_bytes=1, attempts=1)

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            with patch("scripts.download_from_blob.download_file", side_effect=fake_download):
                download_prefix("raw", prefix="a/", output_dir=tmp_path, flatten=True)

        assert captured_dest[0] == tmp_path / "london.json"

    def test_container_not_found_returns_empty_report(self, tmp_path):
        svc_mock = MagicMock()
        svc_mock.get_container_client.side_effect = ResourceNotFoundError("no container")

        with patch("scripts.download_from_blob._get_service_client", return_value=svc_mock):
            report = download_prefix("missing", prefix="x/", output_dir=tmp_path)

        assert report.downloaded == 0


# ── list_blobs ────────────────────────────────────────────────────────────────

class TestListBlobs:
    def test_returns_sorted_blob_names(self):
        blob_items = [MagicMock(name="c.json"), MagicMock(name="a.json"), MagicMock(name="b.json")]
        for b, n in zip(blob_items, ["c.json", "a.json", "b.json"]):
            b.name = n
        svc_mock = MagicMock()
        container_mock = MagicMock()
        container_mock.list_blobs.return_value = blob_items
        svc_mock.get_container_client.return_value = container_mock

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            result = upload_list_blobs("raw")

        assert result == ["a.json", "b.json", "c.json"]

    def test_container_not_found_returns_empty_list(self):
        svc_mock = MagicMock()
        svc_mock.get_container_client.side_effect = ResourceNotFoundError("no container")

        with patch("scripts.upload_to_blob._get_service_client", return_value=svc_mock):
            result = upload_list_blobs("missing")

        assert result == []


# ── Result dataclass helpers ──────────────────────────────────────────────────

class TestResultDataclasses:
    def test_batch_upload_report_success_property(self):
        report = BatchUploadReport(uploaded=3, failed=0)
        assert report.success is True

        report2 = BatchUploadReport(uploaded=2, failed=1)
        assert report2.success is False

    def test_batch_upload_report_failed_files(self):
        r1 = UploadResult(success=True, local_path=Path("a"), blob_path="x", container="raw")
        r2 = UploadResult(success=False, local_path=Path("b"), blob_path="y", container="raw", error="oops")
        report = BatchUploadReport(uploaded=1, failed=1, results=[r1, r2])
        failed = report.failed_files()
        assert len(failed) == 1
        assert failed[0].error == "oops"

    def test_batch_download_report_success_property(self):
        report = BatchDownloadReport(downloaded=5, failed=0)
        assert report.success is True

    def test_batch_download_report_summary_string(self):
        report = BatchDownloadReport(downloaded=3, failed=1, total_bytes=1024)
        summary = report.summary()
        assert "3" in summary
        assert "1" in summary
        assert "1,024" in summary
