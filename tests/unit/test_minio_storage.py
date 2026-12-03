"""Phase 4 unit tests: MinIO client retries, error handling, bucket creation, and upload validation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from data_generator.uploader import upload_orc_dataset
from src.common.exceptions import StorageError
from src.common.minio_client import MinIOClient
from src.common.settings import MinIOSettings


def _make_settings() -> MinIOSettings:
    return MinIOSettings(
        endpoint="http://localhost:9000",
        internal_endpoint="http://minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin123",
        region="us-east-1",
        bronze_bucket="bronze",
    )


class _FakeMinIOClient:
    """In-memory stub simulating MinIOClient for uploader verification unit tests."""

    def __init__(self, corrupt_size: bool = False) -> None:
        self.corrupt_size = corrupt_size
        self.buckets: set[str] = set()
        self.objects: dict[str, int] = {}

    def ensure_bucket(self, bucket: str | None = None) -> str:
        target = bucket or "bronze"
        self.buckets.add(target)
        return target

    def delete_prefix(self, prefix: str, bucket: str | None = None) -> int:
        keys = [k for k in self.objects if k.startswith(prefix)]
        for k in keys:
            del self.objects[k]
        return len(keys)

    def upload_file(self, local_path: Path, key: str, bucket: str | None = None) -> str:
        size = local_path.stat().st_size
        self.objects[key] = size - 1 if self.corrupt_size else size
        return f"s3://{bucket or 'bronze'}/{key}"

    def list_objects_with_sizes(
        self, prefix: str = "", bucket: str | None = None
    ) -> dict[str, int]:
        return {k: v for k, v in sorted(self.objects.items()) if k.startswith(prefix)}


@pytest.mark.unit
def test_minio_client_retries_transient_connection_error_and_succeeds(tmp_path: Path) -> None:
    client = MinIOClient(_make_settings(), max_retries=3, retry_backoff_seconds=0.0)
    sample = tmp_path / "data.orc"
    sample.write_bytes(b"ORC_TEST_PAYLOAD")

    attempts = {"count": 0}

    def _flaky_upload(filename: str, bucket: str, key: str) -> None:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise EndpointConnectionError(endpoint_url="http://localhost:9000")

    client._client.upload_file = _flaky_upload  # type: ignore[method-assign]
    uri = client.upload_file(sample, "source/clients/organisation_id=org_meridian/processing_date=2025-01-01/data.orc")
    assert attempts["count"] == 3
    assert uri.startswith("s3://bronze/source/clients/")


@pytest.mark.unit
def test_minio_client_does_not_retry_auth_error_and_raises_storage_error(tmp_path: Path) -> None:
    client = MinIOClient(_make_settings(), max_retries=3, retry_backoff_seconds=0.0)
    sample = tmp_path / "data.orc"
    sample.write_bytes(b"ORC_TEST_PAYLOAD")

    attempts = {"count": 0}

    def _denied_upload(*_: Any, **__: Any) -> None:
        attempts["count"] += 1
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Forbidden"}}, "PutObject"
        )

    client._client.upload_file = _denied_upload  # type: ignore[method-assign]
    with pytest.raises(StorageError, match="AccessDenied"):
        client.upload_file(sample, "source/test/data.orc")
    assert attempts["count"] == 1


@pytest.mark.unit
def test_minio_client_creates_bucket_when_missing() -> None:
    client = MinIOClient(_make_settings(), max_retries=2, retry_backoff_seconds=0.0)
    created: list[str] = []

    def _missing_head(Bucket: str) -> None:
        raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket")

    def _create_bucket(Bucket: str) -> None:
        created.append(Bucket)

    client._client.head_bucket = _missing_head  # type: ignore[method-assign]
    client._client.create_bucket = _create_bucket  # type: ignore[method-assign]

    bucket = client.ensure_bucket("bronze")
    assert bucket == "bronze"
    assert created == ["bronze"]


@pytest.mark.unit
def test_uploader_validates_partition_paths_and_byte_sizes(tmp_path: Path) -> None:
    valid_path = (
        tmp_path
        / "good"
        / "source"
        / "accounts"
        / "organisation_id=org_meridian"
        / "processing_date=2025-01-01"
        / "data.orc"
    )
    valid_path.parent.mkdir(parents=True, exist_ok=True)
    valid_path.write_bytes(b"ORC_VALID_BYTES")

    fake_ok = _FakeMinIOClient(corrupt_size=False)
    rep = upload_orc_dataset(tmp_path / "good", fake_ok, clean_first=True)  # type: ignore[arg-type]
    assert rep.files_uploaded == 1
    assert rep.verified_remote_objects == 1
    assert rep.total_bytes_uploaded == len(b"ORC_VALID_BYTES")

    # Byte-size mismatch during post-upload verification must fail with StorageError
    fake_bad = _FakeMinIOClient(corrupt_size=True)
    with pytest.raises(StorageError, match="byte-size mismatch"):
        upload_orc_dataset(tmp_path / "good", fake_bad)  # type: ignore[arg-type]

    # Unpartitioned path must be rejected before upload
    bad_dir = tmp_path / "bad_layout"
    bad_dir.mkdir()
    (bad_dir / "random.orc").write_bytes(b"ORC_DATA")
    with pytest.raises(ValueError, match="does not match required partition format"):
        upload_orc_dataset(bad_dir, fake_ok)  # type: ignore[arg-type]
