"""Idempotent MinIO S3-compatible object storage client with retries and object validation."""

from __future__ import annotations

import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from botocore.exceptions import ConnectionError as BotoConnectionError

from src.common.exceptions import StorageError
from src.common.logging_utils import get_logger
from src.common.settings import MinIOSettings

logger = get_logger(__name__)

T = TypeVar("T")


class MinIOClient:
    """Boto3 S3 wrapper targeting MinIO with path-style addressing, retries, and validation."""

    def __init__(
        self,
        settings: MinIOSettings,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.5,
    ) -> None:
        self.settings = settings
        self.max_retries = max(1, max_retries)
        self.retry_backoff_seconds = max(0.0, retry_backoff_seconds)
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.endpoint,
            aws_access_key_id=settings.access_key,
            aws_secret_access_key=settings.secret_key,
            region_name=settings.region,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": self.max_retries, "mode": "standard"},
            ),
        )

    def _run_with_retry(self, operation: str, fn: Callable[[], T]) -> T:
        """Execute an S3 operation with exponential backoff on transient failures."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return fn()
            except (BotoConnectionError, BotoCoreError, ClientError) as exc:
                last_exc = exc
                if isinstance(exc, ClientError):
                    code = str(exc.response.get("Error", {}).get("Code", ""))
                    # Do not retry deterministic client errors (auth/permission/not-found)
                    if code in {"403", "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "NoSuchKey", "404"}:
                        raise StorageError(f"MinIO {operation} failed ({code}): {exc}") from exc
                if attempt < self.max_retries:
                    delay = self.retry_backoff_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "Transient MinIO error; retrying operation",
                        extra={
                            "structured": {
                                "operation": operation,
                                "attempt": attempt,
                                "max_retries": self.max_retries,
                                "delay_seconds": delay,
                            }
                        },
                    )
                    if delay > 0:
                        time.sleep(delay)
        raise StorageError(
            f"MinIO {operation} failed after {self.max_retries} attempt(s): {last_exc}"
        ) from last_exc

    def ensure_bucket(self, bucket: str | None = None) -> str:
        """Create the target bucket idempotently if it does not already exist."""
        target = bucket or self.settings.bronze_bucket
        try:
            self._client.head_bucket(Bucket=target)
            logger.info("MinIO bucket verified", extra={"structured": {"bucket": target}})
            return target
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code not in {"404", "NoSuchBucket", "NotFound"}:
                raise StorageError(f"MinIO head_bucket failed for '{target}': {exc}") from exc

        def _create() -> None:
            self._client.create_bucket(Bucket=target)

        self._run_with_retry(f"create_bucket({target})", _create)
        logger.info("MinIO bucket created", extra={"structured": {"bucket": target}})
        return target

    def upload_file(self, local_path: Path, key: str, bucket: str | None = None) -> str:
        """Upload a local file to MinIO under the specified object key with retry."""
        if not local_path.is_file():
            raise StorageError(f"Cannot upload missing local file: {local_path}")
        target = bucket or self.settings.bronze_bucket

        def _upload() -> None:
            self._client.upload_file(str(local_path), target, key)

        self._run_with_retry(f"upload_file({target}/{key})", _upload)
        return f"s3://{target}/{key}"

    def list_objects_with_sizes(
        self, prefix: str = "", bucket: str | None = None
    ) -> dict[str, int]:
        """Return a mapping of `{object_key: byte_size}` for all objects matching prefix."""
        target = bucket or self.settings.bronze_bucket

        def _list() -> dict[str, int]:
            paginator = self._client.get_paginator("list_objects_v2")
            result: dict[str, int] = {}
            for page in paginator.paginate(Bucket=target, Prefix=prefix):
                for obj in page.get("Contents", []):
                    result[obj["Key"]] = int(obj["Size"])
            return dict(sorted(result.items()))

        return self._run_with_retry(f"list_objects({target}/{prefix})", _list)

    def list_keys(self, prefix: str = "", bucket: str | None = None) -> list[str]:
        """Return all object keys matching a prefix sorted lexicographically."""
        return list(self.list_objects_with_sizes(prefix=prefix, bucket=bucket).keys())

    def head_object_size(self, key: str, bucket: str | None = None) -> int:
        """Return byte size of a stored MinIO object."""
        target = bucket or self.settings.bronze_bucket

        def _head() -> int:
            resp = self._client.head_object(Bucket=target, Key=key)
            return int(resp["ContentLength"])

        return self._run_with_retry(f"head_object({target}/{key})", _head)

    def read_object_header(
        self, key: str, num_bytes: int = 3, bucket: str | None = None
    ) -> bytes:
        """Read the leading N bytes of a MinIO object (e.g. to verify ORC magic header)."""
        target = bucket or self.settings.bronze_bucket

        def _get() -> bytes:
            resp = self._client.get_object(
                Bucket=target, Key=key, Range=f"bytes=0-{max(0, num_bytes - 1)}"
            )
            return resp["Body"].read()

        return self._run_with_retry(f"read_object_header({target}/{key})", _get)

    def delete_prefix(self, prefix: str, bucket: str | None = None) -> int:
        """Delete all objects under a key prefix for clean idempotent reloads."""
        target = bucket or self.settings.bronze_bucket
        keys = self.list_keys(prefix=prefix, bucket=target)
        if not keys:
            return 0
        deleted = 0
        for i in range(0, len(keys), 1000):
            batch = [{"Key": k} for k in keys[i : i + 1000]]

            def _delete_batch(objects: list[dict[str, str]] = batch) -> None:
                self._client.delete_objects(Bucket=target, Delete={"Objects": objects})

            self._run_with_retry(f"delete_prefix({target}/{prefix})", _delete_batch)
            deleted += len(batch)
        return deleted
