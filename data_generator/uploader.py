"""MinIO uploader and post-upload object integrity verification for partitioned ORC files."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from data_generator.config import DEFAULT_SOURCE_PREFIX
from data_generator.partitioning import parse_partition_path
from src.common.exceptions import StorageError
from src.common.logging_utils import get_logger
from src.common.minio_client import MinIOClient

logger = get_logger(__name__)


@dataclass
class UploadReport:
    bucket: str
    source_prefix: str
    files_uploaded: int
    total_bytes_uploaded: int
    tables_uploaded: list[str]
    verified_remote_objects: int


def upload_orc_dataset(
    local_dir: str | Path,
    minio_client: MinIOClient,
    bucket: str | None = None,
    source_prefix: str = DEFAULT_SOURCE_PREFIX,
    clean_first: bool = False,
) -> UploadReport:
    """Upload all partitioned ORC files to MinIO and verify key presence and exact byte sizes."""
    root = Path(local_dir)
    if not root.exists():
        raise FileNotFoundError(f"Generated dataset directory not found: {root}")

    orc_files = sorted(root.rglob("*.orc"))
    if not orc_files:
        raise ValueError(f"No .orc files found under {root}")

    tables_set: set[str] = set()
    uploads: list[tuple[Path, str, int]] = []
    for path in orc_files:
        rel = path.relative_to(root)
        coords = parse_partition_path(rel)
        size = path.stat().st_size
        if size <= 0:
            raise StorageError(f"Refusing to upload 0-byte ORC file: '{rel}'")
        tables_set.add(coords.table_name)
        uploads.append((path, rel.as_posix(), size))

    target_bucket = minio_client.ensure_bucket(bucket)
    if clean_first:
        removed = minio_client.delete_prefix(f"{source_prefix.strip('/')}/", bucket=target_bucket)
        logger.info(
            "Cleaned existing MinIO prefix prior to upload",
            extra={"structured": {"bucket": target_bucket, "prefix": source_prefix, "removed": removed}},
        )

    total_bytes = 0
    for local_path, object_key, size in uploads:
        minio_client.upload_file(local_path, object_key, bucket=target_bucket)
        total_bytes += size

    # Post-upload object validation: verify every expected key exists AND matches exact byte size
    remote_sizes = minio_client.list_objects_with_sizes(
        prefix=f"{source_prefix.strip('/')}/", bucket=target_bucket
    )
    missing: list[str] = []
    size_mismatches: list[str] = []
    for _, key, expected_size in uploads:
        if key not in remote_sizes:
            missing.append(key)
        elif remote_sizes[key] != expected_size:
            size_mismatches.append(f"{key} (local={expected_size}, remote={remote_sizes[key]})")

    if missing or size_mismatches:
        problems = []
        if missing:
            problems.append(f"{len(missing)} missing object(s), e.g. '{missing[0]}'")
        if size_mismatches:
            problems.append(f"{len(size_mismatches)} byte-size mismatch(es), e.g. '{size_mismatches[0]}'")
        raise StorageError(
            f"MinIO upload verification failed for s3://{target_bucket}/: {'; '.join(problems)}"
        )

    logger.info(
        "Uploaded and verified synthetic ORC dataset in MinIO",
        extra={
            "structured": {
                "bucket": target_bucket,
                "source_prefix": source_prefix,
                "tables": len(tables_set),
                "files_uploaded": len(uploads),
                "total_bytes_uploaded": total_bytes,
                "verified_remote_objects": len(uploads),
            }
        },
    )
    return UploadReport(
        bucket=target_bucket,
        source_prefix=source_prefix,
        files_uploaded=len(uploads),
        total_bytes_uploaded=total_bytes,
        tables_uploaded=sorted(tables_set),
        verified_remote_objects=len(uploads),
    )
