"""Phase 4 live MinIO integration test verifying all 231 partitioned ORC uploads."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_generator.config import ORGANISATIONS, PROCESSING_DATES
from data_generator.partitioning import parse_partition_path
from data_generator.schemas import TABLE_ORDER
from src.common.minio_client import MinIOClient
from src.common.settings import load_settings

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.integration
def test_minio_bronze_bucket_contains_231_verified_partitioned_orc_objects() -> None:
    settings = load_settings()
    minio = MinIOClient(settings.minio)
    try:
        remote_sizes = minio.list_objects_with_sizes(prefix="source/")
    except Exception:  # noqa: BLE001
        pytest.skip("Live MinIO service is not reachable at MINIO_ENDPOINT.")

    expected_count = len(TABLE_ORDER) * len(ORGANISATIONS) * len(PROCESSING_DATES)
    assert len(remote_sizes) == expected_count == 231

    tables_seen: set[str] = set()
    orgs_seen: set[str] = set()
    dates_seen: set[str] = set()

    local_root = PROJECT_ROOT / "data" / "generated"
    for key, remote_size in remote_sizes.items():
        coords = parse_partition_path(key)
        tables_seen.add(coords.table_name)
        orgs_seen.add(coords.organisation_id)
        dates_seen.add(coords.processing_date)
        assert remote_size > 0, f"Zero-byte remote object: {key}"
        local_file = local_root / key
        if local_file.is_file():
            assert remote_size == local_file.stat().st_size, (
                f"Remote size mismatch for {key}: remote={remote_size}, local={local_file.stat().st_size}"
            )

    assert tables_seen == set(TABLE_ORDER)
    assert orgs_seen == set(ORGANISATIONS)
    assert dates_seen == set(PROCESSING_DATES)

    # Verify genuine ORC binary magic header ("ORC") directly from MinIO across multiple tables & orgs
    for sample_key in (
        "source/organisations/organisation_id=org_meridian/processing_date=2025-01-01/data.orc",
        "source/clients/organisation_id=org_vanguardia/processing_date=2025-01-04/data.orc",
        "source/holdings/organisation_id=org_solstice/processing_date=2025-01-07/data.orc",
        "source/trades/organisation_id=org_meridian/processing_date=2025-01-01/data.orc",
    ):
        assert minio.read_object_header(sample_key, num_bytes=3) == b"ORC"
