"""Phase 2 live Docker environment integration tests (MinIO, ClickHouse, Airflow)."""

from __future__ import annotations

import pytest

from src.common.clickhouse_client import ClickHouseClient
from src.common.health import run_health_checks
from src.common.minio_client import MinIOClient
from src.common.settings import load_settings


@pytest.mark.integration
def test_all_docker_services_report_healthy() -> None:
    settings = load_settings()
    report = run_health_checks(settings=settings, timeout_seconds=5.0)
    statuses = {s.service: s.status for s in report.services}

    if all(st == "UNREACHABLE" for st in statuses.values()):
        pytest.skip("Docker Compose services are not running locally.")

    assert report.environment_valid is True
    assert statuses == {
        "minio": "HEALTHY",
        "clickhouse": "HEALTHY",
        "airflow": "HEALTHY",
    }, f"Unhealthy service(s): {report.to_dict()}"
    assert report.all_services_healthy is True


@pytest.mark.integration
def test_minio_bronze_bucket_initialized() -> None:
    settings = load_settings()
    minio = MinIOClient(settings.minio)
    try:
        bucket = minio.ensure_bucket()
    except Exception:  # noqa: BLE001
        pytest.skip("MinIO is not reachable.")
    assert bucket == settings.minio.bronze_bucket


@pytest.mark.integration
def test_clickhouse_medallion_databases_initialized() -> None:
    settings = load_settings()
    ch = ClickHouseClient(settings.clickhouse)
    try:
        assert ch.ping() is True
        dbs = {row[0] for row in ch.query_rows("SHOW DATABASES")}
    except Exception:  # noqa: BLE001
        pytest.skip("ClickHouse is not reachable.")
    finally:
        ch.close()

    assert {
        settings.clickhouse.bronze_db,
        settings.clickhouse.silver_db,
        settings.clickhouse.gold_db,
    }.issubset(dbs)
