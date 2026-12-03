"""Real platform health checks for environment, MinIO, ClickHouse, and Airflow."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Literal

from src.common.clickhouse_client import ClickHouseClient
from src.common.env_validation import validate_environment
from src.common.logging_utils import get_logger
from src.common.settings import PlatformSettings, load_settings

logger = get_logger(__name__)

HealthState = Literal["HEALTHY", "UNREACHABLE", "UNHEALTHY"]


@dataclass(frozen=True)
class ServiceCheckResult:
    service: str
    status: HealthState
    endpoint: str
    detail: str


@dataclass
class HealthReport:
    environment_valid: bool
    services: list[ServiceCheckResult] = field(default_factory=list)

    @property
    def all_services_healthy(self) -> bool:
        return self.environment_valid and all(s.status == "HEALTHY" for s in self.services)

    def to_dict(self) -> dict[str, object]:
        return {
            "environment_valid": self.environment_valid,
            "all_services_healthy": self.all_services_healthy,
            "services": [asdict(s) for s in self.services],
        }


def check_minio_health(settings: PlatformSettings, timeout_seconds: float = 3.0) -> ServiceCheckResult:
    """Probe MinIO liveness endpoint."""
    url = f"{settings.minio.endpoint.rstrip('/')}/minio/health/live"
    try:
        with urllib.request.urlopen(url, timeout=timeout_seconds) as resp:
            if resp.status == 200:
                return ServiceCheckResult("minio", "HEALTHY", url, "HTTP 200 live")
            return ServiceCheckResult("minio", "UNHEALTHY", url, f"HTTP {resp.status}")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return ServiceCheckResult("minio", "UNREACHABLE", url, str(exc))


def check_clickhouse_health(
    settings: PlatformSettings, timeout_seconds: float = 3.0
) -> ServiceCheckResult:
    """Probe ClickHouse HTTP /ping and verify authenticated SELECT 1."""
    base_url = f"http://{settings.clickhouse.host}:{settings.clickhouse.port}"
    ping_url = f"{base_url}/ping"
    try:
        with urllib.request.urlopen(ping_url, timeout=timeout_seconds) as resp:
            body = resp.read().decode("utf-8", errors="replace").strip()
            if resp.status != 200 or "Ok" not in body:
                return ServiceCheckResult("clickhouse", "UNHEALTHY", ping_url, f"Unexpected /ping: {body}")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return ServiceCheckResult("clickhouse", "UNREACHABLE", ping_url, str(exc))

    client = ClickHouseClient(settings.clickhouse)
    try:
        ok = client.ping()
        if ok:
            return ServiceCheckResult("clickhouse", "HEALTHY", base_url, "SELECT 1 succeeded")
        return ServiceCheckResult("clickhouse", "UNHEALTHY", base_url, "SELECT 1 returned falsy")
    except Exception as exc:  # noqa: BLE001
        return ServiceCheckResult("clickhouse", "UNHEALTHY", base_url, str(exc))
    finally:
        client.close()


def check_airflow_health(timeout_seconds: float = 3.0) -> ServiceCheckResult:
    """Probe local Airflow webserver /health endpoint."""
    port = os.getenv("AIRFLOW_WEBSERVER_PORT", "8080")
    host = os.getenv("AIRFLOW_WEBSERVER_HOST", "localhost")
    url = f"http://{host}:{port}/health"
    try:
        with urllib.request.urlopen(url, timeout=timeout_seconds) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            if resp.status != 200:
                return ServiceCheckResult("airflow", "UNHEALTHY", url, f"HTTP {resp.status}")
            payload = json.loads(raw)
            meta_status = payload.get("metadatabase", {}).get("status", "unknown")
            sched_status = payload.get("scheduler", {}).get("status", "unknown")
            if meta_status == "healthy" and sched_status == "healthy":
                return ServiceCheckResult(
                    "airflow", "HEALTHY", url, f"metadatabase={meta_status}, scheduler={sched_status}"
                )
            return ServiceCheckResult(
                "airflow", "UNHEALTHY", url, f"metadatabase={meta_status}, scheduler={sched_status}"
            )
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        return ServiceCheckResult("airflow", "UNREACHABLE", url, str(exc))


def run_health_checks(
    settings: PlatformSettings | None = None,
    project_root: Path | None = None,
    timeout_seconds: float = 3.0,
) -> HealthReport:
    """Run environment validation plus live health checks for MinIO, ClickHouse, and Airflow."""
    cfg = settings or load_settings()
    env_result = validate_environment(settings=cfg, project_root=project_root)

    checks = [
        check_minio_health(cfg, timeout_seconds=timeout_seconds),
        check_clickhouse_health(cfg, timeout_seconds=timeout_seconds),
        check_airflow_health(timeout_seconds=timeout_seconds),
    ]
    report = HealthReport(environment_valid=env_result.passed, services=checks)

    logger.info(
        "Platform health check completed",
        extra={
            "structured": {
                "environment_valid": report.environment_valid,
                "all_services_healthy": report.all_services_healthy,
                "statuses": {c.service: c.status for c in checks},
            }
        },
    )
    return report
