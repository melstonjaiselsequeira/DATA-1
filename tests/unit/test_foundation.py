"""Phase 1 unit tests: project foundation, env validation, logging, health checks, and CLI."""

from __future__ import annotations

import json
import logging
from io import BytesIO
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from typing_extensions import Self

from src.common.cli import main as platform_cli
from src.common.env_validation import (
    REQUIRED_PROJECT_DIRS,
    REQUIRED_PROJECT_FILES,
    validate_environment,
)
from src.common.exceptions import EnvironmentValidationError
from src.common.health import (
    HealthReport,
    ServiceCheckResult,
    check_airflow_health,
    check_clickhouse_health,
    check_minio_health,
)
from src.common.logging_utils import StructuredFormatter, get_logger
from src.common.settings import ClickHouseSettings, MinIOSettings, PlatformSettings, load_settings

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class _FakeHTTPResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._buf = BytesIO(body)

    def read(self) -> bytes:
        return self._buf.read()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        return None


@pytest.mark.unit
def test_project_foundation_structure_and_docs_exist() -> None:
    for rel_dir in REQUIRED_PROJECT_DIRS:
        assert (PROJECT_ROOT / rel_dir).is_dir(), f"Missing required dir: {rel_dir}"
    for rel_file in REQUIRED_PROJECT_FILES:
        assert (PROJECT_ROOT / rel_file).is_file(), f"Missing required file: {rel_file}"

    for doc_name in (
        "requirements.md",
        "requirements-traceability.md",
        "architecture.md",
        "workflow.md",
        "data-model.md",
        "silver-design.md",
        "gold-design.md",
        "schema-cli-design.md",
        "implementation-plan.md",
        "dataset-description.md",
        "dataset-validation-report.md",
    ):
        assert (PROJECT_ROOT / "docs" / doc_name).is_file(), f"Missing doc: {doc_name}"


@pytest.mark.unit
def test_validate_environment_passes_for_workspace() -> None:
    settings = load_settings(config_dir=PROJECT_ROOT / "configs")
    result = validate_environment(settings=settings, project_root=PROJECT_ROOT)
    assert result.passed is True, f"Unexpected env issues: {result.issues}"
    assert result.issues == []


@pytest.mark.unit
def test_validate_environment_catches_invalid_settings_and_missing_layout(tmp_path: Path) -> None:
    bad_settings = PlatformSettings(
        minio=MinIOSettings(
            endpoint="not-a-url",
            internal_endpoint="ftp://minio:9000",
            access_key="",
            secret_key="short",
            region="us-east-1",
            bronze_bucket="",
        ),
        clickhouse=ClickHouseSettings(
            host="",
            port=99999,
            user="",
            password="",
            bronze_db="",
            silver_db="silver",
            gold_db="gold",
        ),
        config_dir=tmp_path / "missing_configs",
        seed=20250101,
    )

    result = validate_environment(settings=bad_settings, project_root=tmp_path)
    assert result.passed is False
    assert any("MINIO_ENDPOINT" in i for i in result.issues)
    assert any("MINIO_ROOT_PASSWORD" in i for i in result.issues)
    assert any("CLICKHOUSE_HTTP_PORT" in i for i in result.issues)
    assert any("DATA1_CONFIG_DIR" in i for i in result.issues)
    assert any("Required directory missing" in i for i in result.issues)

    with pytest.raises(EnvironmentValidationError, match="Environment validation failed"):
        validate_environment(settings=bad_settings, project_root=tmp_path, raise_on_error=True)


@pytest.mark.unit
def test_structured_logger_emits_valid_json() -> None:
    formatter = StructuredFormatter()
    record = logging.LogRecord(
        name="data1.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="Foundation check",
        args=(),
        exc_info=None,
    )
    record.structured = {"phase": 1, "ok": True}
    rendered = formatter.format(record)
    parsed = json.loads(rendered)

    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "data1.test"
    assert parsed["message"] == "Foundation check"
    assert parsed["phase"] == 1
    assert parsed["ok"] is True

    logger = get_logger("data1.foundation.test")
    assert logger.handlers


@pytest.mark.unit
def test_health_probes_report_healthy_and_unreachable_states(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = load_settings(config_dir=PROJECT_ROOT / "configs")

    # 1. MinIO healthy mock
    monkeypatch.setattr(
        "urllib.request.urlopen",
        lambda url, timeout=3.0: _FakeHTTPResponse(200, b""),
    )
    minio_res = check_minio_health(settings)
    assert minio_res.status == "HEALTHY"

    # 2. Airflow healthy mock
    airflow_body = json.dumps(
        {"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}}
    ).encode("utf-8")
    monkeypatch.setattr(
        "urllib.request.urlopen",
        lambda url, timeout=3.0: _FakeHTTPResponse(200, airflow_body),
    )
    airflow_res = check_airflow_health()
    assert airflow_res.status == "HEALTHY"

    # 3. ClickHouse unreachable mock
    def _raise_timeout(*_: Any, **__: Any) -> None:
        raise TimeoutError("connection timed out")

    monkeypatch.setattr("urllib.request.urlopen", _raise_timeout)
    ch_res = check_clickhouse_health(settings)
    assert ch_res.status == "UNREACHABLE"

    report = HealthReport(environment_valid=True, services=[minio_res, airflow_res, ch_res])
    assert report.all_services_healthy is False
    assert report.to_dict()["environment_valid"] is True


@pytest.mark.unit
def test_common_cli_validate_env_and_health_commands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = CliRunner()

    env_res = runner.invoke(
        platform_cli,
        ["validate-env", "--project-root", str(PROJECT_ROOT), "--config-dir", str(PROJECT_ROOT / "configs")],
    )
    assert env_res.exit_code == 0, env_res.output
    env_json = json.loads(env_res.output)
    assert env_json["passed"] is True

    # Mock run_health_checks for deterministic offline CLI test
    fake_report = HealthReport(
        environment_valid=True,
        services=[
            ServiceCheckResult("minio", "HEALTHY", "http://localhost:9000/minio/health/live", "HTTP 200 live"),
            ServiceCheckResult("clickhouse", "UNREACHABLE", "http://localhost:8123/ping", "offline"),
            ServiceCheckResult("airflow", "UNREACHABLE", "http://localhost:8080/health", "offline"),
        ],
    )
    monkeypatch.setattr("src.common.cli.run_health_checks", lambda timeout_seconds=3.0: fake_report)

    health_ok = runner.invoke(platform_cli, ["health"])
    assert health_ok.exit_code == 0
    assert json.loads(health_ok.output)["environment_valid"] is True

    health_strict = runner.invoke(platform_cli, ["health", "--require-live"])
    assert health_strict.exit_code == 1
