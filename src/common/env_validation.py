"""Environment and workspace foundation validator for DATA-1."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from src.common.exceptions import EnvironmentValidationError
from src.common.logging_utils import get_logger
from src.common.settings import PlatformSettings, load_settings

logger = get_logger(__name__)

REQUIRED_PROJECT_DIRS: tuple[str, ...] = (
    "configs/bronze",
    "configs/silver",
    "configs/gold",
    "data_generator",
    "schema_cli",
    "airflow/dags",
    "src/bronze",
    "src/silver",
    "src/gold",
    "src/config_engine",
    "src/common",
    "tests/unit",
    "tests/integration",
    "tests/e2e",
    "docs",
    "scripts",
    "data",
)

REQUIRED_PROJECT_FILES: tuple[str, ...] = (
    "AGENTS.md",
    "README.md",
    ".env.example",
    "docker-compose.yml",
    "pyproject.toml",
    "requirements.txt",
)


@dataclass
class EnvironmentValidationResult:
    project_root: Path
    config_dir: Path
    passed: bool
    issues: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def _is_valid_http_url(url: str) -> bool:
    parsed = urlparse(url)
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def validate_environment(
    settings: PlatformSettings | None = None,
    project_root: Path | None = None,
    raise_on_error: bool = False,
) -> EnvironmentValidationResult:
    """Validate platform settings, URLs, credentials, ports, and project directory layout."""
    cfg = settings or load_settings()
    root = (project_root or Path.cwd()).resolve()
    issues: list[str] = []
    warnings: list[str] = []

    # 1. MinIO settings checks
    if not _is_valid_http_url(cfg.minio.endpoint):
        issues.append(f"MINIO_ENDPOINT must be a valid http(s) URL (got '{cfg.minio.endpoint}').")
    if not _is_valid_http_url(cfg.minio.internal_endpoint):
        issues.append(
            f"MINIO_INTERNAL_ENDPOINT must be a valid http(s) URL "
            f"(got '{cfg.minio.internal_endpoint}')."
        )
    if not cfg.minio.access_key.strip():
        issues.append("MINIO_ROOT_USER must not be empty.")
    if len(cfg.minio.secret_key.strip()) < 8:
        issues.append("MINIO_ROOT_PASSWORD must be at least 8 characters (MinIO requirement).")
    if not cfg.minio.bronze_bucket.strip():
        issues.append("MINIO_BRONZE_BUCKET must not be empty.")

    # 2. ClickHouse settings checks
    if not cfg.clickhouse.host.strip():
        issues.append("CLICKHOUSE_HOST must not be empty.")
    if not (1 <= cfg.clickhouse.port <= 65535):
        issues.append(
            f"CLICKHOUSE_HTTP_PORT must be between 1 and 65535 (got {cfg.clickhouse.port})."
        )
    if not cfg.clickhouse.user.strip():
        issues.append("CLICKHOUSE_USER must not be empty.")
    if not cfg.clickhouse.password.strip():
        issues.append("CLICKHOUSE_PASSWORD must not be empty.")
    for label, db_name in (
        ("CLICKHOUSE_BRONZE_DB", cfg.clickhouse.bronze_db),
        ("CLICKHOUSE_SILVER_DB", cfg.clickhouse.silver_db),
        ("CLICKHOUSE_GOLD_DB", cfg.clickhouse.gold_db),
    ):
        if not db_name.strip():
            issues.append(f"{label} must not be empty.")

    # 3. Config directory and workspace layout checks
    if not cfg.config_dir.exists():
        issues.append(f"DATA1_CONFIG_DIR does not exist: {cfg.config_dir}")

    for rel_dir in REQUIRED_PROJECT_DIRS:
        if not (root / rel_dir).is_dir():
            issues.append(f"Required directory missing: {rel_dir}")

    for rel_file in REQUIRED_PROJECT_FILES:
        if not (root / rel_file).is_file():
            issues.append(f"Required project file missing: {rel_file}")

    if not (root / ".env").is_file():
        warnings.append(
            "Local .env file not found; falling back to environment variables / defaults."
        )

    passed = len(issues) == 0
    logger.info(
        "Environment validation completed",
        extra={
            "structured": {
                "passed": passed,
                "issue_count": len(issues),
                "warning_count": len(warnings),
            }
        },
    )

    result = EnvironmentValidationResult(
        project_root=root,
        config_dir=cfg.config_dir,
        passed=passed,
        issues=issues,
        warnings=warnings,
    )
    if raise_on_error and not passed:
        raise EnvironmentValidationError(issues)
    return result
