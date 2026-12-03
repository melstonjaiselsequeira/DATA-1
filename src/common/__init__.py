"""Shared platform foundation utilities for DATA-1."""

from src.common.clickhouse_client import ClickHouseClient
from src.common.env_validation import (
    REQUIRED_PROJECT_DIRS,
    REQUIRED_PROJECT_FILES,
    EnvironmentValidationResult,
    validate_environment,
)
from src.common.exceptions import (
    ConfigurationError,
    Data1Error,
    EnvironmentValidationError,
    ServiceHealthError,
    StorageError,
    WarehouseError,
)
from src.common.health import (
    HealthReport,
    ServiceCheckResult,
    check_airflow_health,
    check_clickhouse_health,
    check_minio_health,
    run_health_checks,
)
from src.common.logging_utils import StructuredFormatter, get_logger
from src.common.minio_client import MinIOClient
from src.common.settings import ClickHouseSettings, MinIOSettings, PlatformSettings, load_settings
from src.common.tz import ensure_pyarrow_tzdata

ensure_pyarrow_tzdata()

__all__ = [
    "REQUIRED_PROJECT_DIRS",
    "REQUIRED_PROJECT_FILES",
    "ClickHouseClient",
    "ClickHouseSettings",
    "ConfigurationError",
    "Data1Error",
    "EnvironmentValidationError",
    "EnvironmentValidationResult",
    "HealthReport",
    "MinIOClient",
    "MinIOSettings",
    "PlatformSettings",
    "ServiceCheckResult",
    "ServiceHealthError",
    "StorageError",
    "StructuredFormatter",
    "WarehouseError",
    "check_airflow_health",
    "check_clickhouse_health",
    "check_minio_health",
    "ensure_pyarrow_tzdata",
    "get_logger",
    "load_settings",
    "run_health_checks",
    "validate_environment",
]
