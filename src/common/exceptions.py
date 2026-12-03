"""Explicit exception hierarchy for DATA-1 platform components."""

from __future__ import annotations


class Data1Error(Exception):
    """Base exception for all DATA-1 platform errors."""


class EnvironmentValidationError(Data1Error):
    """Raised when required environment variables or project paths are invalid."""

    def __init__(self, issues: list[str]) -> None:
        self.issues = issues
        super().__init__(
            f"Environment validation failed with {len(issues)} issue(s):\n- "
            + "\n- ".join(issues)
        )


class ServiceHealthError(Data1Error):
    """Raised when one or more required platform services fail health checks."""


class ConfigurationError(Data1Error):
    """Raised when a YAML pipeline configuration is missing, malformed, or invalid."""


class StorageError(Data1Error):
    """Raised when MinIO / object storage operations fail."""


class WarehouseError(Data1Error):
    """Raised when ClickHouse DDL/DML or query operations fail."""
