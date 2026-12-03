"""ClickHouse analytical database client wrapper."""

from __future__ import annotations

from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from src.common.exceptions import WarehouseError
from src.common.logging_utils import get_logger
from src.common.settings import ClickHouseSettings

logger = get_logger(__name__)


class ClickHouseClient:
    """Thin clickhouse-connect wrapper with structured logging and explicit exceptions."""

    def __init__(self, settings: ClickHouseSettings) -> None:
        self.settings = settings
        self._client: Client | None = None

    @property
    def client(self) -> Client:
        if self._client is None:
            try:
                self._client = clickhouse_connect.get_client(
                    host=self.settings.host,
                    port=self.settings.port,
                    username=self.settings.user,
                    password=self.settings.password,
                )
            except Exception as exc:
                raise WarehouseError(
                    f"Failed to connect to ClickHouse at "
                    f"{self.settings.host}:{self.settings.port}: {exc}"
                ) from exc
        return self._client

    def ping(self) -> bool:
        """Return True if ClickHouse responds to SELECT 1."""
        row = self.client.query("SELECT 1").first_row
        return bool(row and row[0] == 1)

    def execute(self, sql: str, parameters: dict[str, Any] | None = None) -> None:
        """Execute a DDL or DML statement."""
        logger.debug(
            "Executing ClickHouse command",
            extra={"structured": {"sql_preview": " ".join(sql.split())[:160]}},
        )
        try:
            self.client.command(sql, parameters=parameters)
        except Exception as exc:
            raise WarehouseError(f"ClickHouse command failed: {exc}") from exc

    def query_rows(
        self, sql: str, parameters: dict[str, Any] | None = None
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return rows as tuples."""
        try:
            result = self.client.query(sql, parameters=parameters)
            return [tuple(r) for r in result.result_rows]
        except Exception as exc:
            raise WarehouseError(f"ClickHouse query failed: {exc}") from exc

    def query_dicts(
        self, sql: str, parameters: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """Execute a query and return rows as column-keyed dictionaries."""
        try:
            result = self.client.query(sql, parameters=parameters)
            cols = list(result.column_names)
            return [dict(zip(cols, r)) for r in result.result_rows]
        except Exception as exc:
            raise WarehouseError(f"ClickHouse query failed: {exc}") from exc

    def query_scalar(self, sql: str, parameters: dict[str, Any] | None = None) -> Any:
        """Execute a query and return a single scalar result."""
        rows = self.query_rows(sql, parameters=parameters)
        if not rows or not rows[0]:
            return None
        return rows[0][0]

    def ensure_databases(self) -> None:
        """Idempotently ensure bronze, silver, and gold databases exist."""
        dbs = [
            self.settings.bronze_db,
            self.settings.silver_db,
            self.settings.gold_db,
        ]
        for db in dbs:
            self.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
        logger.info(
            "Ensured ClickHouse Medallion databases",
            extra={"structured": {"databases": dbs}},
        )

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None
