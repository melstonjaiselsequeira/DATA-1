"""Gold layer engine: YAML-driven multi-table wealth analytics with deliberate ClickHouse engines."""

from __future__ import annotations

from dataclasses import dataclass

from src.common.clickhouse_client import ClickHouseClient
from src.common.logging_utils import get_logger
from src.common.settings import PlatformSettings
from src.config_engine.models import GoldConfig
from src.gold.guards import assert_gold_tenant_isolation

logger = get_logger(__name__)


@dataclass(frozen=True)
class GoldDDL:
    table_name: str
    engine_type: str
    create_table_sql: str
    insert_sql: str
    create_view_sql: str | None


def _engine_clause(config: GoldConfig) -> str:
    if config.engine.params:
        return f"{config.engine.type}({', '.join(config.engine.params)})"
    return f"{config.engine.type}()"


def build_gold_ddl(config: GoldConfig, settings: PlatformSettings) -> GoldDDL:
    """Compile a GoldConfig into ClickHouse DDL/DML and enforce tenant isolation guards."""
    silver_db = settings.clickhouse.silver_db
    gold_db = settings.clickhouse.gold_db
    target_table = f"{gold_db}.{config.table_name}"

    col_defs = ",\n    ".join(f"`{c.name}` {c.type}" for c in config.select)
    order_by_sql = ", ".join(f"`{c}`" for c in config.engine.order_by)
    partition_clause = (
        f"\nPARTITION BY {config.engine.partition_by}" if config.engine.partition_by else ""
    )

    create_table_sql = (
        f"CREATE TABLE IF NOT EXISTS {target_table} (\n"
        f"    {col_defs}\n"
        f")\n"
        f"ENGINE = {_engine_clause(config)}"
        f"{partition_clause}\n"
        f"ORDER BY ({order_by_sql})"
    )

    select_cols_csv = ", ".join(f"`{c.name}`" for c in config.select)
    select_exprs = ",\n    ".join(f"{c.expression} AS `{c.name}`" for c in config.select)

    from_clause = f"FROM {silver_db}.{config.source.base_table} AS {config.source.alias}"
    join_lines = [
        f"{j.join_type} JOIN {silver_db}.{j.table} AS {j.alias}\n    ON {j.condition}"
        for j in config.source.joins
    ]
    joins_sql = ("\n" + "\n".join(join_lines)) if join_lines else ""

    where_sql = ""
    if config.where:
        where_sql = "\nWHERE " + "\n  AND ".join(f"({w})" for w in config.where)

    group_by_sql = "\nGROUP BY " + ", ".join(config.group_by)

    having_sql = ""
    if config.having:
        having_sql = "\nHAVING " + "\n   AND ".join(f"({h})" for h in config.having)

    insert_sql = (
        f"INSERT INTO {target_table} ({select_cols_csv})\n"
        f"SELECT\n    {select_exprs}\n"
        f"{from_clause}{joins_sql}{where_sql}{group_by_sql}{having_sql}"
    )

    # Mandatory tenant isolation check before returning or executing SQL
    assert_gold_tenant_isolation(config, compiled_insert_sql=insert_sql)

    create_view_sql: str | None = None
    if config.read_view is not None:
        view_name = f"{gold_db}.{config.read_view.name}"
        view_selects = ",\n    ".join(
            f"{c.expression} AS `{c.name}`" for c in config.read_view.select
        )
        view_group_by = ", ".join(config.read_view.group_by)
        create_view_sql = (
            f"CREATE OR REPLACE VIEW {view_name} AS\n"
            f"SELECT\n    {view_selects}\n"
            f"FROM {target_table}\n"
            f"GROUP BY {view_group_by}"
        )

    return GoldDDL(
        table_name=config.table_name,
        engine_type=config.engine.type,
        create_table_sql=create_table_sql,
        insert_sql=insert_sql,
        create_view_sql=create_view_sql,
    )


def apply_gold_config(
    config: GoldConfig,
    ch_client: ClickHouseClient,
    settings: PlatformSettings,
) -> dict[str, int | str]:
    """Validate guards, create Gold table/view, and populate tenant-isolated analytics."""
    ddl = build_gold_ddl(config, settings)
    gold_db = settings.clickhouse.gold_db
    target_table = f"{gold_db}.{config.table_name}"

    ch_client.execute(ddl.create_table_sql)
    ch_client.execute(f"TRUNCATE TABLE {target_table}")
    ch_client.execute(ddl.insert_sql)

    if ddl.create_view_sql:
        ch_client.execute(ddl.create_view_sql)

    actual_engine = ch_client.query_scalar(
        f"SELECT engine FROM system.tables WHERE database = '{gold_db}' AND name = '{config.table_name}'"
    )
    if actual_engine != config.engine.type:
        raise ValueError(
            f"Gold table {target_table} expected engine '{config.engine.type}', "
            f"found '{actual_engine}'."
        )

    query_target = f"{gold_db}.{config.read_view.name}" if config.read_view else target_table
    row_count = int(ch_client.query_scalar(f"SELECT count() FROM {query_target}") or 0)
    org_count = int(
        ch_client.query_scalar(f"SELECT uniqExact(organisation_id) FROM {query_target}") or 0
    )

    logger.info(
        "Gold analytical table refreshed",
        extra={
            "structured": {
                "layer": "gold",
                "table": config.table_name,
                "engine": config.engine.type,
                "row_count": row_count,
                "organisations": org_count,
            }
        },
    )
    return {
        "table": config.table_name,
        "engine": config.engine.type,
        "row_count": row_count,
        "organisations": org_count,
    }
