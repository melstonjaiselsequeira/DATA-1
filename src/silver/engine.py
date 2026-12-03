"""Silver layer engine: YAML-driven cleaning, org-aware deduplication, SCD Type 2, and FK checks."""

from __future__ import annotations

from dataclasses import dataclass

from src.common.clickhouse_client import ClickHouseClient
from src.common.logging_utils import get_logger
from src.common.settings import PlatformSettings
from src.config_engine.models import SilverConfig

logger = get_logger(__name__)

OPEN_ENDED_VALID_TO = "toDateTime('2099-12-31 23:59:59')"


@dataclass(frozen=True)
class SilverDDL:
    table_name: str
    mode: str
    create_history_sql: str | None
    insert_history_sql: str | None
    create_current_sql: str
    insert_current_sql: str
    fk_check_queries: dict[str, str]


def _col_type(col_type: str, nullable: bool) -> str:
    if not nullable or col_type.startswith("Nullable("):
        return col_type
    return f"Nullable({col_type})"


def _format_order_desc(cols: list[str]) -> str:
    return ", ".join(f"`{c}` DESC" for c in cols)


def _format_order_asc(cols: list[str]) -> str:
    return ", ".join(f"`{c}` ASC" for c in cols)


def build_silver_ddl(config: SilverConfig, settings: PlatformSettings) -> SilverDDL:
    """Compile a SilverConfig into idempotent ClickHouse DDL, load SQL, and FK checks."""
    bronze_db = settings.clickhouse.bronze_db
    silver_db = settings.clickhouse.silver_db
    source_table = f"{bronze_db}.{config.source_bronze_table}"

    current_table = f"{silver_db}.{config.table_name}_current"
    history_table = f"{silver_db}.{config.table_name}_history"

    base_col_defs = [f"`{c.name}` {_col_type(c.type, c.nullable)}" for c in config.columns]
    base_col_names = [f"`{c.name}`" for c in config.columns]
    base_cols_csv = ", ".join(base_col_names)
    select_exprs = ",\n        ".join(f"{c.expression} AS `{c.name}`" for c in config.columns)

    where_clause = ""
    if config.filters:
        joined = "\n      AND ".join(f"({flt})" for flt in config.filters)
        where_clause = f"\n    WHERE {joined}"

    scoped_keys = [f"`{k}`" for k in config.scoped_business_keys]
    scoped_keys_sql = ", ".join(scoped_keys)
    primary_version_col = config.version_columns[0]
    order_by_sql = ", ".join(f"`{c}`" for c in config.order_by)

    # Tenant-scoped foreign-key orphan check queries
    fk_queries: dict[str, str] = {}
    for rel in config.parent_relationships:
        parent_current = f"{silver_db}.{rel.parent_table}_current"
        fk_label = f"{config.table_name}.{rel.local_key}->{rel.parent_table}.{rel.parent_key}"
        null_guard = f"\nWHERE c.`{rel.local_key}` IS NOT NULL" if rel.nullable else ""
        fk_queries[fk_label] = (
            f"SELECT count()\n"
            f"FROM (\n"
            f"    SELECT organisation_id, `{rel.local_key}`\n"
            f"    FROM {current_table} AS c{null_guard}\n"
            f") AS child\n"
            f"LEFT ANTI JOIN {parent_current} AS parent\n"
            f"  ON child.organisation_id = parent.organisation_id\n"
            f" AND child.`{rel.local_key}` = parent.`{rel.parent_key}`"
        )

    if config.mode == "scd2_and_current":
        history_col_defs = ",\n    ".join(
            [
                *base_col_defs,
                "`record_hash` String",
                "`version_num` UInt32",
                "`valid_from` DateTime",
                "`valid_to` DateTime",
                "`is_current` UInt8",
                "`_silver_loaded_at` DateTime DEFAULT now()",
            ]
        )
        create_history_sql = (
            f"CREATE TABLE IF NOT EXISTS {history_table} (\n"
            f"    {history_col_defs}\n"
            f")\n"
            f"ENGINE = MergeTree()\n"
            f"ORDER BY ({scoped_keys_sql}, `version_num`)"
        )

        hash_args = ", ".join(
            f"ifNull(toString(`{attr}`), '<NULL>')" for attr in config.tracked_attributes
        )
        hash_expr = f"lower(hex(SHA256(concatWithSeparator('|', {hash_args}))))"

        # 1. typed + filtered
        # 2. daily_dedup: one logical row per (organisation_id, business_key, processing_date)
        # 3. distinct_snaps: SHA256 hash over tracked_attributes
        # 4. change_flagged: lagInFrame suppresses consecutive no-op snapshots
        # 5. scd2: version_num, valid_from, valid_to, is_current
        insert_history_sql = f"""
INSERT INTO {history_table} ({base_cols_csv}, `record_hash`, `version_num`, `valid_from`, `valid_to`, `is_current`)
WITH
    typed AS (
        SELECT
            {select_exprs}
        FROM {source_table}
    ),
    filtered AS (
        SELECT *
        FROM typed{where_clause}
    ),
    daily_dedup AS (
        SELECT
            {base_cols_csv},
            row_number() OVER (
                PARTITION BY {scoped_keys_sql}, `processing_date`
                ORDER BY {_format_order_desc(config.version_columns)}
            ) AS _day_rn
        FROM filtered
    ),
    distinct_snaps AS (
        SELECT
            {base_cols_csv},
            {hash_expr} AS `record_hash`
        FROM daily_dedup
        WHERE _day_rn = 1
    ),
    change_flagged AS (
        SELECT
            {base_cols_csv},
            `record_hash`,
            lagInFrame(`record_hash`, 1, '') OVER (
                PARTITION BY {scoped_keys_sql}
                ORDER BY `processing_date` ASC, {_format_order_asc(config.version_columns)}
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS _prev_hash
        FROM distinct_snaps
    ),
    changed_only AS (
        SELECT
            {base_cols_csv},
            `record_hash`
        FROM change_flagged
        WHERE `record_hash` != _prev_hash
    ),
    scd2 AS (
        SELECT
            {base_cols_csv},
            `record_hash`,
            toUInt32(row_number() OVER (
                PARTITION BY {scoped_keys_sql}
                ORDER BY `processing_date` ASC, {_format_order_asc(config.version_columns)}
            )) AS `version_num`,
            `{primary_version_col}` AS `valid_from`,
            leadInFrame(`{primary_version_col}`, 1, {OPEN_ENDED_VALID_TO}) OVER (
                PARTITION BY {scoped_keys_sql}
                ORDER BY `processing_date` ASC, {_format_order_asc(config.version_columns)}
                ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
            ) AS `valid_to`
        FROM changed_only
    )
SELECT
    {base_cols_csv},
    `record_hash`,
    `version_num`,
    `valid_from`,
    `valid_to`,
    toUInt8(if(`valid_to` = {OPEN_ENDED_VALID_TO}, 1, 0)) AS `is_current`
FROM scd2
""".strip()

        current_col_defs = ",\n    ".join(
            [
                *base_col_defs,
                "`record_hash` String",
                "`version_num` UInt32",
                "`valid_from` DateTime",
                "`_silver_loaded_at` DateTime DEFAULT now()",
            ]
        )
        create_current_sql = (
            f"CREATE TABLE IF NOT EXISTS {current_table} (\n"
            f"    {current_col_defs}\n"
            f")\n"
            f"ENGINE = ReplacingMergeTree(`{primary_version_col}`)\n"
            f"ORDER BY ({order_by_sql})"
        )
        insert_current_sql = (
            f"INSERT INTO {current_table} ({base_cols_csv}, `record_hash`, `version_num`, `valid_from`)\n"
            f"SELECT {base_cols_csv}, `record_hash`, `version_num`, `valid_from`\n"
            f"FROM {history_table}\n"
            f"WHERE `is_current` = 1"
        )

        return SilverDDL(
            table_name=config.table_name,
            mode=config.mode,
            create_history_sql=create_history_sql,
            insert_history_sql=insert_history_sql,
            create_current_sql=create_current_sql,
            insert_current_sql=insert_current_sql,
            fk_check_queries=fk_queries,
        )

    # dedup_current mode (latest deduplicated state per scoped business key)
    current_col_defs = ",\n    ".join(
        [*base_col_defs, "`_silver_loaded_at` DateTime DEFAULT now()"]
    )
    create_current_sql = (
        f"CREATE TABLE IF NOT EXISTS {current_table} (\n"
        f"    {current_col_defs}\n"
        f")\n"
        f"ENGINE = ReplacingMergeTree(`{primary_version_col}`)\n"
        f"ORDER BY ({order_by_sql})"
    )
    insert_current_sql = f"""
INSERT INTO {current_table} ({base_cols_csv})
WITH
    typed AS (
        SELECT
            {select_exprs}
        FROM {source_table}
    ),
    filtered AS (
        SELECT *
        FROM typed{where_clause}
    ),
    ranked AS (
        SELECT
            {base_cols_csv},
            row_number() OVER (
                PARTITION BY {scoped_keys_sql}
                ORDER BY {_format_order_desc(config.version_columns)}
            ) AS _rn
        FROM filtered
    )
SELECT {base_cols_csv}
FROM ranked
WHERE _rn = 1
""".strip()

    return SilverDDL(
        table_name=config.table_name,
        mode=config.mode,
        create_history_sql=None,
        insert_history_sql=None,
        create_current_sql=create_current_sql,
        insert_current_sql=insert_current_sql,
        fk_check_queries=fk_queries,
    )


def apply_silver_config(
    config: SilverConfig,
    ch_client: ClickHouseClient,
    settings: PlatformSettings,
    strict_fk: bool = True,
) -> dict[str, object]:
    """Execute idempotent Silver table creation, transformation load, and tenant FK checks."""
    ddl = build_silver_ddl(config, settings)
    silver_db = settings.clickhouse.silver_db
    current_table = f"{silver_db}.{config.table_name}_current"
    history_table = f"{silver_db}.{config.table_name}_history"

    history_rows = 0
    if ddl.create_history_sql and ddl.insert_history_sql:
        ch_client.execute(ddl.create_history_sql)
        ch_client.execute(f"TRUNCATE TABLE {history_table}")
        ch_client.execute(ddl.insert_history_sql)
        history_rows = int(ch_client.query_scalar(f"SELECT count() FROM {history_table}") or 0)

    ch_client.execute(ddl.create_current_sql)
    ch_client.execute(f"TRUNCATE TABLE {current_table}")
    ch_client.execute(ddl.insert_current_sql)
    current_rows = int(ch_client.query_scalar(f"SELECT count() FROM {current_table}") or 0)

    scoped_key_csv = ", ".join(f"`{k}`" for k in config.scoped_business_keys)
    duplicate_keys = int(
        ch_client.query_scalar(
            f"SELECT count() FROM ("
            f"  SELECT {scoped_key_csv}, count() AS cnt "
            f"  FROM {current_table} "
            f"  GROUP BY {scoped_key_csv} HAVING cnt > 1"
            f")"
        )
        or 0
    )
    if duplicate_keys > 0:
        raise ValueError(
            f"Scoped business-key uniqueness violation on {current_table}: "
            f"{duplicate_keys} duplicate key group(s) detected."
        )

    fk_orphans: dict[str, int] = {}
    for label, fk_sql in ddl.fk_check_queries.items():
        orphans = int(ch_client.query_scalar(fk_sql) or 0)
        fk_orphans[label] = orphans
        if strict_fk and orphans > 0:
            raise ValueError(
                f"Referential integrity violation on {label}: {orphans} orphan rows detected."
            )

    logger.info(
        "Silver table materialized",
        extra={
            "structured": {
                "layer": "silver",
                "table": config.table_name,
                "mode": config.mode,
                "history_rows": history_rows,
                "current_rows": current_rows,
                "duplicate_keys": duplicate_keys,
                "fk_orphans": fk_orphans,
            }
        },
    )
    return {
        "table": config.table_name,
        "mode": config.mode,
        "history_rows": history_rows,
        "current_rows": current_rows,
        "duplicate_keys": duplicate_keys,
        "fk_orphans": fk_orphans,
    }
