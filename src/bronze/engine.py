"""Bronze layer engine: registers in-place ClickHouse S3 external ORC tables and partition views.

Raw ORC files remain untouched in MinIO. For each Bronze YAML config:
  1. `<bronze_db>.<table>_raw` (`ENGINE = S3(..., 'ORC')`) queries MinIO ORC files in-place.
  2. `<bronze_db>.<table>` (`VIEW`) exposes raw payload columns alongside
     `organisation_id` and `processing_date` extracted from `CAST(_path AS String)`.
"""

from __future__ import annotations

from dataclasses import dataclass

from src.common.clickhouse_client import ClickHouseClient
from src.common.logging_utils import get_logger
from src.common.settings import PlatformSettings
from src.config_engine.models import BronzeConfig

logger = get_logger(__name__)


@dataclass(frozen=True)
class BronzeDDL:
    table_name: str
    drop_raw_sql: str
    create_raw_sql: str
    create_view_sql: str


def _clickhouse_col_type(col_type: str, nullable: bool) -> str:
    if not nullable or col_type.startswith("Nullable("):
        return col_type
    return f"Nullable({col_type})"


def _partition_expression(col_type: str, path_regex: str) -> str:
    escaped_regex = path_regex.replace("\\", "\\\\").replace("'", "\\'")
    # ClickHouse S3 virtual `_path` is LowCardinality(String); unwrap via CAST(... AS String)
    # so downstream Date/Int casts produce standard types rather than LowCardinality(Date).
    extracted = f"CAST(extract(CAST(_path AS String), '{escaped_regex}') AS String)"
    normalized = col_type.strip()
    if normalized == "Date":
        return f"CAST(toDate({extracted}) AS Date)"
    if normalized == "DateTime":
        return f"CAST(parseDateTimeBestEffort({extracted}) AS DateTime)"
    if normalized in {"Int32", "Int64", "UInt32", "UInt64"}:
        return f"CAST(to{normalized}({extracted}) AS {normalized})"
    return extracted


def build_bronze_ddl(config: BronzeConfig, settings: PlatformSettings) -> BronzeDDL:
    """Compile a BronzeConfig into idempotent ClickHouse S3 table and partition view DDL."""
    db = settings.clickhouse.bronze_db
    raw_table = f"{db}.{config.table_name}_raw"
    view_name = f"{db}.{config.table_name}"

    col_defs = ",\n    ".join(
        f"`{c.name}` {_clickhouse_col_type(c.type, c.nullable)}" for c in config.columns
    )

    s3_endpoint = settings.minio.internal_endpoint.rstrip("/")
    s3_url = (
        f"{s3_endpoint}/{config.bucket}/"
        f"{config.path_prefix.strip('/')}/{config.file_glob.lstrip('/')}"
    )
    access_key = settings.minio.access_key.replace("'", "\\'")
    secret_key = settings.minio.secret_key.replace("'", "\\'")

    drop_raw_sql = f"DROP TABLE IF EXISTS {raw_table}"
    create_raw_sql = (
        f"CREATE TABLE {raw_table} (\n"
        f"    {col_defs}\n"
        f")\n"
        f"ENGINE = S3(\n"
        f"    '{s3_url}',\n"
        f"    '{access_key}',\n"
        f"    '{secret_key}',\n"
        f"    '{config.source_format}'\n"
        f")\n"
        f"SETTINGS input_format_orc_allow_missing_columns = 1"
    )

    partition_selects = [
        f"{_partition_expression(p.type, p.path_regex)} AS `{p.name}`"
        for p in config.partition_columns
    ]
    raw_selects = [f"`{c.name}`" for c in config.columns]
    all_selects = ",\n    ".join(
        [*partition_selects, "CAST(_path AS String) AS `_source_path`", *raw_selects]
    )

    create_view_sql = (
        f"CREATE OR REPLACE VIEW {view_name} AS\n"
        f"SELECT\n"
        f"    {all_selects}\n"
        f"FROM {raw_table}"
    )

    return BronzeDDL(
        table_name=config.table_name,
        drop_raw_sql=drop_raw_sql,
        create_raw_sql=create_raw_sql,
        create_view_sql=create_view_sql,
    )


def verify_bronze_table(
    config: BronzeConfig,
    ch_client: ClickHouseClient,
    settings: PlatformSettings,
) -> dict[str, int | str]:
    """Validate ClickHouse Bronze view schema, S3 engine, and partition extraction accuracy."""
    db = settings.clickhouse.bronze_db
    raw_name = f"{config.table_name}_raw"
    view_name = config.table_name

    engine = ch_client.query_scalar(
        f"SELECT engine FROM system.tables WHERE database = '{db}' AND name = '{raw_name}'"
    )
    if engine != "S3":
        raise ValueError(
            f"Bronze raw table {db}.{raw_name} must use ENGINE = S3 (found '{engine}')."
        )

    actual_cols = dict(
        ch_client.query_rows(
            f"SELECT name, type FROM system.columns WHERE database = '{db}' AND table = '{view_name}'"
        )
    )
    expected_cols: dict[str, str] = {
        **{p.name: p.type for p in config.partition_columns},
        "_source_path": "String",
        **{c.name: _clickhouse_col_type(c.type, c.nullable) for c in config.columns},
    }
    for col_name, expected_type in expected_cols.items():
        if actual_cols.get(col_name) != expected_type:
            raise ValueError(
                f"Schema mismatch on {db}.{view_name}.{col_name}: "
                f"expected '{expected_type}', got '{actual_cols.get(col_name)}'."
            )

    mismatches = int(
        ch_client.query_scalar(
            f"SELECT count() FROM {db}.{view_name} "
            "WHERE organisation_id = '' "
            "   OR processing_date <= toDate('1970-01-01') "
            "   OR position(_source_path, concat('organisation_id=', organisation_id)) = 0 "
            "   OR position(_source_path, concat('processing_date=', toString(processing_date))) = 0"
        )
        or 0
    )
    if mismatches > 0:
        raise ValueError(
            f"Partition extraction mismatch on {db}.{view_name}: {mismatches} invalid row(s)."
        )

    return {
        "table": view_name,
        "engine": str(engine),
        "columns_verified": len(expected_cols),
        "partition_mismatches": mismatches,
    }


def apply_bronze_config(
    config: BronzeConfig,
    ch_client: ClickHouseClient,
    settings: PlatformSettings,
) -> dict[str, int | str]:
    """Create or refresh a Bronze external S3 table + view and verify schema & partition metrics."""
    ddl = build_bronze_ddl(config, settings)
    ch_client.execute(ddl.drop_raw_sql)
    ch_client.execute(ddl.create_raw_sql)
    ch_client.execute(ddl.create_view_sql)

    verification = verify_bronze_table(config, ch_client, settings)

    db = settings.clickhouse.bronze_db
    row_count = int(ch_client.query_scalar(f"SELECT count() FROM {db}.{config.table_name}") or 0)
    org_count = int(
        ch_client.query_scalar(
            f"SELECT uniqExact(organisation_id) FROM {db}.{config.table_name}"
        )
        or 0
    )
    date_count = int(
        ch_client.query_scalar(
            f"SELECT uniqExact(processing_date) FROM {db}.{config.table_name}"
        )
        or 0
    )

    logger.info(
        "Bronze external table registered and verified",
        extra={
            "structured": {
                "layer": "bronze",
                "table": config.table_name,
                "row_count": row_count,
                "organisations": org_count,
                "processing_dates": date_count,
                "columns_verified": verification["columns_verified"],
                "partition_mismatches": verification["partition_mismatches"],
            }
        },
    )
    return {
        "table": config.table_name,
        "row_count": row_count,
        "organisations": org_count,
        "processing_dates": date_count,
        "columns_verified": verification["columns_verified"],
        "partition_mismatches": verification["partition_mismatches"],
    }
