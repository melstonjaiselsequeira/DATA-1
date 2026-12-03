"""Configuration-driven DATA-1 Wealth-Management Medallion Airflow DAG.

Dynamically discovers all YAML configurations under DATA1_CONFIG_DIR and builds
TaskGroups for Bronze, parent-child wired Silver, Silver quality validation,
guarded Gold processing, and final tenant-isolation verification.
Zero table-specific processing is hardcoded in this DAG.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from airflow import DAG
from src.common.clickhouse_client import ClickHouseClient
from src.common.logging_utils import get_logger
from src.common.minio_client import MinIOClient
from src.common.runner import run_bronze_layer, run_gold_layer, run_silver_layer
from src.common.settings import load_settings
from src.config_engine.loader import (
    load_all_bronze_configs,
    load_all_gold_configs,
    load_all_silver_configs,
)
from src.gold.engine import build_gold_ddl

logger = get_logger("data1.airflow.medallion")


def _on_task_failure(context: dict[str, Any]) -> None:
    """Emit structured failure telemetry without logging raw row data."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown")
    task_id = getattr(ti, "task_id", "unknown")
    run_id = getattr(ti, "run_id", "unknown")
    exc = context.get("exception")
    logger.error(
        "Airflow task failed",
        extra={
            "event": "airflow_task_failed",
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "error_type": type(exc).__name__ if exc else "UnknownError",
        },
    )


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data1-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": _on_task_failure,
}


def _validate_configs_and_data_readiness() -> dict[str, int]:
    """Verify YAML configs, tenant isolation guards, and MinIO ORC data readiness."""
    settings = load_settings()
    bronze = load_all_bronze_configs(settings.config_dir)
    silver = load_all_silver_configs(settings.config_dir)
    gold = load_all_gold_configs(settings.config_dir)

    for gold_cfg in gold:
        build_gold_ddl(gold_cfg, settings)

    minio = MinIOClient(settings.minio)
    keys = minio.list_keys(prefix="source/")
    if len(keys) < len(bronze) * 3 * 7:
        raise ValueError(
            f"MinIO data readiness failed: expected at least {len(bronze) * 21} ORC files "
            f"under s3://{settings.minio.bronze_bucket}/source/, found {len(keys)}."
        )

    summary = {
        "bronze_tables": len(bronze),
        "silver_tables": len(silver),
        "gold_tables": len(gold),
        "minio_orc_files": len(keys),
    }
    logger.info(
        "Data readiness and Gold tenant guard pre-checks passed",
        extra={"event": "airflow_readiness_ok", **summary},
    )
    return summary


def _run_bronze_table(table_name: str) -> list[dict[str, Any]]:
    logger.info("Executing Bronze task", extra={"event": "airflow_bronze_start", "table": table_name})
    return run_bronze_layer(table_name=table_name)


def _run_silver_table(table_name: str) -> list[dict[str, Any]]:
    logger.info("Executing Silver task", extra={"event": "airflow_silver_start", "table": table_name})
    return run_silver_layer(table_name=table_name, strict_fk=True)


def _validate_silver_quality() -> dict[str, Any]:
    """Run cross-table Silver quality gates (zero duplicate keys, non-empty 3-org coverage)."""
    settings = load_settings()
    silver_cfgs = load_all_silver_configs(settings.config_dir)
    ch = ClickHouseClient(settings.clickhouse)
    try:
        silver_db = settings.clickhouse.silver_db
        checked_tables = 0
        for s_cfg in silver_cfgs:
            current_tbl = f"{silver_db}.{s_cfg.table_name}_current"
            key_cols = ", ".join(["organisation_id", *s_cfg.business_keys])
            dupes = int(
                ch.query_scalar(
                    f"SELECT count() FROM ("
                    f"  SELECT {key_cols}, count() AS cnt FROM {current_tbl} "
                    f"  GROUP BY {key_cols} HAVING cnt > 1"
                    f")"
                )
            )
            if dupes > 0:
                raise ValueError(
                    f"Silver quality gate failed: {current_tbl} has {dupes} duplicate tenant-scoped keys."
                )
            org_cnt = int(
                ch.query_scalar(f"SELECT uniqExact(organisation_id) FROM {current_tbl}")
            )
            if org_cnt != 3:
                raise ValueError(
                    f"Silver quality gate failed: {current_tbl} covers {org_cnt} orgs (expected 3)."
                )
            checked_tables += 1

        summary = {"silver_tables_validated": checked_tables, "duplicate_key_violations": 0}
        logger.info("Silver quality validation passed", extra={"event": "airflow_silver_qa_ok", **summary})
        return summary
    finally:
        ch.close()


def _run_gold_table(table_name: str) -> list[dict[str, Any]]:
    logger.info("Executing Gold task", extra={"event": "airflow_gold_start", "table": table_name})
    return run_gold_layer(table_name=table_name)


def _verify_final_tenant_isolation() -> dict[str, Any]:
    """Verify multi-tenant boundaries, collision isolation, and Silver-to-Gold AUM reconciliation."""
    settings = load_settings()
    ch = ClickHouseClient(settings.clickhouse)
    try:
        silver_db = settings.clickhouse.silver_db
        gold_db = settings.clickhouse.gold_db

        orgs = [
            r[0]
            for r in ch.query_rows(
                f"SELECT DISTINCT organisation_id FROM {silver_db}.clients_current ORDER BY 1"
            )
        ]
        if len(orgs) != 3:
            raise ValueError(f"Expected 3 organisations in Silver, found: {orgs}")

        coll_clients = [
            r[0]
            for r in ch.query_rows(
                f"SELECT organisation_id FROM {silver_db}.clients_current "
                "WHERE client_id = 'CLIENT-COLL-001' ORDER BY 1"
            )
        ]
        if coll_clients != ["org_meridian", "org_vanguardia"]:
            raise ValueError(f"Collision isolation failed on CLIENT-COLL-001: {coll_clients}")

        coll_ports = [
            r[0]
            for r in ch.query_rows(
                f"SELECT organisation_id FROM {gold_db}.gold_portfolio_valuations FINAL "
                "WHERE portfolio_id = 'PORT-COLL-001' ORDER BY 1"
            )
        ]
        if coll_ports != ["org_meridian", "org_vanguardia"]:
            raise ValueError(f"Gold collision isolation failed on PORT-COLL-001: {coll_ports}")

        silver_aum = dict(
            ch.query_rows(
                f"SELECT organisation_id, round(toFloat64(sum(market_value)), 2) "
                f"FROM {silver_db}.holdings_current GROUP BY organisation_id ORDER BY 1"
            )
        )
        gold_aum = dict(
            ch.query_rows(
                f"SELECT organisation_id, round(toFloat64(sum(total_market_value)), 2) "
                f"FROM {gold_db}.gold_org_aum_summary GROUP BY organisation_id ORDER BY 1"
            )
        )
        if silver_aum != gold_aum:
            raise ValueError(f"AUM reconciliation mismatch: silver={silver_aum} vs gold={gold_aum}")

        summary = {
            "organisations": orgs,
            "collision_clients": coll_clients,
            "collision_portfolios_gold": coll_ports,
            "reconciled_aum_by_org": gold_aum,
        }
        logger.info("Final tenant isolation & AUM verification passed", extra={"event": "airflow_final_ok"})
        return summary
    finally:
        ch.close()


settings = load_settings()
bronze_configs = load_all_bronze_configs(settings.config_dir)
silver_configs = load_all_silver_configs(settings.config_dir)
gold_configs = load_all_gold_configs(settings.config_dir)

with DAG(
    dag_id="data1_medallion_pipeline",
    description="Configuration-driven DATA-1 Wealth-Management Medallion pipeline (Bronze -> Silver -> Gold)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["data1", "wealth", "medallion", "bronze", "silver", "gold"],
) as dag:
    readiness_and_guards = PythonOperator(
        task_id="validate_configs_and_data_readiness",
        python_callable=_validate_configs_and_data_readiness,
    )

    bronze_tasks: dict[str, PythonOperator] = {}
    with TaskGroup(group_id="bronze_layer") as bronze_group:
        for b_cfg in bronze_configs:
            bronze_tasks[b_cfg.table_name] = PythonOperator(
                task_id=f"bronze_{b_cfg.table_name}",
                python_callable=_run_bronze_table,
                op_kwargs={"table_name": b_cfg.table_name},
            )

    silver_tasks: dict[str, PythonOperator] = {}
    with TaskGroup(group_id="silver_layer") as silver_group:
        for s_cfg in silver_configs:
            silver_tasks[s_cfg.table_name] = PythonOperator(
                task_id=f"silver_{s_cfg.table_name}",
                python_callable=_run_silver_table,
                op_kwargs={"table_name": s_cfg.table_name},
            )
        for s_cfg in silver_configs:
            deps = set(s_cfg.depends_on) | {rel.parent_table for rel in s_cfg.parent_relationships}
            for dep in sorted(deps):
                if dep in silver_tasks:
                    silver_tasks[dep] >> silver_tasks[s_cfg.table_name]

    silver_quality_gate = PythonOperator(
        task_id="validate_silver_quality",
        python_callable=_validate_silver_quality,
    )

    gold_tasks: dict[str, PythonOperator] = {}
    with TaskGroup(group_id="gold_layer") as gold_group:
        for g_cfg in gold_configs:
            g_task_id = (
                g_cfg.table_name
                if g_cfg.table_name.startswith("gold_")
                else f"gold_{g_cfg.table_name}"
            )
            gold_tasks[g_cfg.table_name] = PythonOperator(
                task_id=g_task_id,
                python_callable=_run_gold_table,
                op_kwargs={"table_name": g_cfg.table_name},
            )

    verify_isolation = PythonOperator(
        task_id="verify_final_tenant_isolation",
        python_callable=_verify_final_tenant_isolation,
    )

    readiness_and_guards >> bronze_group
    for s_cfg in silver_configs:
        if s_cfg.source_bronze_table in bronze_tasks:
            bronze_tasks[s_cfg.source_bronze_table] >> silver_tasks[s_cfg.table_name]

    silver_group >> silver_quality_gate >> gold_group >> verify_isolation
