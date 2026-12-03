"""Unified Medallion layer orchestration helpers shared by CLI and Airflow DAGs."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.bronze.engine import apply_bronze_config
from src.common.clickhouse_client import ClickHouseClient
from src.common.settings import PlatformSettings, load_settings
from src.config_engine.loader import (
    load_all_bronze_configs,
    load_all_gold_configs,
    load_all_silver_configs,
)
from src.gold.engine import apply_gold_config
from src.silver.engine import apply_silver_config


def _select_by_name(items: list[Any], table_name: str | None) -> list[Any]:
    if table_name is None:
        return items
    matched = [item for item in items if item.table_name == table_name]
    if not matched:
        available = [item.table_name for item in items]
        raise ValueError(f"Unknown table '{table_name}'. Available: {available}")
    return matched


def run_bronze_layer(
    settings: PlatformSettings | None = None,
    table_name: str | None = None,
) -> list[dict[str, Any]]:
    cfg_settings = settings or load_settings()
    configs = _select_by_name(load_all_bronze_configs(cfg_settings.config_dir), table_name)
    ch = ClickHouseClient(cfg_settings.clickhouse)
    try:
        ch.ensure_databases()
        return [apply_bronze_config(cfg, ch, cfg_settings) for cfg in configs]
    finally:
        ch.close()


def run_silver_layer(
    settings: PlatformSettings | None = None,
    table_name: str | None = None,
    strict_fk: bool = True,
) -> list[dict[str, Any]]:
    cfg_settings = settings or load_settings()
    configs = _select_by_name(load_all_silver_configs(cfg_settings.config_dir), table_name)
    ch = ClickHouseClient(cfg_settings.clickhouse)
    try:
        ch.ensure_databases()
        return [
            apply_silver_config(cfg, ch, cfg_settings, strict_fk=strict_fk)
            for cfg in configs
        ]
    finally:
        ch.close()


def run_gold_layer(
    settings: PlatformSettings | None = None,
    table_name: str | None = None,
) -> list[dict[str, Any]]:
    cfg_settings = settings or load_settings()
    configs = _select_by_name(load_all_gold_configs(cfg_settings.config_dir), table_name)
    ch = ClickHouseClient(cfg_settings.clickhouse)
    try:
        ch.ensure_databases()
        return [apply_gold_config(cfg, ch, cfg_settings) for cfg in configs]
    finally:
        ch.close()


def run_full_medallion(
    config_dir: Path | None = None,
    strict_fk: bool = True,
) -> dict[str, list[dict[str, Any]]]:
    settings = load_settings(config_dir=config_dir)
    bronze_results = run_bronze_layer(settings=settings)
    silver_results = run_silver_layer(settings=settings, strict_fk=strict_fk)
    gold_results = run_gold_layer(settings=settings)
    return {
        "bronze": bronze_results,
        "silver": silver_results,
        "gold": gold_results,
    }
