"""Unit tests for Bronze, Silver, and Gold YAML config loading and topological sorting."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from src.common.exceptions import ConfigurationError
from src.config_engine.loader import (
    load_all_bronze_configs,
    load_all_gold_configs,
    load_all_silver_configs,
    load_bronze_config,
    load_silver_config,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"


@pytest.mark.unit
def test_all_11_bronze_configs_valid() -> None:
    configs = load_all_bronze_configs(CONFIG_DIR)
    assert len(configs) == 11
    for cfg in configs:
        assert cfg.source_format == "ORC"
        assert cfg.path_prefix == f"source/{cfg.table_name}"
        assert {"organisation_id", "processing_date"}.issubset({p.name for p in cfg.partition_columns})


@pytest.mark.unit
def test_all_11_silver_configs_topologically_ordered() -> None:
    bronze_names = {c.table_name for c in load_all_bronze_configs(CONFIG_DIR)}
    silver_configs = load_all_silver_configs(CONFIG_DIR)
    assert len(silver_configs) == 11

    seen: set[str] = set()
    for cfg in silver_configs:
        assert cfg.source_bronze_table in bronze_names
        assert cfg.order_by[0] == "organisation_id"
        assert cfg.scoped_business_keys[0] == "organisation_id"
        for dep in set(cfg.depends_on) | {r.parent_table for r in cfg.parent_relationships}:
            assert dep in seen, f"Parent '{dep}' must precede child '{cfg.table_name}'"
        seen.add(cfg.table_name)


@pytest.mark.unit
def test_all_6_gold_configs_cover_all_four_clickhouse_engines() -> None:
    gold_configs = load_all_gold_configs(CONFIG_DIR)
    assert len(gold_configs) == 6
    engines = {cfg.engine.type for cfg in gold_configs}
    assert engines == {
        "SummingMergeTree",
        "ReplacingMergeTree",
        "AggregatingMergeTree",
        "MergeTree",
    }
    for cfg in gold_configs:
        assert len(cfg.engine.rationale.strip()) >= 20


@pytest.mark.unit
def test_invalid_bronze_and_silver_configs_raise_clear_errors(tmp_path: Path) -> None:
    bad_bronze = tmp_path / "bad_bronze.yaml"
    bad_bronze.write_text(
        yaml.safe_dump(
            {
                "layer": "bronze",
                "table_name": "bad_tbl",
                "path_prefix": "source/bad_tbl",
                "columns": [
                    {"name": "organisation_id", "type": "String"},
                    {"name": "id", "type": "String"},
                ],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError, match="overlapping"):
        load_bronze_config(bad_bronze)

    bad_silver = tmp_path / "bad_silver.yaml"
    bad_silver.write_text(
        yaml.safe_dump(
            {
                "layer": "silver",
                "table_name": "bad_silver",
                "source_bronze_table": "clients",
                "mode": "dedup_current",
                "business_keys": ["client_id"],
                "version_columns": ["updated_at"],
                "order_by": ["client_id"],
                "columns": [
                    {"name": "organisation_id", "type": "String", "expression": "organisation_id"},
                    {"name": "processing_date", "type": "Date", "expression": "processing_date"},
                    {"name": "client_id", "type": "String", "expression": "client_id"},
                    {"name": "updated_at", "type": "DateTime", "expression": "now()"},
                ],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError, match="order_by must begin with 'organisation_id'"):
        load_silver_config(bad_silver)

    broken = tmp_path / "broken.yaml"
    broken.write_text("table_name: [unclosed", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="Invalid YAML syntax"):
        load_bronze_config(broken)
