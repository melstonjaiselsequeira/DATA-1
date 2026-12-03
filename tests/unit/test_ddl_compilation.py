"""Unit tests for Bronze, Silver, and Gold DDL/SQL compilation."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.bronze.engine import build_bronze_ddl
from src.common.settings import load_settings
from src.config_engine.loader import (
    load_all_bronze_configs,
    load_all_gold_configs,
    load_all_silver_configs,
)
from src.gold.engine import build_gold_ddl
from src.silver.engine import build_silver_ddl

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"


@pytest.mark.unit
def test_bronze_ddl_reads_s3_orc_in_place_and_extracts_partitions() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    for cfg in load_all_bronze_configs(CONFIG_DIR):
        ddl = build_bronze_ddl(cfg, settings)
        assert "ENGINE = S3(" in ddl.create_raw_sql
        assert "'ORC'" in ddl.create_raw_sql
        assert f"/{cfg.bucket}/source/{cfg.table_name}/organisation_id=*/processing_date=*/*.orc" in ddl.create_raw_sql
        assert "CAST(extract(CAST(_path AS String), 'organisation_id=([^/]+)') AS String) AS `organisation_id`" in ddl.create_view_sql
        assert "CAST(toDate(CAST(extract(CAST(_path AS String), 'processing_date=([0-9]{4}-[0-9]{2}-[0-9]{2})') AS String)) AS Date) AS `processing_date`" in ddl.create_view_sql


@pytest.mark.unit
def test_silver_ddl_compiles_scd2_dedup_and_tenant_fk_checks() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    scd2_count = 0
    dedup_count = 0

    for cfg in load_all_silver_configs(CONFIG_DIR):
        ddl = build_silver_ddl(cfg, settings)
        assert "ReplacingMergeTree(" in ddl.create_current_sql
        assert "ORDER BY (`organisation_id`" in ddl.create_current_sql

        if cfg.mode == "scd2_and_current":
            scd2_count += 1
            assert ddl.create_history_sql is not None
            assert ddl.insert_history_sql is not None
            assert "PARTITION BY `organisation_id`" in ddl.insert_history_sql
            assert "SHA256" in ddl.insert_history_sql
            assert "lagInFrame(`record_hash`" in ddl.insert_history_sql
            assert "leadInFrame(" in ddl.insert_history_sql
        else:
            dedup_count += 1
            assert ddl.create_history_sql is None
            assert "PARTITION BY `organisation_id`" in ddl.insert_current_sql

        for fk_sql in ddl.fk_check_queries.values():
            assert "child.organisation_id = parent.organisation_id" in fk_sql

    assert scd2_count == 8
    assert dedup_count == 3


@pytest.mark.unit
def test_gold_ddl_compiles_all_six_wealth_models_and_engines() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    ddls = {cfg.table_name: build_gold_ddl(cfg, settings) for cfg in load_all_gold_configs(CONFIG_DIR)}

    assert "ENGINE = SummingMergeTree(" in ddls["gold_org_aum_summary"].create_table_sql
    assert "ENGINE = ReplacingMergeTree(refreshed_at)" in ddls["gold_org_account_counts"].create_table_sql
    assert "ENGINE = ReplacingMergeTree(refreshed_at)" in ddls["gold_portfolio_valuations"].create_table_sql
    assert "ENGINE = AggregatingMergeTree()" in ddls["gold_holdings_by_asset_class"].create_table_sql
    assert ddls["gold_holdings_by_asset_class"].create_view_sql is not None
    assert "uniqExactMerge(" in ddls["gold_holdings_by_asset_class"].create_view_sql
    assert "ENGINE = MergeTree()" in ddls["gold_daily_transactions"].create_table_sql
    assert "ENGINE = ReplacingMergeTree(refreshed_at)" in ddls["gold_advisor_client_metrics"].create_table_sql
