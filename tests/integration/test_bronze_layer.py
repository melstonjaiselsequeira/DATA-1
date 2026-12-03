"""Phase 5 live integration tests: Bronze in-place ORC reads, schema, and partition extraction."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_generator.config import ORGANISATIONS, PROCESSING_DATES
from src.bronze.engine import verify_bronze_table
from src.common.clickhouse_client import ClickHouseClient
from src.common.settings import load_settings
from src.config_engine.loader import load_all_bronze_configs

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"


@pytest.fixture(scope="module")
def ch_client() -> ClickHouseClient:
    settings = load_settings(config_dir=CONFIG_DIR)
    client = ClickHouseClient(settings.clickhouse)
    try:
        if not client.ping():
            pytest.skip("Live ClickHouse is not reachable.")
    except Exception:  # noqa: BLE001
        pytest.skip("Live ClickHouse is not reachable.")
    yield client
    client.close()


@pytest.mark.integration
def test_bronze_all_11_tables_verify_schema_s3_engine_and_partition_columns(
    ch_client: ClickHouseClient,
) -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    configs = load_all_bronze_configs(CONFIG_DIR)
    assert len(configs) == 11

    total_rows = 0
    for cfg in configs:
        info = verify_bronze_table(cfg, ch_client, settings)
        assert info["engine"] == "S3"
        assert info["partition_mismatches"] == 0

        cnt = int(ch_client.query_scalar(f"SELECT count() FROM bronze.{cfg.table_name}") or 0)
        assert cnt > 0
        total_rows += cnt

        orgs = [
            r[0]
            for r in ch_client.query_rows(
                f"SELECT DISTINCT organisation_id FROM bronze.{cfg.table_name} ORDER BY 1"
            )
        ]
        assert orgs == sorted(ORGANISATIONS)

        dates = [
            str(r[0])
            for r in ch_client.query_rows(
                f"SELECT DISTINCT processing_date FROM bronze.{cfg.table_name} ORDER BY 1"
            )
        ]
        assert dates == list(PROCESSING_DATES)

    # Exact total matches the 4,226 rows generated in demo ORC dataset (zero dropped or copied rows)
    assert total_rows == 4226


@pytest.mark.integration
def test_bronze_preserves_raw_vendor_payloads_without_silent_mutation(
    ch_client: ClickHouseClient,
) -> None:
    # 1. Raw whitespace preserved on colliding client name
    raw_name = ch_client.query_scalar(
        "SELECT client_name FROM bronze.clients "
        "WHERE organisation_id = 'org_meridian' AND processing_date = toDate('2025-01-01') "
        "  AND client_id = 'CLIENT-COLL-001' LIMIT 1"
    )
    assert raw_name == "  Meridian Sovereign Family Office  "

    # 2. Raw lowercase/whitespace currency preserved on colliding account
    raw_curr = ch_client.query_scalar(
        "SELECT currency FROM bronze.accounts "
        "WHERE organisation_id = 'org_meridian' AND processing_date = toDate('2025-01-01') "
        "  AND account_id = 'ACCT-COLL-001' LIMIT 1"
    )
    assert raw_curr == " usd "

    # 3. Designated malformed blank-key transaction rows (3 total, 1 per org) preserved untouched
    bad_txns = int(
        ch_client.query_scalar("SELECT count() FROM bronze.transactions WHERE transaction_id = ''") or 0
    )
    assert bad_txns == 3

    # 4. Optional NULLs preserved verbatim in Bronze
    null_sec = int(
        ch_client.query_scalar("SELECT count() FROM bronze.transactions WHERE security_id IS NULL") or 0
    )
    null_comm = int(
        ch_client.query_scalar("SELECT count() FROM bronze.trades WHERE commission IS NULL") or 0
    )
    assert null_sec == 82
    assert null_comm == 32
