"""Full End-to-End Live Medallion Integration Tests (MinIO -> Bronze -> Silver -> Gold)."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_generator.config import (
    COLLISION_ACCOUNT_ID,
    COLLISION_CLIENT_ID,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
    ORGANISATIONS,
    PROCESSING_DATES,
)
from src.common.clickhouse_client import ClickHouseClient
from src.common.runner import run_full_medallion
from src.common.settings import load_settings
from src.config_engine.loader import (
    load_all_bronze_configs,
    load_all_gold_configs,
    load_all_silver_configs,
)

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


@pytest.mark.e2e
@pytest.mark.integration
def test_bronze_11_tables_read_orc_in_place_and_extract_partitions(
    ch_client: ClickHouseClient,
) -> None:
    bronze_configs = load_all_bronze_configs(CONFIG_DIR)
    assert len(bronze_configs) == 11

    for cfg in bronze_configs:
        engine = ch_client.query_scalar(
            f"SELECT engine FROM system.tables WHERE database = 'bronze' AND name = '{cfg.table_name}_raw'"
        )
        assert engine == "S3"

        row_count = int(ch_client.query_scalar(f"SELECT count() FROM bronze.{cfg.table_name}") or 0)
        assert row_count > 0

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

        # Every row's extracted partition columns must match its _source_path
        mismatches = int(
            ch_client.query_scalar(
                f"SELECT count() FROM bronze.{cfg.table_name} "
                "WHERE position(_source_path, concat('organisation_id=', organisation_id)) = 0 "
                "   OR position(_source_path, concat('processing_date=', toString(processing_date))) = 0"
            )
            or 0
        )
        assert mismatches == 0

    # Raw malformed blank-key transaction rows (1 per org = 3) are preserved verbatim in Bronze
    raw_bad = int(
        ch_client.query_scalar("SELECT count() FROM bronze.transactions WHERE transaction_id = ''") or 0
    )
    assert raw_bad == 3


@pytest.mark.e2e
@pytest.mark.integration
def test_silver_dedup_scd2_history_and_fk_integrity(ch_client: ClickHouseClient) -> None:
    silver_configs = load_all_silver_configs(CONFIG_DIR)
    assert len(silver_configs) == 11

    for cfg in silver_configs:
        key_expr = ", ".join(f"`{k}`" for k in cfg.scoped_business_keys)
        dupes = int(
            ch_client.query_scalar(
                f"SELECT count() FROM ("
                f"  SELECT {key_expr}, count() AS cnt "
                f"  FROM silver.{cfg.table_name}_current "
                f"  GROUP BY {key_expr} HAVING cnt > 1"
                f")"
            )
            or 0
        )
        assert dupes == 0, f"Duplicate scoped business keys in silver.{cfg.table_name}_current"

        for rel in cfg.parent_relationships:
            null_guard = f"WHERE c.`{rel.local_key}` IS NOT NULL" if rel.nullable else ""
            orphans = int(
                ch_client.query_scalar(
                    f"SELECT count() FROM ("
                    f"  SELECT organisation_id, `{rel.local_key}` "
                    f"  FROM silver.{cfg.table_name}_current AS c {null_guard}"
                    f") AS child "
                    f"LEFT ANTI JOIN silver.{rel.parent_table}_current AS parent "
                    f"  ON child.organisation_id = parent.organisation_id "
                    f" AND child.`{rel.local_key}` = parent.`{rel.parent_key}`"
                )
                or 0
            )
            assert orphans == 0, f"Orphans in {cfg.table_name}.{rel.local_key}->{rel.parent_table}"

    # Malformed blank transaction rows are filtered out in Silver
    assert (
        int(ch_client.query_scalar("SELECT count() FROM silver.transactions_current WHERE transaction_id = ''") or 0)
        == 0
    )

    # SCD2 accuracy: CLIENT-COLL-001 has exact 2 versions per org (Day 1 + Day 4; Days 5-7 suppressed!)
    mer_hist = ch_client.query_dicts(
        "SELECT version_num, risk_profile, valid_from, valid_to, is_current "
        "FROM silver.clients_history "
        f"WHERE organisation_id = 'org_meridian' AND client_id = '{COLLISION_CLIENT_ID}' "
        "ORDER BY version_num"
    )
    assert len(mer_hist) == 2
    assert [r["risk_profile"] for r in mer_hist] == ["balanced", "growth"]
    assert [r["is_current"] for r in mer_hist] == [0, 1]
    assert mer_hist[0]["valid_to"] == mer_hist[1]["valid_from"]

    # SCD2 3-step lifecycle on collision trade in org_meridian (executed -> allocated -> settled)
    trd_hist = ch_client.query_dicts(
        "SELECT version_num, status, is_current "
        "FROM silver.trades_history "
        f"WHERE organisation_id = 'org_meridian' AND trade_id = '{COLLISION_TRADE_ID}' "
        "ORDER BY version_num"
    )
    assert [r["status"] for r in trd_hist] == ["executed", "allocated", "settled"]
    assert [r["is_current"] for r in trd_hist] == [0, 0, 1]


@pytest.mark.e2e
@pytest.mark.integration
def test_cross_organisation_collisions_isolated_in_silver_and_gold(
    ch_client: ClickHouseClient,
) -> None:
    coll_clients = ch_client.query_dicts(
        "SELECT organisation_id, client_name, client_segment, risk_profile, country_code "
        "FROM silver.clients_current "
        f"WHERE client_id = '{COLLISION_CLIENT_ID}' ORDER BY organisation_id"
    )
    assert len(coll_clients) == 2
    assert coll_clients[0]["organisation_id"] == "org_meridian"
    assert coll_clients[0]["client_name"] == "Meridian Sovereign Family Office"
    assert coll_clients[0]["risk_profile"] == "growth"
    assert coll_clients[0]["country_code"] == "US"
    assert coll_clients[1]["organisation_id"] == "org_vanguardia"
    assert coll_clients[1]["client_name"] == "Vanguardia Alpine Holdings AG"
    assert coll_clients[1]["risk_profile"] == "balanced"
    assert coll_clients[1]["country_code"] == "DE"

    for tbl, col, key in [
        ("accounts_current", "account_id", COLLISION_ACCOUNT_ID),
        ("portfolios_current", "portfolio_id", COLLISION_PORTFOLIO_ID),
        ("trades_current", "trade_id", COLLISION_TRADE_ID),
    ]:
        orgs = [
            r[0]
            for r in ch_client.query_rows(
                f"SELECT organisation_id FROM silver.{tbl} WHERE {col} = '{key}' ORDER BY 1"
            )
        ]
        assert orgs == ["org_meridian", "org_vanguardia"]

    # Gold portfolio valuation keeps PORT-COLL-001 completely isolated across both tenants
    gold_ports = ch_client.query_dicts(
        "SELECT organisation_id, portfolio_name, client_name, currency, toFloat64(latest_holdings_value) AS mv "
        "FROM gold.gold_portfolio_valuations FINAL "
        f"WHERE portfolio_id = '{COLLISION_PORTFOLIO_ID}' ORDER BY organisation_id"
    )
    assert len(gold_ports) == 2
    assert gold_ports[0]["organisation_id"] == "org_meridian"
    assert gold_ports[0]["currency"] == "USD"
    assert gold_ports[1]["organisation_id"] == "org_vanguardia"
    assert gold_ports[1]["currency"] == "EUR"
    assert gold_ports[0]["client_name"] != gold_ports[1]["client_name"]


@pytest.mark.e2e
@pytest.mark.integration
def test_gold_engines_and_silver_reconciliation(ch_client: ClickHouseClient) -> None:
    gold_configs = load_all_gold_configs(CONFIG_DIR)
    for cfg in gold_configs:
        engine = ch_client.query_scalar(
            f"SELECT engine FROM system.tables WHERE database = 'gold' AND name = '{cfg.table_name}'"
        )
        assert engine == cfg.engine.type

    # Reconcile Gold AUM vs Silver holdings_current per organisation
    silver_aum = dict(
        ch_client.query_rows(
            "SELECT organisation_id, round(toFloat64(sum(market_value)), 2) "
            "FROM silver.holdings_current GROUP BY organisation_id ORDER BY 1"
        )
    )
    gold_aum = dict(
        ch_client.query_rows(
            "SELECT organisation_id, round(toFloat64(sum(total_market_value)), 2) "
            "FROM gold.gold_org_aum_summary GROUP BY organisation_id ORDER BY 1"
        )
    )
    gold_asset_class_aum = dict(
        ch_client.query_rows(
            "SELECT organisation_id, round(sum(total_market_value), 2) "
            "FROM gold.gold_holdings_by_asset_class_v GROUP BY organisation_id ORDER BY 1"
        )
    )
    assert gold_aum == silver_aum
    assert set(gold_aum.keys()) == set(ORGANISATIONS)
    for org in ORGANISATIONS:
        assert abs(gold_asset_class_aum[org] - silver_aum[org]) < 0.05

    # Reconcile Gold daily transactions vs Silver transactions_current per organisation
    silver_txns = dict(
        ch_client.query_rows(
            "SELECT organisation_id, round(toFloat64(sum(amount)), 2) "
            "FROM silver.transactions_current GROUP BY organisation_id ORDER BY 1"
        )
    )
    gold_txns = dict(
        ch_client.query_rows(
            "SELECT organisation_id, round(toFloat64(sum(total_amount)), 2) "
            "FROM gold.gold_daily_transactions GROUP BY organisation_id ORDER BY 1"
        )
    )
    assert gold_txns == silver_txns


@pytest.mark.e2e
@pytest.mark.integration
def test_full_medallion_rerun_is_idempotent(ch_client: ClickHouseClient) -> None:
    before = (
        int(ch_client.query_scalar("SELECT count() FROM silver.clients_history") or 0),
        int(ch_client.query_scalar("SELECT count() FROM silver.holdings_current") or 0),
        int(ch_client.query_scalar("SELECT count() FROM gold.gold_org_aum_summary") or 0),
    )
    run_full_medallion(config_dir=CONFIG_DIR, strict_fk=True)
    after = (
        int(ch_client.query_scalar("SELECT count() FROM silver.clients_history") or 0),
        int(ch_client.query_scalar("SELECT count() FROM silver.holdings_current") or 0),
        int(ch_client.query_scalar("SELECT count() FROM gold.gold_org_aum_summary") or 0),
    )
    assert after == before
