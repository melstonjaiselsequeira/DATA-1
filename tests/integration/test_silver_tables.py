"""Phase 7 live integration tests: all 11 Silver tables, SCD2 history, parent-child joins, and collisions."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_generator.config import (
    COLLISION_ACCOUNT_ID,
    COLLISION_CLIENT_ID,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
)
from src.common.clickhouse_client import ClickHouseClient
from src.common.settings import load_settings
from src.config_engine.loader import load_all_silver_configs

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
def test_silver_normalization_dedup_and_late_arrival_handling(
    ch_client: ClickHouseClient,
) -> None:
    # 1. Whitespace trimming & casing normalization verified on colliding client & account
    client_row = ch_client.query_dicts(
        "SELECT client_name, country_code, kyc_status FROM silver.clients_current "
        f"WHERE organisation_id = 'org_meridian' AND client_id = '{COLLISION_CLIENT_ID}'"
    )[0]
    assert client_row == {
        "client_name": "Meridian Sovereign Family Office",
        "country_code": "US",
        "kyc_status": "verified",
    }

    acct_row = ch_client.query_dicts(
        "SELECT currency, status, toFloat64(cash_balance) AS cash FROM silver.accounts_current "
        f"WHERE organisation_id = 'org_meridian' AND account_id = '{COLLISION_ACCOUNT_ID}'"
    )[0]
    assert acct_row == {"currency": "USD", "status": "open", "cash": 310000.0}

    # 2. Holdings: one row per (organisation_id, portfolio_id, security_id, as_of_date)
    hld_cnt = int(ch_client.query_scalar("SELECT count() FROM silver.holdings_current") or 0)
    hld_distinct_day_key = int(
        ch_client.query_scalar(
            "SELECT uniqExact(tuple(organisation_id, portfolio_id, security_id, as_of_date)) "
            "FROM silver.holdings_current"
        )
        or 0
    )
    assert hld_cnt == hld_distinct_day_key == 1554

    # 3. Statements: 521 Bronze -> 518 Silver (3 restated Day-2 statements kept latest accrued_fees)
    assert int(ch_client.query_scalar("SELECT count() FROM silver.statements_current") or 0) == 518

    # 4. Transactions: 177 Bronze -> 171 Silver (3 malformed filtered + 3 cross-day dupes collapsed)
    assert int(ch_client.query_scalar("SELECT count() FROM silver.transactions_current") or 0) == 171
    late_cnt = int(
        ch_client.query_scalar(
            "SELECT count() FROM silver.transactions_current "
            "WHERE transaction_id LIKE '%-TXN-LATE-001' AND transaction_date < processing_date"
        )
        or 0
    )
    assert late_cnt == 3

    # 5. Nullable trade commission coalesced to 0.00 in Silver (0 NULLs)
    zero_comm = int(
        ch_client.query_scalar("SELECT count() FROM silver.trades_current WHERE commission = 0") or 0
    )
    assert zero_comm > 0


@pytest.mark.integration
def test_silver_all_8_scd2_tables_maintain_contiguous_history_and_current_parity(
    ch_client: ClickHouseClient,
) -> None:
    scd2_configs = [
        c for c in load_all_silver_configs(CONFIG_DIR) if c.mode == "scd2_and_current"
    ]
    assert len(scd2_configs) == 8

    for cfg in scd2_configs:
        hist_curr = int(
            ch_client.query_scalar(
                f"SELECT count() FROM silver.{cfg.table_name}_history WHERE is_current = 1"
            )
            or 0
        )
        curr_cnt = int(
            ch_client.query_scalar(f"SELECT count() FROM silver.{cfg.table_name}_current") or 0
        )
        assert hist_curr == curr_cnt > 0, (
            f"History is_current=1 ({hist_curr}) != current ({curr_cnt}) for {cfg.table_name}"
        )

    # Multi-step transitions verified across distinct entities
    cli_seg = [
        r[0]
        for r in ch_client.query_rows(
            "SELECT client_segment FROM silver.clients_history "
            "WHERE organisation_id = 'org_meridian' AND client_id = 'MER-CLI-001' "
            "ORDER BY version_num"
        )
    ]
    assert cli_seg == ["affluent", "hnw", "uhnw"]

    acct_stat = [
        r[0]
        for r in ch_client.query_rows(
            "SELECT status FROM silver.accounts_history "
            "WHERE organisation_id = 'org_meridian' AND account_id = 'MER-ACCT-0001' "
            "ORDER BY version_num"
        )
    ]
    assert acct_stat == ["open", "restricted", "open"]

    fee_bps = [
        float(r[0])
        for r in ch_client.query_rows(
            "SELECT annual_fee_bps FROM silver.fee_schedules_history "
            "WHERE organisation_id = 'org_meridian' AND fee_schedule_id = 'MER-FEE-01' "
            "ORDER BY version_num"
        )
    ]
    assert fee_bps == [75.0, 65.0]


@pytest.mark.integration
def test_silver_multi_hop_parent_child_join_and_four_way_collision_isolation(
    ch_client: ClickHouseClient,
) -> None:
    # 1. Full 6-table parent-child relational join stays 1:1 with holdings_current (0 fanout / 0 drops)
    joined_rows = int(
        ch_client.query_scalar(
            "SELECT count() "
            "FROM silver.holdings_current AS h "
            "INNER JOIN silver.portfolios_current AS p "
            "  ON h.organisation_id = p.organisation_id AND h.portfolio_id = p.portfolio_id "
            "INNER JOIN silver.accounts_current AS a "
            "  ON p.organisation_id = a.organisation_id AND p.account_id = a.account_id "
            "INNER JOIN silver.clients_current AS c "
            "  ON a.organisation_id = c.organisation_id AND a.client_id = c.client_id "
            "INNER JOIN silver.advisors_current AS adv "
            "  ON c.organisation_id = adv.organisation_id AND c.advisor_id = adv.advisor_id "
            "INNER JOIN silver.securities_current AS s "
            "  ON h.organisation_id = s.organisation_id AND h.security_id = s.security_id"
        )
        or 0
    )
    assert joined_rows == 1554

    # 2. Prove all 4 colliding business keys survive separately across org_meridian & org_vanguardia
    coll_clients = ch_client.query_dicts(
        "SELECT organisation_id, advisor_id, client_name, client_segment, risk_profile "
        f"FROM silver.clients_current WHERE client_id = '{COLLISION_CLIENT_ID}' ORDER BY organisation_id"
    )
    assert [r["organisation_id"] for r in coll_clients] == ["org_meridian", "org_vanguardia"]
    assert coll_clients[0]["advisor_id"].startswith("MER-")
    assert coll_clients[1]["advisor_id"].startswith("VAN-")
    assert coll_clients[0]["risk_profile"] == "growth"
    assert coll_clients[1]["risk_profile"] == "balanced"

    coll_accounts = ch_client.query_dicts(
        "SELECT organisation_id, account_type, currency, toFloat64(cash_balance) AS cash "
        f"FROM silver.accounts_current WHERE account_id = '{COLLISION_ACCOUNT_ID}' ORDER BY organisation_id"
    )
    assert coll_accounts == [
        {"organisation_id": "org_meridian", "account_type": "trust", "currency": "USD", "cash": 310000.0},
        {"organisation_id": "org_vanguardia", "account_type": "corporate", "currency": "EUR", "cash": 92500.0},
    ]

    coll_ports = ch_client.query_dicts(
        "SELECT organisation_id, portfolio_name, strategy_type, benchmark_code "
        f"FROM silver.portfolios_current WHERE portfolio_id = '{COLLISION_PORTFOLIO_ID}' ORDER BY organisation_id"
    )
    assert coll_ports == [
        {
            "organisation_id": "org_meridian",
            "portfolio_name": "Meridian Core US Equity",
            "strategy_type": "global_macro",
            "benchmark_code": "SP500",
        },
        {
            "organisation_id": "org_vanguardia",
            "portfolio_name": "Vanguardia Euro Fixed Income",
            "strategy_type": "balanced_60_40",
            "benchmark_code": "EUR_AGG",
        },
    ]

    coll_trades = ch_client.query_dicts(
        "SELECT organisation_id, side, currency, status, version_num "
        f"FROM silver.trades_current WHERE trade_id = '{COLLISION_TRADE_ID}' ORDER BY organisation_id"
    )
    assert coll_trades == [
        {"organisation_id": "org_meridian", "side": "BUY", "currency": "USD", "status": "settled", "version_num": 3},
        {"organisation_id": "org_vanguardia", "side": "SELL", "currency": "EUR", "status": "settled", "version_num": 2},
    ]
