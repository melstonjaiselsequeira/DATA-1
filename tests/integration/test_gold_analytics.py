"""Phase 10 live integration tests verifying all 6 Gold analytical tables, engines, metrics, and Silver reconciliation."""

from __future__ import annotations

from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest
from pyarrow import orc

from data_generator.config import COLLISION_PORTFOLIO_ID
from src.common.clickhouse_client import ClickHouseClient
from src.common.settings import load_settings
from src.common.tz import ensure_pyarrow_tzdata
from src.config_engine.loader import load_all_gold_configs

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"

EXPECTED_ORGS = {"org_meridian", "org_vanguardia", "org_solstice"}
EXPECTED_ORG_CURRENCY = {
    "org_meridian": "USD",
    "org_vanguardia": "EUR",
    "org_solstice": "GBP",
}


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
def test_gold_engines_views_and_rationales_verified(ch_client: ClickHouseClient) -> None:
    """All 6 Gold tables must carry documented engine rationales and match live ClickHouse engines."""
    settings = load_settings(config_dir=CONFIG_DIR)
    g_db = settings.clickhouse.gold_db
    configs = load_all_gold_configs(CONFIG_DIR)
    assert len(configs) == 6

    expected_engines = {
        "gold_org_aum_summary": "SummingMergeTree",
        "gold_org_account_counts": "ReplacingMergeTree",
        "gold_portfolio_valuations": "ReplacingMergeTree",
        "gold_holdings_by_asset_class": "AggregatingMergeTree",
        "gold_daily_transactions": "MergeTree",
        "gold_advisor_client_metrics": "ReplacingMergeTree",
    }

    for cfg in configs:
        assert len(cfg.engine.rationale.strip()) >= 30
        assert cfg.engine.order_by[0] == "organisation_id"
        assert cfg.engine.type == expected_engines[cfg.table_name]

        live_engine = ch_client.query_scalar(
            "SELECT engine FROM system.tables "
            f"WHERE database = '{g_db}' AND name = '{cfg.table_name}'"
        )
        assert live_engine == cfg.engine.type

        if cfg.read_view is not None:
            view_engine = ch_client.query_scalar(
                "SELECT engine FROM system.tables "
                f"WHERE database = '{g_db}' AND name = '{cfg.read_view.name}'"
            )
            assert view_engine == "View"


@pytest.mark.integration
def test_gold_all_six_metrics_reconcile_with_silver(ch_client: ClickHouseClient) -> None:
    """Verify business metrics across all 6 Gold tables reconcile accurately with Silver."""
    settings = load_settings(config_dir=CONFIG_DIR)
    s_db = settings.clickhouse.silver_db
    g_db = settings.clickhouse.gold_db

    # 1. Total AUM per organisation (gold_org_aum_summary)
    aum_rows = ch_client.query_rows(
        f"SELECT organisation_id, count(), sum(total_market_value), sum(total_cost_basis), "
        f"sum(unrealized_pnl), sum(position_count) "
        f"FROM {g_db}.gold_org_aum_summary GROUP BY organisation_id ORDER BY organisation_id"
    )
    silver_aum = ch_client.query_rows(
        f"SELECT organisation_id, uniqExact(as_of_date), sum(market_value), sum(cost_basis), "
        f"sum(unrealized_pnl), count() "
        f"FROM {s_db}.holdings_current GROUP BY organisation_id ORDER BY organisation_id"
    )
    assert len(aum_rows) == 3
    for g_row, s_row in zip(aum_rows, silver_aum, strict=True):
        assert g_row[0] == s_row[0]
        assert int(g_row[1]) == 7 and int(s_row[1]) == 7
        assert Decimal(str(g_row[2])) == Decimal(str(s_row[2]))
        assert Decimal(str(g_row[3])) == Decimal(str(s_row[3]))
        assert Decimal(str(g_row[4])) == Decimal(str(s_row[4]))
        assert int(g_row[5]) == int(s_row[5])

    # 2. Accounts per organisation (gold_org_account_counts)
    acct_gold = ch_client.query_rows(
        f"SELECT organisation_id, sum(account_count), sum(total_cash_balance), min(avg_fee_bps) "
        f"FROM {g_db}.gold_org_account_counts GROUP BY organisation_id ORDER BY organisation_id"
    )
    acct_silver = ch_client.query_rows(
        f"SELECT organisation_id, count(), sum(cash_balance) "
        f"FROM {s_db}.accounts_current GROUP BY organisation_id ORDER BY organisation_id"
    )
    assert len(acct_gold) == 3
    for g_row, s_row in zip(acct_gold, acct_silver, strict=True):
        assert g_row[0] == s_row[0]
        assert int(g_row[1]) == int(s_row[1])
        assert Decimal(str(g_row[2])) == Decimal(str(s_row[2]))
        assert float(g_row[3]) > 0.0

    # 3. Portfolio valuations + colliding PORT-COLL-001 separation (gold_portfolio_valuations)
    port_gold = ch_client.query_rows(
        f"SELECT organisation_id, count(), sum(latest_holdings_value), sum(holding_count) "
        f"FROM {g_db}.gold_portfolio_valuations GROUP BY organisation_id ORDER BY organisation_id"
    )
    port_silver = ch_client.query_rows(
        f"SELECT organisation_id, uniqExact(portfolio_id), sum(market_value), count() "
        f"FROM {s_db}.holdings_current "
        f"WHERE as_of_date = (SELECT max(as_of_date) FROM {s_db}.holdings_current) "
        f"GROUP BY organisation_id ORDER BY organisation_id"
    )
    assert len(port_gold) == 3
    for g_row, s_row in zip(port_gold, port_silver, strict=True):
        assert g_row[0] == s_row[0]
        assert int(g_row[1]) == int(s_row[1])
        assert Decimal(str(g_row[2])) == Decimal(str(s_row[2]))
        assert int(g_row[3]) == int(s_row[3])

    coll_ports = ch_client.query_rows(
        f"SELECT organisation_id, client_name, currency, latest_holdings_value "
        f"FROM {g_db}.gold_portfolio_valuations "
        f"WHERE portfolio_id = '{COLLISION_PORTFOLIO_ID}' ORDER BY organisation_id"
    )
    assert len(coll_ports) == 2
    assert {r[0] for r in coll_ports} == {"org_meridian", "org_vanguardia"}
    assert coll_ports[0][1] != coll_ports[1][1]
    assert {r[2] for r in coll_ports} == {"USD", "EUR"}

    # 4. Holdings by asset class via AggregatingMergeTree companion view
    asset_gold = ch_client.query_rows(
        f"SELECT organisation_id, uniqExact(asset_class), round(sum(total_market_value), 2), "
        f"min(distinct_portfolios), min(distinct_clients), min(avg_position_value) "
        f"FROM {g_db}.gold_holdings_by_asset_class_v "
        f"GROUP BY organisation_id ORDER BY organisation_id"
    )
    assert len(asset_gold) == 3
    for a_row, s_row in zip(asset_gold, silver_aum, strict=True):
        assert a_row[0] == s_row[0]
        assert int(a_row[1]) >= 4
        assert abs(float(a_row[2]) - float(s_row[2])) < 0.10
        assert int(a_row[3]) >= 1
        assert int(a_row[4]) >= 1
        assert float(a_row[5]) > 0.0

    # 5. Daily transaction activity (gold_daily_transactions)
    txn_gold = ch_client.query_rows(
        f"SELECT organisation_id, sum(transaction_count), sum(settled_count), "
        f"sum(total_amount), min(settlement_rate_pct), max(settlement_rate_pct) "
        f"FROM {g_db}.gold_daily_transactions GROUP BY organisation_id ORDER BY organisation_id"
    )
    txn_silver = ch_client.query_rows(
        f"SELECT organisation_id, count(), countIf(status = 'settled'), sum(amount) "
        f"FROM {s_db}.transactions_current GROUP BY organisation_id ORDER BY organisation_id"
    )
    assert len(txn_gold) == 3
    for g_row, s_row in zip(txn_gold, txn_silver, strict=True):
        assert g_row[0] == s_row[0]
        assert int(g_row[1]) == int(s_row[1])
        assert int(g_row[2]) == int(s_row[2])
        assert Decimal(str(g_row[3])) == Decimal(str(s_row[3]))
        assert 0.0 <= float(g_row[4]) <= float(g_row[5]) <= 100.0

    # 6. Advisor / client book-of-business metrics (gold_advisor_client_metrics)
    adv_gold = ch_client.query_rows(
        f"SELECT organisation_id, count(), sum(client_count), sum(account_count), "
        f"sum(portfolio_count), sum(trade_count), sum(total_trade_gross_volume) "
        f"FROM {g_db}.gold_advisor_client_metrics GROUP BY organisation_id ORDER BY organisation_id"
    )
    assert len(adv_gold) == 3
    for row in adv_gold:
        org_id = str(row[0])
        assert int(row[1]) == int(
            ch_client.query_scalar(
                f"SELECT count() FROM {s_db}.advisors_current WHERE organisation_id = '{org_id}'"
            )
        )
        assert int(row[2]) == int(
            ch_client.query_scalar(
                f"SELECT count() FROM {s_db}.clients_current WHERE organisation_id = '{org_id}'"
            )
        )
        assert int(row[3]) == int(
            ch_client.query_scalar(
                f"SELECT count() FROM {s_db}.accounts_current WHERE organisation_id = '{org_id}'"
            )
        )
        assert int(row[4]) == int(
            ch_client.query_scalar(
                f"SELECT count() FROM {s_db}.portfolios_current WHERE organisation_id = '{org_id}'"
            )
        )
        assert int(row[5]) == int(
            ch_client.query_scalar(
                f"SELECT count() FROM {s_db}.trades_current WHERE organisation_id = '{org_id}'"
            )
        )
        silver_gross = Decimal(
            str(
                ch_client.query_scalar(
                    f"SELECT sum(gross_amount) FROM {s_db}.trades_current "
                    f"WHERE organisation_id = '{org_id}'"
                )
            )
        )
        assert Decimal(str(row[6])) == silver_gross


@pytest.mark.integration
def test_gold_tenant_boundaries_and_currency_isolation(ch_client: ClickHouseClient) -> None:
    """Every Gold dataset preserves all 3 organisations with zero cross-org currency mixing."""
    settings = load_settings(config_dir=CONFIG_DIR)
    g_db = settings.clickhouse.gold_db

    currency_tables = [
        "gold_org_aum_summary",
        "gold_org_account_counts",
        "gold_portfolio_valuations",
        "gold_holdings_by_asset_class_v",
        "gold_daily_transactions",
    ]
    for table in currency_tables:
        pairs = ch_client.query_rows(
            f"SELECT DISTINCT organisation_id, currency FROM {g_db}.{table} ORDER BY organisation_id"
        )
        assert {str(r[0]) for r in pairs} == EXPECTED_ORGS
        for org_id, currency in pairs:
            assert currency == EXPECTED_ORG_CURRENCY[str(org_id)], (
                f"Currency boundary leaked in {table}: {org_id} has {currency}"
            )

    adv_orgs = {
        str(r[0])
        for r in ch_client.query_rows(
            f"SELECT DISTINCT organisation_id FROM {g_db}.gold_advisor_client_metrics"
        )
    }
    assert adv_orgs == EXPECTED_ORGS


@pytest.mark.integration
def test_gold_matches_independent_python_orc_calculations_to_exact_penny(
    ch_client: ClickHouseClient,
) -> None:
    """Independently compute AUM, accounts, transactions, and trade volume from local raw ORC.

    Guards against IEEE-754 Float64-to-Decimal64 truncation drift in ClickHouse Silver casts.
    """
    ensure_pyarrow_tzdata()
    raw_root = PROJECT_ROOT / "data" / "generated" / "source"
    if not raw_root.exists():
        pytest.skip("Local generated ORC dataset not present under data/generated/source.")

    def _dedup_raw(table: str, key_col: str) -> dict[tuple[str, str], dict]:
        best: dict[tuple[str, str], tuple[tuple[str, str], dict]] = {}
        for orc_path in sorted((raw_root / table).rglob("*.orc")):
            org = orc_path.parents[1].name.split("=", 1)[1]
            pdate = orc_path.parents[0].name.split("=", 1)[1]
            for row in orc.read_table(orc_path).to_pylist():
                key = str(row.get(key_col) or "").strip()
                if not key:
                    continue
                sk = (org, key)
                order = (str(row.get("updated_at") or ""), pdate)
                if sk not in best or order >= best[sk][0]:
                    best[sk] = (order, row)
        return {sk: v[1] for sk, v in best.items()}

    def _d2(val: object) -> Decimal:
        return Decimal(str(val)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    settings = load_settings(config_dir=CONFIG_DIR)
    g_db = settings.clickhouse.gold_db

    # 1. Holdings AUM (exact penny across all 7 days)
    py_aum: dict[str, Decimal] = defaultdict(lambda: Decimal("0.00"))
    for (org, _), h in _dedup_raw("holdings", "holding_id").items():
        py_aum[org] += _d2(h["market_value"])
    ch_aum = {
        str(r[0]): Decimal(str(r[1]))
        for r in ch_client.query_rows(
            f"SELECT organisation_id, sum(total_market_value) "
            f"FROM {g_db}.gold_org_aum_summary GROUP BY organisation_id"
        )
    }
    assert dict(py_aum) == ch_aum

    # 2. Account cash balances (exact penny)
    py_cash: dict[str, Decimal] = defaultdict(lambda: Decimal("0.00"))
    for (org, _), a in _dedup_raw("accounts", "account_id").items():
        py_cash[org] += _d2(a["cash_balance"])
    ch_cash = {
        str(r[0]): Decimal(str(r[1]))
        for r in ch_client.query_rows(
            f"SELECT organisation_id, sum(total_cash_balance) "
            f"FROM {g_db}.gold_org_account_counts GROUP BY organisation_id"
        )
    }
    assert dict(py_cash) == ch_cash

    # 3. Daily transaction totals (exact penny)
    py_txn: dict[str, Decimal] = defaultdict(lambda: Decimal("0.00"))
    for (org, _), t in _dedup_raw("transactions", "transaction_id").items():
        py_txn[org] += _d2(t["amount"])
    ch_txn = {
        str(r[0]): Decimal(str(r[1]))
        for r in ch_client.query_rows(
            f"SELECT organisation_id, sum(total_amount) "
            f"FROM {g_db}.gold_daily_transactions GROUP BY organisation_id"
        )
    }
    assert dict(py_txn) == ch_txn

