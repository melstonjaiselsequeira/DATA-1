"""Phase 11 live tenant isolation & cross-organisation data-mixing detection guard tests."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from src.common.clickhouse_client import ClickHouseClient
from src.common.settings import load_settings
from src.config_engine.loader import load_all_gold_configs

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"
EXPECTED_ORGS = {"org_meridian", "org_vanguardia", "org_solstice"}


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


@pytest.mark.guard
@pytest.mark.integration
def test_live_gold_output_separation_across_all_tables(ch_client: ClickHouseClient) -> None:
    """Every live Gold table and view must contain clean, non-empty, separated tenant partitions."""
    settings = load_settings(config_dir=CONFIG_DIR)
    g_db = settings.clickhouse.gold_db
    configs = load_all_gold_configs(CONFIG_DIR)

    for cfg in configs:
        target = cfg.read_view.name if cfg.read_view is not None else cfg.table_name
        blank_orgs = int(
            ch_client.query_scalar(
                f"SELECT count() FROM {g_db}.{target} WHERE trim(organisation_id) = ''"
            )
        )
        assert blank_orgs == 0, f"Blank organisation_id detected in {g_db}.{target}"

        orgs = {
            str(r[0])
            for r in ch_client.query_rows(
                f"SELECT DISTINCT organisation_id FROM {g_db}.{target}"
            )
        }
        assert orgs == EXPECTED_ORGS, f"Unexpected tenant set in {g_db}.{target}: {orgs}"


@pytest.mark.guard
@pytest.mark.integration
def test_live_cross_org_mixing_detector_proves_collision_fanout_prevented(
    ch_client: ClickHouseClient,
) -> None:
    """Quantitatively prove on live Silver data that dropping tenant guards causes measurable mixing.

    1. Dropping `h.organisation_id = p.organisation_id` on `holdings JOIN portfolios` causes
       seeded `PORT-COLL-001` rows to cross-join across `org_meridian` & `org_vanguardia`,
       measurably inflating total AUM and position count compared to safe `gold.gold_org_aum_summary`.
    2. Dropping `GROUP BY organisation_id` collapses 21 tenant-date rows into 7 cross-org mixed rows.
    """
    settings = load_settings(config_dir=CONFIG_DIR)
    s_db = settings.clickhouse.silver_db
    g_db = settings.clickhouse.gold_db

    safe_rows, safe_positions, safe_aum = ch_client.query_rows(
        f"SELECT count(), sum(position_count), sum(total_market_value) "
        f"FROM {g_db}.gold_org_aum_summary"
    )[0]
    silver_positions, silver_aum = ch_client.query_rows(
        f"SELECT count(), sum(market_value) FROM {s_db}.holdings_current"
    )[0]

    # Live Gold must match Silver with zero cross-org inflation
    assert int(safe_rows) == 21  # 3 orgs x 7 processing dates
    assert int(safe_positions) == int(silver_positions)
    assert Decimal(str(safe_aum)) == Decimal(str(silver_aum))

    # Simulated unsafe JOIN (missing `h.organisation_id = p.organisation_id`)
    unsafe_join_positions, unsafe_join_aum = ch_client.query_rows(
        f"SELECT count(), sum(h.market_value) "
        f"FROM {s_db}.holdings_current AS h "
        f"INNER JOIN {s_db}.portfolios_current AS p ON h.portfolio_id = p.portfolio_id"
    )[0]
    assert int(unsafe_join_positions) > int(safe_positions), (
        "Removing tenant JOIN equality must measurably fan out colliding PORT-COLL-001 positions"
    )
    assert Decimal(str(unsafe_join_aum)) > Decimal(str(safe_aum)), (
        "Removing tenant JOIN equality must measurably inflate AUM via cross-tenant mixing"
    )

    # Simulated unsafe GROUP BY (missing `h.organisation_id`) collapses 21 tenant-date rows -> 7
    unsafe_grouped_rows = int(
        ch_client.query_scalar(
            f"SELECT count() FROM ("
            f"  SELECT h.as_of_date, sum(h.market_value) "
            f"  FROM {s_db}.holdings_current AS h "
            f"  GROUP BY h.as_of_date"
            f")"
        )
    )
    assert unsafe_grouped_rows == 7
    assert unsafe_grouped_rows < int(safe_rows)
