"""Phase 11 Automated Tenant Isolation Guard Tests for Gold Analytical Layer.

Meaningful semantic & structural guards (not naive substring matching):
  1. Verifies all 6 production Gold YAML configs and compiled SQL pass all 5 tenant rules.
  2. Proves that mutating ANY Gold config to strip `organisation_id` from GROUP BY,
     SELECT, ClickHouse ORDER BY, any JOIN condition, read_view GROUP BY, or raw SQL
     deterministically FAILS with TenantIsolationViolationError.
"""

from __future__ import annotations

import copy
from pathlib import Path

import pytest

from src.common.settings import load_settings
from src.config_engine.loader import load_all_gold_configs
from src.config_engine.models import GoldConfig
from src.gold.engine import build_gold_ddl
from src.gold.guards import (
    TenantIsolationViolationError,
    assert_gold_tenant_isolation,
    check_sql_group_by_tenant,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"


@pytest.mark.guard
@pytest.mark.unit
def test_all_production_gold_configs_pass_tenant_isolation_guards() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    configs = load_all_gold_configs(CONFIG_DIR)
    assert len(configs) == 6
    for cfg in configs:
        ddl = build_gold_ddl(cfg, settings)
        assert_gold_tenant_isolation(cfg, compiled_insert_sql=ddl.insert_sql)


@pytest.mark.guard
@pytest.mark.unit
def test_guard_fails_if_organisation_id_removed_from_group_by_on_any_gold_table() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    for cfg in load_all_gold_configs(CONFIG_DIR):
        mutated = copy.deepcopy(cfg)
        mutated.group_by = [g for g in mutated.group_by if "organisation_id" not in g.lower()]
        assert mutated.group_by, "Mutated config must retain non-tenant grouping columns"

        with pytest.raises(TenantIsolationViolationError, match="GROUP BY"):
            build_gold_ddl(mutated, settings)


@pytest.mark.guard
@pytest.mark.unit
def test_guard_fails_if_organisation_id_removed_from_select() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    cfg = load_all_gold_configs(CONFIG_DIR)[0]
    mutated = copy.deepcopy(cfg)
    mutated.select = [c for c in mutated.select if c.name != "organisation_id"]

    with pytest.raises(TenantIsolationViolationError, match="SELECT"):
        build_gold_ddl(mutated, settings)


@pytest.mark.guard
@pytest.mark.unit
def test_guard_fails_if_organisation_id_removed_from_engine_order_by() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    cfg = load_all_gold_configs(CONFIG_DIR)[0]
    mutated = copy.deepcopy(cfg)
    mutated.engine.order_by = [c for c in mutated.engine.order_by if c != "organisation_id"]

    with pytest.raises(TenantIsolationViolationError, match="order_by"):
        build_gold_ddl(mutated, settings)


@pytest.mark.guard
@pytest.mark.unit
def test_guard_fails_if_organisation_id_removed_from_any_join_predicate() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    cfg = next(
        c for c in load_all_gold_configs(CONFIG_DIR) if c.table_name == "gold_org_aum_summary"
    )
    mutated = copy.deepcopy(cfg)
    # Strip tenant equality from first join while leaving organisation_id elsewhere in SQL
    mutated.source.joins[0].condition = "h.portfolio_id = p.portfolio_id"

    with pytest.raises(TenantIsolationViolationError, match="JOIN"):
        build_gold_ddl(mutated, settings)


@pytest.mark.guard
@pytest.mark.unit
def test_guard_fails_if_organisation_id_removed_from_aggregating_read_view() -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    cfg = next(
        c
        for c in load_all_gold_configs(CONFIG_DIR)
        if c.table_name == "gold_holdings_by_asset_class"
    )
    mutated = copy.deepcopy(cfg)
    assert mutated.read_view is not None
    mutated.read_view.group_by = [
        g for g in mutated.read_view.group_by if g != "organisation_id"
    ]

    with pytest.raises(TenantIsolationViolationError, match="read_view"):
        build_gold_ddl(mutated, settings)


@pytest.mark.guard
@pytest.mark.unit
def test_sql_ast_guard_detects_comment_spoofing_and_missing_group_by() -> None:
    # Even if a SQL comment contains the text 'organisation_id', sqlparse strips comments
    # and the guard MUST still reject the query!
    spoofed_sql = """
    -- organisation_id is intentionally mentioned in a comment only
    INSERT INTO gold.unsafe_aum (as_of_date, total_mv)
    SELECT h.as_of_date, sum(h.market_value)
    FROM silver.holdings_current AS h
    GROUP BY h.as_of_date
    """
    violations = check_sql_group_by_tenant(spoofed_sql, table_name="unsafe_aum")
    assert violations, "SQL mentioning organisation_id only in a comment must still fail guard"

    valid_sql = """
    INSERT INTO gold.safe_aum (organisation_id, as_of_date, total_mv)
    SELECT h.organisation_id, h.as_of_date, sum(h.market_value)
    FROM silver.holdings_current AS h
    GROUP BY h.organisation_id, h.as_of_date
    """
    assert check_sql_group_by_tenant(valid_sql, table_name="safe_aum") == []


@pytest.mark.guard
@pytest.mark.unit
def test_guard_catches_all_violations_simultaneously_on_leaky_config() -> None:
    leaky = GoldConfig.model_validate(
        {
            "layer": "gold",
            "table_name": "gold_leaky_aum",
            "engine": {
                "type": "MergeTree",
                "order_by": ["as_of_date"],
                "rationale": "Deliberately unsafe test configuration missing organisation_id.",
            },
            "source": {"base_table": "holdings_current", "alias": "h", "joins": []},
            "select": [
                {"name": "as_of_date", "type": "Date", "expression": "h.as_of_date"},
                {"name": "mv", "type": "Float64", "expression": "sum(toFloat64(h.market_value))"},
            ],
            "group_by": ["h.as_of_date"],
        }
    )
    with pytest.raises(TenantIsolationViolationError) as exc_info:
        assert_gold_tenant_isolation(leaky)
    assert len(exc_info.value.violations) == 3  # SELECT, GROUP BY, and ORDER BY all detected


@pytest.mark.guard
@pytest.mark.unit
def test_guard_rejects_constant_spoofed_organisation_id_select() -> None:
    """Selecting a hardcoded literal `'ALL' AS organisation_id` must fail the guard."""
    settings = load_settings(config_dir=CONFIG_DIR)
    cfg = copy.deepcopy(load_all_gold_configs(CONFIG_DIR)[0])
    for col in cfg.select:
        if col.name == "organisation_id":
            col.expression = "'ALL_ORGS'"
    with pytest.raises(TenantIsolationViolationError, match="tenant column"):
        build_gold_ddl(cfg, settings)


@pytest.mark.guard
@pytest.mark.unit
def test_guard_rejects_comment_spoofed_join_tenant_predicate() -> None:
    """Putting `h.organisation_id = p.organisation_id` in a SQL comment must fail the JOIN guard."""
    settings = load_settings(config_dir=CONFIG_DIR)
    cfg = copy.deepcopy(
        next(c for c in load_all_gold_configs(CONFIG_DIR) if c.table_name == "gold_org_aum_summary")
    )
    cfg.source.joins[0].condition = (
        "h.portfolio_id = p.portfolio_id /* h.organisation_id = p.organisation_id */"
    )
    with pytest.raises(TenantIsolationViolationError, match="JOIN"):
        build_gold_ddl(cfg, settings)
