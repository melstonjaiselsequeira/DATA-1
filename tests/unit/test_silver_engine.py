"""Phase 6 unit tests: generic YAML-driven Silver configuration engine."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from src.common.exceptions import ConfigurationError
from src.common.settings import load_settings
from src.config_engine.loader import load_all_silver_configs, load_silver_config
from src.silver.engine import apply_silver_config, build_silver_ddl

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class _MockClickHouse:
    """Minimal ClickHouse stub capturing executed SQL and returning scripted scalar results."""

    def __init__(self, scalar_responses: list[int]) -> None:
        self.executed: list[str] = []
        self.queried: list[str] = []
        self._responses = list(scalar_responses)

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def query_scalar(self, sql: str) -> int:
        self.queried.append(sql)
        return self._responses.pop(0) if self._responses else 0


@pytest.mark.unit
def test_silver_engine_contains_no_hardcoded_domain_table_names() -> None:
    engine_src = (PROJECT_ROOT / "src" / "silver" / "engine.py").read_text(encoding="utf-8")
    for domain_table in (
        "organisations",
        "advisors",
        "clients",
        "accounts",
        "portfolios",
        "holdings",
        "securities",
        "transactions",
        "trades",
        "fee_schedules",
        "statements",
    ):
        assert domain_table not in engine_src, (
            f"Hardcoded domain table '{domain_table}' found in generic Silver engine!"
        )


@pytest.mark.unit
def test_silver_engine_compiles_arbitrary_new_yaml_configs_for_both_modes(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    silver_dir.mkdir()

    # Arbitrary non-wealth parent entity (SCD2 mode)
    (silver_dir / "policies.yaml").write_text(
        yaml.safe_dump(
            {
                "layer": "silver",
                "table_name": "policies",
                "source_bronze_table": "policies",
                "mode": "scd2_and_current",
                "business_keys": ["policy_id"],
                "version_columns": ["updated_at", "processing_date"],
                "tracked_attributes": ["status", "coverage_amount"],
                "order_by": ["organisation_id", "policy_id"],
                "filters": ["policy_id != ''"],
                "columns": [
                    {"name": "organisation_id", "type": "String", "expression": "trim(organisation_id)"},
                    {"name": "processing_date", "type": "Date", "expression": "processing_date"},
                    {"name": "policy_id", "type": "String", "expression": "trim(policy_id)"},
                    {"name": "status", "type": "String", "expression": "lower(trim(status))"},
                    {"name": "coverage_amount", "type": "Decimal64(2)", "expression": "toDecimal64(coverage_amount, 2)"},
                    {"name": "updated_at", "type": "DateTime", "expression": "parseDateTimeBestEffort(updated_at)"},
                ],
            }
        ),
        encoding="utf-8",
    )

    # Arbitrary child entity (dedup_current mode with nullable FK)
    (silver_dir / "claims.yaml").write_text(
        yaml.safe_dump(
            {
                "layer": "silver",
                "table_name": "claims",
                "source_bronze_table": "claims",
                "mode": "dedup_current",
                "business_keys": ["claim_id"],
                "version_columns": ["updated_at", "processing_date"],
                "parent_relationships": [
                    {
                        "parent_table": "policies",
                        "local_key": "policy_id",
                        "parent_key": "policy_id",
                        "nullable": True,
                        "enforce_tenant_match": True,
                    }
                ],
                "order_by": ["organisation_id", "claim_id"],
                "columns": [
                    {"name": "organisation_id", "type": "String", "expression": "trim(organisation_id)"},
                    {"name": "processing_date", "type": "Date", "expression": "processing_date"},
                    {"name": "claim_id", "type": "String", "expression": "trim(claim_id)"},
                    {"name": "policy_id", "type": "String", "nullable": True, "expression": "nullIf(trim(ifNull(policy_id, '')), '')"},
                    {"name": "updated_at", "type": "DateTime", "expression": "parseDateTimeBestEffort(updated_at)"},
                ],
            }
        ),
        encoding="utf-8",
    )

    configs = load_all_silver_configs(tmp_path)
    assert [c.table_name for c in configs] == ["policies", "claims"]

    settings = load_settings(config_dir=tmp_path)
    pol_ddl = build_silver_ddl(configs[0], settings)
    assert pol_ddl.create_history_sql is not None
    assert "PARTITION BY `organisation_id`, `policy_id`, `processing_date`" in (pol_ddl.insert_history_sql or "")
    assert "lagInFrame(`record_hash`" in (pol_ddl.insert_history_sql or "")

    clm_ddl = build_silver_ddl(configs[1], settings)
    assert clm_ddl.create_history_sql is None
    assert "WHERE c.`policy_id` IS NOT NULL" in next(iter(clm_ddl.fk_check_queries.values()))
    assert "child.organisation_id = parent.organisation_id" in next(iter(clm_ddl.fk_check_queries.values()))


@pytest.mark.unit
def test_silver_loader_detects_circular_and_unknown_dependencies(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    silver_dir.mkdir()

    def _base(name: str, parent: str) -> dict[str, Any]:
        return {
            "layer": "silver",
            "table_name": name,
            "source_bronze_table": name,
            "mode": "dedup_current",
            "business_keys": ["id"],
            "version_columns": ["updated_at"],
            "depends_on": [parent],
            "order_by": ["organisation_id", "id"],
            "columns": [
                {"name": "organisation_id", "type": "String", "expression": "organisation_id"},
                {"name": "processing_date", "type": "Date", "expression": "processing_date"},
                {"name": "id", "type": "String", "expression": "id"},
                {"name": "updated_at", "type": "DateTime", "expression": "now()"},
            ],
        }

    (silver_dir / "a.yaml").write_text(yaml.safe_dump(_base("a", "b")), encoding="utf-8")
    (silver_dir / "b.yaml").write_text(yaml.safe_dump(_base("b", "a")), encoding="utf-8")
    with pytest.raises(ConfigurationError, match="Circular dependency"):
        load_all_silver_configs(tmp_path)

    (silver_dir / "b.yaml").unlink()
    with pytest.raises(ConfigurationError, match="unknown Silver table"):
        load_all_silver_configs(tmp_path)


@pytest.mark.unit
def test_apply_silver_config_enforces_uniqueness_and_strict_fk(tmp_path: Path) -> None:
    cfg_file = PROJECT_ROOT / "configs" / "silver" / "clients.yaml"
    cfg = load_silver_config(cfg_file)
    settings = load_settings(config_dir=PROJECT_ROOT / "configs")

    # 1. Duplicate scoped key must fail immediately
    # scalar order: history_rows=10, current_rows=8, duplicate_keys=2
    mock_dup = _MockClickHouse([10, 8, 2])
    with pytest.raises(ValueError, match="uniqueness violation"):
        apply_silver_config(cfg, mock_dup, settings, strict_fk=True)  # type: ignore[arg-type]

    # 2. Non-zero FK orphan count must fail when strict_fk=True
    # scalar order: history_rows=10, current_rows=8, duplicate_keys=0, fk_orphans=3
    mock_orphan = _MockClickHouse([10, 8, 0, 3])
    with pytest.raises(ValueError, match="Referential integrity violation"):
        apply_silver_config(cfg, mock_orphan, settings, strict_fk=True)  # type: ignore[arg-type]

    # 3. Clean run succeeds and returns complete telemetry
    mock_ok = _MockClickHouse([10, 8, 0, 0])
    res = apply_silver_config(cfg, mock_ok, settings, strict_fk=True)  # type: ignore[arg-type]
    assert res["history_rows"] == 10
    assert res["current_rows"] == 8
    assert res["duplicate_keys"] == 0
    assert res["fk_orphans"] == {"clients.advisor_id->advisors.advisor_id": 0}
