"""Phase 9 unit tests: generic YAML-driven Gold configuration engine."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from src.common.exceptions import ConfigurationError
from src.common.settings import load_settings
from src.config_engine.loader import load_gold_config
from src.gold.engine import apply_gold_config, build_gold_ddl

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class _MockClickHouse:
    def __init__(self, scalar_responses: list[object]) -> None:
        self.executed: list[str] = []
        self._responses = list(scalar_responses)

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def query_scalar(self, sql: str) -> object:
        return self._responses.pop(0) if self._responses else None


@pytest.mark.unit
def test_gold_engine_contains_no_hardcoded_domain_table_names() -> None:
    src = (PROJECT_ROOT / "src" / "gold" / "engine.py").read_text(encoding="utf-8")
    for name in (
        "gold_org_aum_summary",
        "gold_org_account_counts",
        "gold_portfolio_valuations",
        "gold_holdings_by_asset_class",
        "gold_daily_transactions",
        "gold_advisor_client_metrics",
        "holdings_current",
        "accounts_current",
    ):
        assert name not in src, f"Hardcoded table '{name}' found in generic Gold engine!"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("engine_type", "params", "expected_clause"),
    [
        ("MergeTree", [], "ENGINE = MergeTree()"),
        ("ReplacingMergeTree", ["refreshed_at"], "ENGINE = ReplacingMergeTree(refreshed_at)"),
        ("SummingMergeTree", ["(total_val)"], "ENGINE = SummingMergeTree((total_val))"),
        ("AggregatingMergeTree", [], "ENGINE = AggregatingMergeTree()"),
    ],
)
def test_gold_engine_compiles_arbitrary_configs_for_all_four_engines(
    tmp_path: Path, engine_type: str, params: list[str], expected_clause: str
) -> None:
    cfg_path = tmp_path / f"gold_{engine_type.lower()}.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "layer": "gold",
                "table_name": f"gold_custom_{engine_type.lower()}",
                "engine": {
                    "type": engine_type,
                    "params": params,
                    "order_by": ["organisation_id", "metric_date"],
                    "partition_by": "toYYYYMM(metric_date)",
                    "rationale": f"Deliberately selected {engine_type} for generic engine unit test.",
                },
                "source": {
                    "base_table": "events_current",
                    "alias": "e",
                    "joins": [
                        {
                            "table": "entities_current",
                            "alias": "ent",
                            "join_type": "INNER",
                            "condition": "e.organisation_id = ent.organisation_id AND e.entity_id = ent.entity_id",
                        }
                    ],
                },
                "where": ["e.amount > 0"],
                "select": [
                    {"name": "organisation_id", "type": "String", "expression": "e.organisation_id"},
                    {"name": "metric_date", "type": "Date", "expression": "e.event_date"},
                    {"name": "total_val", "type": "Float64", "expression": "sum(e.amount)"},
                    {"name": "refreshed_at", "type": "DateTime", "expression": "now()"},
                ],
                "group_by": ["e.organisation_id", "e.event_date"],
                "having": ["sum(e.amount) > 0"],
            }
        ),
        encoding="utf-8",
    )

    cfg = load_gold_config(cfg_path)
    ddl = build_gold_ddl(cfg, load_settings(config_dir=tmp_path))
    assert expected_clause in ddl.create_table_sql
    assert "PARTITION BY toYYYYMM(metric_date)" in ddl.create_table_sql
    assert "WHERE (e.amount > 0)" in ddl.insert_sql
    assert "HAVING (sum(e.amount) > 0)" in ddl.insert_sql


@pytest.mark.unit
def test_gold_config_rejects_missing_rationale_or_invalid_engine(tmp_path: Path) -> None:
    bad_rationale = tmp_path / "bad_rationale.yaml"
    bad_rationale.write_text(
        yaml.safe_dump(
            {
                "layer": "gold",
                "table_name": "gold_bad",
                "engine": {
                    "type": "MergeTree",
                    "order_by": ["organisation_id"],
                    "rationale": "too short",
                },
                "source": {"base_table": "t", "alias": "t"},
                "select": [{"name": "organisation_id", "type": "String", "expression": "t.organisation_id"}],
                "group_by": ["t.organisation_id"],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError, match="rationale"):
        load_gold_config(bad_rationale)

    bad_engine = tmp_path / "bad_engine.yaml"
    bad_engine.write_text(
        yaml.safe_dump(
            {
                "layer": "gold",
                "table_name": "gold_bad_eng",
                "engine": {
                    "type": "Memory",
                    "order_by": ["organisation_id"],
                    "rationale": "Unsupported ClickHouse engine should be rejected by schema.",
                },
                "source": {"base_table": "t", "alias": "t"},
                "select": [{"name": "organisation_id", "type": "String", "expression": "t.organisation_id"}],
                "group_by": ["t.organisation_id"],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigurationError, match="engine.type"):
        load_gold_config(bad_engine)


@pytest.mark.unit
def test_apply_gold_config_verifies_clickhouse_engine_after_load() -> None:
    cfg = load_gold_config(PROJECT_ROOT / "configs" / "gold" / "gold_org_aum_summary.yaml")
    settings = load_settings(config_dir=PROJECT_ROOT / "configs")

    # Engine mismatch must fail explicitly
    mock_bad = _MockClickHouse(["MergeTree"])
    with pytest.raises(ValueError, match="expected engine 'SummingMergeTree'"):
        apply_gold_config(cfg, mock_bad, settings)  # type: ignore[arg-type]

    # Matching engine succeeds
    mock_ok = _MockClickHouse(["SummingMergeTree", 21, 3])
    res = apply_gold_config(cfg, mock_ok, settings)  # type: ignore[arg-type]
    assert res == {
        "table": "gold_org_aum_summary",
        "engine": "SummingMergeTree",
        "row_count": 21,
        "organisations": 3,
    }
    assert len(mock_ok.executed) == 3  # CREATE TABLE, TRUNCATE, INSERT
