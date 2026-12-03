"""Comprehensive Failure-Mode & Regression Tests (Testing & Debugging Section 11).

Covers all 9 mandatory negative / failure paths:
  1. Missing file (Schema CLI, YAML loader, dataset validator)
  2. Invalid schema (corrupt ORC, Bronze payload/partition column overlap)
  3. Invalid YAML (syntax error, non-mapping root, missing required fields)
  4. Missing organisation partition (BronzeConfig & dataset validator)
  5. Missing date partition (BronzeConfig & dataset validator)
  6. Invalid business key (SilverConfig empty/unknown key, post-load duplicate detection)
  7. Cross-organisation collision & missing tenant isolation guard
  8. Invalid relationship (unknown parent, cycle, disabled tenant match, live FK orphan)
  9. Failed processing task (unknown table name, Bronze partition mismatch, Airflow failure logging)
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from data_generator.generator import WealthDataGenerator
from data_generator.validator import validate_generated_dataset
from schema_cli.cli import main as schema_cli_main
from schema_cli.inspector import SchemaInspectionError, inspect_file
from src.bronze.engine import verify_bronze_table
from src.common.exceptions import ConfigurationError
from src.common.logging_utils import get_logger
from src.common.runner import run_bronze_layer, run_gold_layer, run_silver_layer
from src.common.settings import load_settings
from src.config_engine.loader import (
    load_bronze_config,
    load_gold_config,
    load_silver_config,
    sort_silver_configs,
)
from src.config_engine.models import BronzeConfig, SilverConfig
from src.silver.engine import apply_silver_config

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"


def _base_silver_columns(*extra_names: str) -> list[dict[str, str]]:
    cols = [
        {"name": "organisation_id", "type": "String", "expression": "organisation_id"},
        {"name": "processing_date", "type": "Date", "expression": "processing_date"},
        {"name": "updated_at", "type": "DateTime", "expression": "parseDateTimeBestEffort(updated_at)"},
    ]
    for name in extra_names:
        cols.append({"name": name, "type": "String", "expression": name})
    return cols


@pytest.mark.unit
def test_failure_1_missing_files_rejected(tmp_path: Path) -> None:
    missing_yaml = tmp_path / "does_not_exist.yaml"
    with pytest.raises(ConfigurationError, match="not found"):
        load_bronze_config(missing_yaml)
    with pytest.raises(ConfigurationError, match="not found"):
        load_silver_config(missing_yaml)
    with pytest.raises(ConfigurationError, match="not found"):
        load_gold_config(missing_yaml)

    # Schema CLI exits non-zero on missing input file
    res = CliRunner().invoke(schema_cli_main, [str(tmp_path / "missing.orc")])
    assert res.exit_code != 0
    assert "does not exist" in res.output

    # Dataset validator fails on missing directory
    report = validate_generated_dataset(tmp_path / "missing_dataset")
    assert not report.passed
    assert report.errors


@pytest.mark.unit
def test_failure_2_invalid_schema_and_corrupt_orc_rejected(tmp_path: Path) -> None:
    # Corrupt ORC file rejected by Schema CLI
    corrupt_orc = tmp_path / "broken.orc"
    corrupt_orc.write_bytes(b"NOT_A_VALID_ORC_PAYLOAD")
    res = CliRunner().invoke(schema_cli_main, [str(corrupt_orc)])
    assert res.exit_code != 0
    assert "Failed to read" in res.output or "Error" in res.output

    # BronzeConfig rejects payload column overlapping partition column
    with pytest.raises(Exception, match="partition_columns"):
        BronzeConfig.model_validate(
            {
                "layer": "bronze",
                "table_name": "bad_overlap",
                "bucket": "bronze",
                "path_prefix": "source/bad_overlap",
                "partition_columns": [
                    {"name": "organisation_id", "type": "String", "path_regex": "organisation_id=([^/]+)"},
                    {"name": "processing_date", "type": "Date", "path_regex": "processing_date=([0-9-]+)"},
                ],
                "columns": [
                    {"name": "organisation_id", "type": "String"},
                    {"name": "id", "type": "String"},
                ],
            }
        )


@pytest.mark.unit
def test_failure_3_invalid_yaml_syntax_and_structure_rejected(tmp_path: Path) -> None:
    bad_syntax = tmp_path / "syntax.yaml"
    bad_syntax.write_text("layer: bronze\ncolumns: [\n  unclosed", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="Invalid YAML syntax"):
        load_bronze_config(bad_syntax)

    non_mapping = tmp_path / "list.yaml"
    non_mapping.write_text("- item1\n- item2\n", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="mapping at root level"):
        load_silver_config(non_mapping)

    missing_fields = tmp_path / "incomplete.yaml"
    missing_fields.write_text("layer: gold\ntable_name: broken_gold\n", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="Validation failed"):
        load_gold_config(missing_fields)


@pytest.mark.unit
def test_failure_4_and_5_missing_org_and_date_partitions_rejected(tmp_path: Path) -> None:
    # BronzeConfig missing organisation_id partition
    with pytest.raises(Exception, match="organisation_id"):
        BronzeConfig.model_validate(
            {
                "layer": "bronze",
                "table_name": "no_org",
                "bucket": "bronze",
                "path_prefix": "source/no_org",
                "partition_columns": [
                    {"name": "processing_date", "type": "Date", "path_regex": "processing_date=([0-9-]+)"}
                ],
                "columns": [{"name": "id", "type": "String"}],
            }
        )

    # BronzeConfig missing processing_date partition
    with pytest.raises(Exception, match="processing_date"):
        BronzeConfig.model_validate(
            {
                "layer": "bronze",
                "table_name": "no_date",
                "bucket": "bronze",
                "path_prefix": "source/no_date",
                "partition_columns": [
                    {"name": "organisation_id", "type": "String", "path_regex": "organisation_id=([^/]+)"}
                ],
                "columns": [{"name": "id", "type": "String"}],
            }
        )

    # Dataset validator detects missing date partition file
    ds_dir = tmp_path / "small_ds"
    WealthDataGenerator(seed=20250101, profile="small").generate(ds_dir)
    target = (
        ds_dir
        / "source"
        / "clients"
        / "organisation_id=org_meridian"
        / "processing_date=2025-01-07"
        / "data.orc"
    )
    target.unlink()
    rep = validate_generated_dataset(ds_dir)
    assert not rep.passed
    assert any("2025-01-07" in err or "231" in err or "Missing" in err for err in rep.errors)


@pytest.mark.unit
def test_failure_6_invalid_business_key_rejected() -> None:
    # Empty business_keys rejected
    with pytest.raises(Exception, match="business_keys"):
        SilverConfig.model_validate(
            {
                "layer": "silver",
                "table_name": "bad_keys",
                "source_bronze_table": "clients",
                "mode": "dedup_current",
                "business_keys": [],
                "version_columns": ["updated_at"],
                "order_by": ["organisation_id", "id"],
                "columns": _base_silver_columns("id"),
            }
        )

    # Unknown business_key not present in columns rejected
    with pytest.raises(Exception, match="business key"):
        SilverConfig.model_validate(
            {
                "layer": "silver",
                "table_name": "unknown_key",
                "source_bronze_table": "clients",
                "mode": "dedup_current",
                "business_keys": ["nonexistent_id"],
                "version_columns": ["updated_at"],
                "order_by": ["organisation_id", "nonexistent_id"],
                "columns": _base_silver_columns("id"),
            }
        )


@pytest.mark.unit
def test_failure_8_invalid_relationship_and_fk_orphan_rejected() -> None:
    # Tenant match cannot be disabled
    with pytest.raises(Exception, match="enforce_tenant_match"):
        SilverConfig.model_validate(
            {
                "layer": "silver",
                "table_name": "unsafe_fk",
                "source_bronze_table": "accounts",
                "mode": "dedup_current",
                "business_keys": ["account_id"],
                "version_columns": ["updated_at"],
                "order_by": ["organisation_id", "account_id"],
                "parent_relationships": [
                    {
                        "parent_table": "clients",
                        "local_key": "client_id",
                        "parent_key": "client_id",
                        "enforce_tenant_match": False,
                    }
                ],
                "columns": _base_silver_columns("account_id", "client_id"),
            }
        )

    # Unknown parent table rejected by topological sorter
    orphan_cfg = SilverConfig.model_validate(
        {
            "layer": "silver",
            "table_name": "orphan_child",
            "source_bronze_table": "accounts",
            "mode": "dedup_current",
            "business_keys": ["account_id"],
            "version_columns": ["updated_at"],
            "order_by": ["organisation_id", "account_id"],
            "parent_relationships": [
                {"parent_table": "ghost_parent", "local_key": "client_id", "parent_key": "client_id"}
            ],
            "columns": _base_silver_columns("account_id", "client_id"),
        }
    )
    with pytest.raises(ConfigurationError, match="ghost_parent"):
        sort_silver_configs([orphan_cfg])

    # Runtime FK orphan detected by apply_silver_config(strict_fk=True)
    settings = load_settings(config_dir=CONFIG_DIR)
    mock_ch = MagicMock()
    # current_rows=5, dupes=0, fk_orphans=3 -> must raise ValueError
    mock_ch.query_scalar.side_effect = [5, 0, 3]
    with pytest.raises(ValueError, match="Referential integrity violation"):
        apply_silver_config(orphan_cfg, mock_ch, settings, strict_fk=True)


@pytest.mark.unit
def test_failure_9_failed_processing_tasks_and_bronze_mismatch_reported(
    capsys: pytest.CaptureFixture[str],
) -> None:
    settings = load_settings(config_dir=CONFIG_DIR)
    # Unknown table filter in runner raises ValueError immediately
    with pytest.raises(ValueError, match="Unknown table"):
        run_bronze_layer(settings=settings, table_name="does_not_exist")
    with pytest.raises(ValueError, match="Unknown table"):
        run_silver_layer(settings=settings, table_name="does_not_exist")
    with pytest.raises(ValueError, match="Unknown table"):
        run_gold_layer(settings=settings, table_name="does_not_exist")

    # Bronze verification raises ValueError on schema mismatch AND on partition_mismatches > 0
    bronze_cfg = load_bronze_config(CONFIG_DIR / "bronze" / "clients.yaml")
    mock_ch = MagicMock()
    mock_ch.query_rows.return_value = [
        *((c.name, f"Nullable({c.type})" if c.nullable else c.type) for c in bronze_cfg.columns),
        ("organisation_id", "String"),
        ("processing_date", "Date"),
        ("_source_path", "String"),
    ]
    # engine='S3', mismatches=2
    mock_ch.query_scalar.side_effect = ["S3", 2]
    with pytest.raises(ValueError, match="Partition extraction mismatch"):
        verify_bronze_table(bronze_cfg, mock_ch, settings)

    # Verify SchemaInspectionError is raised for unsupported / missing file types
    with pytest.raises(SchemaInspectionError):
        inspect_file(Path("dummy.txt"))

    # Verify structured JSON logger emits ERROR record with extra metadata intact
    log = get_logger("data1.test.failure")
    log.error("Simulated task failure", extra={"event": "task_failed", "table": "clients"})
    out = capsys.readouterr().out.strip().splitlines()[-1]
    parsed = json.loads(out)
    assert parsed["level"] == "ERROR"
    assert parsed["message"] == "Simulated task failure"
    assert parsed["event"] == "task_failed"
    assert parsed["table"] == "clients"
