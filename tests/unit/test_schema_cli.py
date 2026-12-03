"""Unit tests for the standalone Schema Auto-Configuration CLI (`schema_cli/`)."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pa_parquet
import pytest
from click.testing import CliRunner

from data_generator.generator import WealthDataGenerator
from data_generator.partitioning import build_object_key
from schema_cli.cli import main as schema_cli
from src.config_engine.loader import load_bronze_config


@pytest.mark.unit
def test_schema_cli_inspects_wealth_orc_and_outputs_valid_bronze_yaml(tmp_path: Path) -> None:
    ds_dir = tmp_path / "ds"
    WealthDataGenerator(seed=20250101, profile="small").generate(ds_dir)
    orc_file = ds_dir / build_object_key("clients", "org_meridian", "2025-01-01")
    out_yaml = tmp_path / "draft_clients.yaml"

    runner = CliRunner()
    res = runner.invoke(schema_cli, [str(orc_file), "--output", str(out_yaml)])
    assert res.exit_code == 0, res.output
    assert out_yaml.exists()

    raw = out_yaml.read_text(encoding="utf-8")
    assert "REVIEW REQUIRED" in raw
    assert "Partition path found  : True" in raw

    parsed = load_bronze_config(out_yaml)
    assert parsed.table_name == "clients"
    assert parsed.path_prefix == "source/clients"
    assert any(c.inferred for c in parsed.columns)
    assert any(c.review_note and "whitespace" in c.review_note.lower() for c in parsed.columns)


@pytest.mark.unit
def test_schema_cli_supports_csv_parquet_and_marks_low_confidence_null_columns(
    tmp_path: Path,
) -> None:
    csv_file = tmp_path / "custodian_feed.csv"
    csv_file.write_text(
        "record_id,as_of_date,market_val,empty_col\n"
        "R1,2025-01-01,12500.50,\n"
        "R2,2025-01-02,15000.00,\n",
        encoding="utf-8",
    )
    out_yaml = tmp_path / "draft_feed.yaml"

    runner = CliRunner()
    res = runner.invoke(schema_cli, [str(csv_file), "-o", str(out_yaml)])
    assert res.exit_code == 0, res.output
    text = out_yaml.read_text(encoding="utf-8")
    assert "Partition path found  : False" in text

    parsed = load_bronze_config(out_yaml)
    empty_col = next(c for c in parsed.columns if c.name == "empty_col")
    assert empty_col.confidence == "low"
    assert empty_col.review_note and "REVIEW REQUIRED" in empty_col.review_note

    pq_file = tmp_path / "sample.parquet"
    pa_parquet.write_table(pa.table({"id": ["A1"], "qty": [10]}), str(pq_file))
    pq_res = runner.invoke(schema_cli, [str(pq_file)])
    assert pq_res.exit_code == 0
    assert "table_name: sample" in pq_res.output


@pytest.mark.unit
def test_schema_cli_returns_helpful_errors_on_bad_inputs(tmp_path: Path) -> None:
    runner = CliRunner()

    missing = runner.invoke(schema_cli, [str(tmp_path / "nope.orc")])
    assert missing.exit_code != 0
    assert "does not exist" in missing.output

    bad_ext = tmp_path / "notes.txt"
    bad_ext.write_text("plain text", encoding="utf-8")
    unsupported = runner.invoke(schema_cli, [str(bad_ext)])
    assert unsupported.exit_code != 0
    assert "Unsupported file extension" in unsupported.output

    corrupt = tmp_path / "broken.orc"
    corrupt.write_bytes(b"BAD_ORC_PAYLOAD")
    corrupt_res = runner.invoke(schema_cli, [str(corrupt)])
    assert corrupt_res.exit_code != 0
    assert "Failed to read schema" in corrupt_res.output


@pytest.mark.unit
def test_schema_cli_matches_all_11_curated_bronze_configs(tmp_path: Path) -> None:
    ds_dir = tmp_path / "wealth_orc"
    WealthDataGenerator(seed=20250101, profile="small").generate(ds_dir)
    bronze_dir = Path(__file__).resolve().parents[2] / "configs" / "bronze"

    runner = CliRunner()
    curated_files = sorted(bronze_dir.glob("*.yaml"))
    assert len(curated_files) == 11

    for curated_path in curated_files:
        curated = load_bronze_config(curated_path)
        orc_path = ds_dir / build_object_key(curated.table_name, "org_meridian", "2025-01-01")
        out_path = tmp_path / f"draft_{curated.table_name}.yaml"

        res = runner.invoke(schema_cli, [str(orc_path), "-o", str(out_path)])
        assert res.exit_code == 0, f"CLI failed on {curated.table_name}: {res.output}"

        draft = load_bronze_config(out_path)
        assert draft.table_name == curated.table_name
        assert draft.path_prefix == curated.path_prefix
        assert [(c.name, c.type) for c in draft.columns] == [
            (c.name, c.type) for c in curated.columns
        ]
