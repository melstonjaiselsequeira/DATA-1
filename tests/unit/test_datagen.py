"""Unit tests for the DATA-1 wealth-management synthetic ORC generator."""

from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner

from data_generator.cli import main as datagen_cli
from data_generator.config import (
    COLLISION_ACCOUNT_ID,
    COLLISION_CLIENT_ID,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
    ORGANISATIONS,
    PROCESSING_DATES,
)
from data_generator.generator import WealthDataGenerator
from data_generator.orc_writer import ORCWriteError, read_orc_partition, write_orc_partition
from data_generator.partitioning import build_object_key, parse_partition_path
from data_generator.schemas import TABLE_ORDER, TABLE_SCHEMAS
from data_generator.validator import validate_generated_dataset


@pytest.mark.unit
def test_partition_path_builder_and_parser_roundtrip() -> None:
    key = build_object_key("accounts", "org_meridian", "2025-01-04")
    assert key == "source/accounts/organisation_id=org_meridian/processing_date=2025-01-04/data.orc"

    coords = parse_partition_path(key)
    assert coords.source_prefix == "source"
    assert coords.table_name == "accounts"
    assert coords.organisation_id == "org_meridian"
    assert coords.processing_date == "2025-01-04"
    assert coords.filename == "data.orc"

    with pytest.raises(ValueError, match="does not match"):
        parse_partition_path("bad/path/without/partitions.orc")


@pytest.mark.unit
def test_orc_writer_rejects_empty_rows_by_default(tmp_path: Path) -> None:
    with pytest.raises(ORCWriteError, match="Refusing to write empty ORC file"):
        write_orc_partition(tmp_path / "empty.orc", TABLE_SCHEMAS["organisations"], [])


@pytest.mark.unit
@pytest.mark.parametrize("profile", ["small", "demo"])
def test_generator_and_validator_pass_for_both_profiles(tmp_path: Path, profile: str) -> None:
    out_dir = tmp_path / profile
    report = WealthDataGenerator(seed=20250101, profile=profile).generate(out_dir)

    assert len(report.tables) == 11
    assert len(report.organisations) == 3
    assert len(report.processing_dates) == 7
    assert report.files_written == 231
    assert report.total_rows > 0

    val = validate_generated_dataset(out_dir)
    assert val.passed, f"Validation errors: {val.errors}"
    assert val.files_checked == 231
    assert val.tables_found == sorted(TABLE_ORDER)
    assert val.organisations_found == sorted(ORGANISATIONS)
    assert val.dates_found == sorted(PROCESSING_DATES)
    assert val.fk_checks_passed == 39  # 13 tenant-scoped FK rules x 3 organisations
    assert len(val.collision_keys_verified) == 4
    assert val.late_arriving_rows >= 3
    assert val.malformed_test_rows == 3


@pytest.mark.unit
def test_demo_profile_produces_more_rows_than_small(tmp_path: Path) -> None:
    small_report = WealthDataGenerator(seed=20250101, profile="small").generate(tmp_path / "small")
    demo_report = WealthDataGenerator(seed=20250101, profile="demo").generate(tmp_path / "demo")

    assert demo_report.total_rows > small_report.total_rows * 2
    assert demo_report.rows_by_table["holdings"] > small_report.rows_by_table["holdings"]
    assert demo_report.rows_by_table["trades"] > small_report.rows_by_table["trades"]


@pytest.mark.unit
def test_fixed_seed_reproducibility_across_runs(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    rep_a = WealthDataGenerator(seed=20250101, profile="small").generate(dir_a)
    rep_b = WealthDataGenerator(seed=20250101, profile="small").generate(dir_b)

    assert rep_a.rows_by_table == rep_b.rows_by_table
    for tbl in ("clients", "holdings", "transactions", "trades", "statements"):
        rel = build_object_key(tbl, "org_meridian", "2025-01-03")
        rows_a = read_orc_partition(dir_a / rel).to_pylist()
        rows_b = read_orc_partition(dir_b / rel).to_pylist()
        assert rows_a == rows_b


@pytest.mark.unit
def test_deliberate_cross_org_collisions_and_partition_purity(tmp_path: Path) -> None:
    out_dir = tmp_path / "small"
    WealthDataGenerator(seed=20250101, profile="small").generate(out_dir)

    mer_clients = read_orc_partition(
        out_dir / build_object_key("clients", "org_meridian", "2025-01-01")
    )
    van_clients = read_orc_partition(
        out_dir / build_object_key("clients", "org_vanguardia", "2025-01-01")
    )
    assert "organisation_id" not in mer_clients.column_names
    assert "processing_date" not in mer_clients.column_names

    mer_coll = [r for r in mer_clients.to_pylist() if r["client_id"] == COLLISION_CLIENT_ID]
    van_coll = [r for r in van_clients.to_pylist() if r["client_id"] == COLLISION_CLIENT_ID]
    assert len(mer_coll) == 2  # original + same-day duplicate
    assert len(van_coll) == 2
    assert mer_coll[0]["client_name"].strip() != van_coll[0]["client_name"].strip()

    for tbl, col, key in [
        ("accounts", "account_id", COLLISION_ACCOUNT_ID),
        ("portfolios", "portfolio_id", COLLISION_PORTFOLIO_ID),
        ("trades", "trade_id", COLLISION_TRADE_ID),
    ]:
        m_rows = [
            r
            for r in read_orc_partition(
                out_dir / build_object_key(tbl, "org_meridian", "2025-01-01")
            ).to_pylist()
            if r[col] == key
        ]
        v_rows = [
            r
            for r in read_orc_partition(
                out_dir / build_object_key(tbl, "org_vanguardia", "2025-01-01")
            ).to_pylist()
            if r[col] == key
        ]
        assert len(m_rows) >= 1
        assert len(v_rows) >= 1


@pytest.mark.unit
def test_cli_generate_and_validate_commands(tmp_path: Path) -> None:
    out_dir = tmp_path / "cli_out"
    runner = CliRunner()

    gen_res = runner.invoke(
        datagen_cli,
        ["generate", "--profile", "small", "--output-dir", str(out_dir)],
    )
    assert gen_res.exit_code == 0, gen_res.output
    assert "Validation PASSED" in gen_res.output

    val_res = runner.invoke(datagen_cli, ["validate", "--input-dir", str(out_dir)])
    assert val_res.exit_code == 0, val_res.output
    assert '"passed": true' in val_res.output


@pytest.mark.unit
def test_generator_rejects_unknown_profile_and_validator_flags_corrupt_orc(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unknown dataset profile"):
        WealthDataGenerator(seed=20250101, profile="nonexistent")

    bad_dir = tmp_path / "corrupt_ds"
    bad_file = (
        bad_dir
        / "source"
        / "organisations"
        / "organisation_id=org_meridian"
        / "processing_date=2025-01-01"
        / "data.orc"
    )
    bad_file.parent.mkdir(parents=True, exist_ok=True)
    bad_file.write_bytes(b"NOT_AN_ORC_FILE")

    val = validate_generated_dataset(bad_dir)
    assert val.passed is False
    assert any("Unreadable ORC file" in err for err in val.errors)
