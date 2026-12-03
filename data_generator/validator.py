"""Comprehensive validation engine for generated synthetic ORC datasets.

Verifies all structural, schema, partition, relational, tenant-isolation,
collision, history, duplicate, and data-quality invariants directly by reading
the generated Apache ORC files.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from data_generator.config import (
    COLLISION_ACCOUNT_ID,
    COLLISION_CLIENT_ID,
    COLLISION_ORGS,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
    ORGANISATIONS,
    PROCESSING_DATES,
)
from data_generator.orc_writer import read_orc_partition
from data_generator.partitioning import parse_partition_path
from data_generator.schemas import TABLE_ORDER, TABLE_SCHEMAS
from src.common.logging_utils import get_logger

logger = get_logger(__name__)


class DatasetValidationError(Exception):
    """Raised when one or more dataset validation checks fail."""

    def __init__(self, errors: list[str]) -> None:
        self.errors = errors
        super().__init__(
            f"Dataset validation failed with {len(errors)} error(s):\n- "
            + "\n- ".join(errors)
        )


@dataclass
class ValidationReport:
    root_dir: Path
    files_checked: int = 0
    total_rows: int = 0
    tables_found: list[str] = field(default_factory=list)
    organisations_found: list[str] = field(default_factory=list)
    dates_found: list[str] = field(default_factory=list)
    rows_by_table: dict[str, int] = field(default_factory=dict)
    collision_keys_verified: list[str] = field(default_factory=list)
    duplicate_scenarios_verified: dict[str, int] = field(default_factory=dict)
    history_scenarios_verified: dict[str, int] = field(default_factory=dict)
    late_arriving_rows: int = 0
    malformed_test_rows: int = 0
    fk_checks_passed: int = 0
    errors: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return len(self.errors) == 0


def validate_generated_dataset(root_dir: str | Path) -> ValidationReport:
    """Read and validate all generated ORC partitions under root_dir."""
    root = Path(root_dir)
    report = ValidationReport(root_dir=root)
    if not root.exists():
        report.errors.append(f"Dataset root directory does not exist: {root}")
        return report

    orc_files = sorted(root.rglob("*.orc"))
    if not orc_files:
        report.errors.append(f"No .orc files found under {root}")
        return report

    tables_seen: set[str] = set()
    orgs_seen: set[str] = set()
    dates_seen: set[str] = set()
    rows_by_table: dict[str, int] = defaultdict(int)

    # In-memory index per (table, org) -> list of (processing_date, row_dict)
    records: dict[tuple[str, str], list[tuple[str, dict[str, Any]]]] = defaultdict(list)

    for orc_path in orc_files:
        rel = orc_path.relative_to(root)
        try:
            coords = parse_partition_path(rel)
        except ValueError as exc:
            report.errors.append(str(exc))
            continue

        if coords.table_name not in TABLE_SCHEMAS:
            report.errors.append(f"Unexpected table '{coords.table_name}' at '{rel}'")
            continue

        tables_seen.add(coords.table_name)
        orgs_seen.add(coords.organisation_id)
        dates_seen.add(coords.processing_date)

        # Read ORC and verify schema, types, partition purity, and non-emptiness
        try:
            arrow_tbl = read_orc_partition(orc_path)
        except Exception as exc:  # noqa: BLE001
            report.errors.append(f"Unreadable ORC file '{rel}': {exc}")
            continue

        expected_schema = TABLE_SCHEMAS[coords.table_name]
        if arrow_tbl.num_rows == 0:
            report.errors.append(f"Empty ORC file (0 rows): '{rel}'")

        actual_cols = [(f.name, f.type) for f in arrow_tbl.schema]
        expected_cols = [(f.name, f.type) for f in expected_schema]
        if actual_cols != expected_cols:
            report.errors.append(
                f"Schema mismatch in '{rel}': expected {expected_cols}, got {actual_cols}"
            )
            continue

        if "organisation_id" in arrow_tbl.column_names or "processing_date" in arrow_tbl.column_names:
            report.errors.append(
                f"Partition columns must not be embedded in ORC payload: '{rel}'"
            )

        report.files_checked += 1
        report.total_rows += arrow_tbl.num_rows
        rows_by_table[coords.table_name] += arrow_tbl.num_rows
        for row in arrow_tbl.to_pylist():
            records[(coords.table_name, coords.organisation_id)].append(
                (coords.processing_date, row)
            )

    report.tables_found = sorted(tables_seen)
    report.organisations_found = sorted(orgs_seen)
    report.dates_found = sorted(dates_seen)
    report.rows_by_table = dict(sorted(rows_by_table.items()))

    # 1. Scale checks (>=10 tables, 3 orgs, 7 dates, 231 files)
    if len(tables_seen) < 10 or set(TABLE_ORDER) != tables_seen:
        report.errors.append(
            f"Expected all 11 tables {list(TABLE_ORDER)}, found {sorted(tables_seen)}"
        )
    if set(ORGANISATIONS) != orgs_seen:
        report.errors.append(
            f"Expected 3 organisations {list(ORGANISATIONS)}, found {sorted(orgs_seen)}"
        )
    if set(PROCESSING_DATES) != dates_seen:
        report.errors.append(
            f"Expected 7 processing dates {list(PROCESSING_DATES)}, found {sorted(dates_seen)}"
        )
    expected_files = len(TABLE_ORDER) * len(ORGANISATIONS) * len(PROCESSING_DATES)
    if report.files_checked != expected_files:
        report.errors.append(
            f"Expected {expected_files} ORC files, checked {report.files_checked}"
        )

    # 2. Tenant-scoped referential integrity checks
    fk_specs: list[tuple[str, str, str, str, bool]] = [
        ("clients", "advisor_id", "advisors", "advisor_id", False),
        ("accounts", "client_id", "clients", "client_id", False),
        ("accounts", "fee_schedule_id", "fee_schedules", "fee_schedule_id", False),
        ("portfolios", "account_id", "accounts", "account_id", False),
        ("holdings", "portfolio_id", "portfolios", "portfolio_id", False),
        ("holdings", "security_id", "securities", "security_id", False),
        ("transactions", "account_id", "accounts", "account_id", False),
        ("transactions", "portfolio_id", "portfolios", "portfolio_id", False),
        ("transactions", "security_id", "securities", "security_id", True),
        ("trades", "account_id", "accounts", "account_id", False),
        ("trades", "portfolio_id", "portfolios", "portfolio_id", False),
        ("trades", "security_id", "securities", "security_id", False),
        ("statements", "account_id", "accounts", "account_id", False),
    ]

    for org_id in ORGANISATIONS:
        pk_sets: dict[tuple[str, str], set[str]] = {}
        for tbl, pk in [
            ("advisors", "advisor_id"),
            ("clients", "client_id"),
            ("fee_schedules", "fee_schedule_id"),
            ("accounts", "account_id"),
            ("portfolios", "portfolio_id"),
            ("securities", "security_id"),
        ]:
            pk_sets[(tbl, pk)] = {
                str(r[pk]) for _, r in records[(tbl, org_id)] if r.get(pk)
            }

        for child_tbl, child_fk, parent_tbl, parent_pk, nullable in fk_specs:
            valid_parents = pk_sets[(parent_tbl, parent_pk)]
            orphans = 0
            for _, row in records[(child_tbl, org_id)]:
                # Skip designated malformed blank-key transaction test rows
                if child_tbl == "transactions" and row.get("transaction_id") == "":
                    continue
                val = row.get(child_fk)
                if val is None and nullable:
                    continue
                if val not in valid_parents:
                    orphans += 1
            if orphans > 0:
                report.errors.append(
                    f"Referential integrity violation in {org_id}: "
                    f"{child_tbl}.{child_fk} -> {parent_tbl}.{parent_pk} has {orphans} orphan(s)"
                )
            else:
                report.fk_checks_passed += 1

    # 3. Deliberate cross-organisation collision verification
    collision_specs = [
        ("clients", "client_id", COLLISION_CLIENT_ID, "client_name"),
        ("accounts", "account_id", COLLISION_ACCOUNT_ID, "account_type"),
        ("portfolios", "portfolio_id", COLLISION_PORTFOLIO_ID, "portfolio_name"),
        ("trades", "trade_id", COLLISION_TRADE_ID, "side"),
    ]
    org_a, org_b = COLLISION_ORGS
    for tbl, key_col, key_val, diff_col in collision_specs:
        a_rows = [r for _, r in records[(tbl, org_a)] if r[key_col] == key_val]
        b_rows = [r for _, r in records[(tbl, org_b)] if r[key_col] == key_val]
        if not a_rows or not b_rows:
            report.errors.append(
                f"Missing collision key '{key_val}' in {tbl} across {COLLISION_ORGS}"
            )
            continue
        if str(a_rows[0][diff_col]).strip() == str(b_rows[0][diff_col]).strip():
            report.errors.append(
                f"Collision key '{key_val}' in {tbl} must differ on '{diff_col}' between {org_a} and {org_b}"
            )
        else:
            report.collision_keys_verified.append(f"{tbl}:{key_val}")

    # 4. Duplicate scenarios verification (same-day & cross-day)
    dup_checks = [
        ("clients", "client_id"),
        ("accounts", "account_id"),
        ("holdings", "holding_id"),
        ("transactions", "transaction_id"),
        ("trades", "trade_id"),
    ]
    for tbl, key_col in dup_checks:
        dup_keys = 0
        for org_id in ORGANISATIONS:
            counts: dict[str, int] = defaultdict(int)
            for _, r in records[(tbl, org_id)]:
                k = r[key_col]
                if k:
                    counts[k] += 1
            dup_keys += sum(1 for c in counts.values() if c > 1)
        if dup_keys == 0:
            report.errors.append(f"No duplicate business keys found in '{tbl}'")
        report.duplicate_scenarios_verified[tbl] = dup_keys

    # 5. Historical attribute change scenarios verification
    history_checks = [
        ("clients", "client_id", "risk_profile"),
        ("accounts", "account_id", "status"),
        ("portfolios", "portfolio_id", "strategy_type"),
        ("trades", "trade_id", "status"),
        ("fee_schedules", "fee_schedule_id", "annual_fee_bps"),
        ("securities", "security_id", "reference_price"),
    ]
    for tbl, key_col, attr_col in history_checks:
        entities_with_changes = 0
        for org_id in ORGANISATIONS:
            vals_by_key: dict[str, set[Any]] = defaultdict(set)
            for _, r in records[(tbl, org_id)]:
                vals_by_key[r[key_col]].add(r[attr_col])
            entities_with_changes += sum(1 for vs in vals_by_key.values() if len(vs) > 1)
        if entities_with_changes == 0:
            report.errors.append(
                f"No historical changes observed on {tbl}.{attr_col}"
            )
        report.history_scenarios_verified[f"{tbl}.{attr_col}"] = entities_with_changes

    # 6. Late-arriving & data-quality edge cases
    late_txns = 0
    malformed_txns = 0
    null_sec_txns = 0
    for org_id in ORGANISATIONS:
        for proc_date, r in records[("transactions", org_id)]:
            if r["transaction_id"] == "":
                malformed_txns += 1
            if r["transaction_date"] < proc_date and r["transaction_id"] != "":
                late_txns += 1
            if r["security_id"] is None and r["transaction_id"] != "":
                null_sec_txns += 1
    report.late_arriving_rows = late_txns
    report.malformed_test_rows = malformed_txns

    if late_txns == 0:
        report.errors.append("No late-arriving transactions found (transaction_date < processing_date)")
    if malformed_txns != len(ORGANISATIONS):
        report.errors.append(
            f"Expected {len(ORGANISATIONS)} designated malformed test transaction rows, found {malformed_txns}"
        )
    if null_sec_txns == 0:
        report.errors.append("No optional-NULL security_id cash transactions found")

    logger.info(
        "Synthetic dataset validation finished",
        extra={
            "structured": {
                "passed": report.passed,
                "files_checked": report.files_checked,
                "total_rows": report.total_rows,
                "fk_checks_passed": report.fk_checks_passed,
                "error_count": len(report.errors),
            }
        },
    )
    return report
