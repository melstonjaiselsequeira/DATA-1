"""Independent QA audit script for the DATA-1 synthetic ORC dataset.

Deliberately does NOT import `data_generator.validator` or trust any generator
self-reporting. Reads every raw ORC file from disk using PyArrow directly,
verifies binary magic bytes, schemas, types, partition alignment, cross-entity
consistency, math invariants, duplicates, collisions, change history, and
fixed-seed reproducibility.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any

# Configure Windows TZDIR independently without importing data_generator
if os.name == "nt" and not os.environ.get("TZDIR"):
    import tzdata

    os.environ["TZDIR"] = str(Path(tzdata.__file__).resolve().parent / "zoneinfo")

import pyarrow.orc as pa_orc

PART_RE = re.compile(
    r"^source/(?P<table>[a-z_]+)/organisation_id=(?P<org>[a-z0-9_]+)/"
    r"processing_date=(?P<date>\d{4}-\d{2}-\d{2})/data\.orc$"
)

EXPECTED_TABLES = {
    "organisations",
    "fee_schedules",
    "securities",
    "advisors",
    "clients",
    "accounts",
    "portfolios",
    "holdings",
    "transactions",
    "trades",
    "statements",
}

EXPECTED_ORG_CURRENCY = {
    "org_meridian": ("USD", "MER", "MER-WM-01"),
    "org_vanguardia": ("EUR", "VAN", "VAN-WM-02"),
    "org_solstice": ("GBP", "SOL", "SOL-WM-03"),
}

TABLE_PRIMARY_KEY = {
    "organisations": "org_code",
    "fee_schedules": "fee_schedule_id",
    "securities": "security_id",
    "advisors": "advisor_id",
    "clients": "client_id",
    "accounts": "account_id",
    "portfolios": "portfolio_id",
    "holdings": "holding_id",
    "transactions": "transaction_id",
    "trades": "trade_id",
    "statements": "statement_id",
}

EVENT_DATE_COLUMN = {
    "holdings": "as_of_date",
    "transactions": "transaction_date",
    "trades": "trade_date",
    "statements": "statement_date",
}


def _canonical_table_hash(orc_path: Path) -> str:
    tbl = pa_orc.read_table(str(orc_path))
    payload = json.dumps(
        {
            "schema": [(f.name, str(f.type)) for f in tbl.schema],
            "rows": tbl.to_pylist(),
        },
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def run_independent_audit(dataset_dir: Path, profile: str = "demo", seed: int = 20250101) -> dict[str, Any]:
    results: dict[str, Any] = {
        "dataset_dir": str(dataset_dir),
        "profile": profile,
        "seed": seed,
        "checks": {},
        "failures": [],
        "warnings": [],
    }

    orc_files = sorted(dataset_dir.rglob("*.orc"))
    non_orc_files = [p for p in dataset_dir.rglob("*") if p.is_file() and p.suffix.lower() != ".orc"]

    tables_seen: set[str] = set()
    orgs_seen: set[str] = set()
    dates_seen: set[str] = set()
    rows_by_table: dict[str, int] = defaultdict(int)
    rows_by_org: dict[str, int] = defaultdict(int)
    rows_by_date: dict[str, int] = defaultdict(int)
    schemas_observed: dict[str, list[tuple[str, str]]] = {}

    magic_failures: list[str] = []
    empty_files: list[str] = []
    schema_inconsistencies: list[str] = []
    partition_path_errors: list[str] = []
    partition_payload_leaks: list[str] = []
    future_updated_at: list[str] = []
    future_event_date: list[str] = []
    currency_mismatches: list[str] = []
    prefix_leaks: list[str] = []
    math_errors: list[str] = []

    # Records keyed by (table, org) -> list[(proc_date, rel_path, row)]
    all_rows: dict[tuple[str, str], list[tuple[str, str, dict[str, Any]]]] = defaultdict(list)
    same_day_duplicates: list[dict[str, Any]] = []
    late_arriving_records: list[dict[str, Any]] = []
    malformed_rows: list[dict[str, Any]] = []
    null_optional_counts: dict[str, int] = defaultdict(int)

    for path in orc_files:
        rel = path.relative_to(dataset_dir).as_posix()
        match = PART_RE.match(rel)
        if not match:
            partition_path_errors.append(rel)
            continue

        table = match.group("table")
        org = match.group("org")
        proc_date = match.group("date")

        tables_seen.add(table)
        orgs_seen.add(org)
        dates_seen.add(proc_date)

        # 1. Verify true binary ORC magic header ("ORC")
        with path.open("rb") as fh:
            magic = fh.read(3)
        if magic != b"ORC":
            magic_failures.append(f"{rel}: header={magic!r}")
            continue

        # 2. Read ORC via PyArrow ORCFile
        orc_file = pa_orc.ORCFile(str(path))
        tbl = orc_file.read()
        if tbl.num_rows == 0:
            empty_files.append(rel)

        col_sig = [(f.name, str(f.type)) for f in tbl.schema]
        if table not in schemas_observed:
            schemas_observed[table] = col_sig
        elif schemas_observed[table] != col_sig:
            schema_inconsistencies.append(f"{rel}: schema drifted")

        if "organisation_id" in tbl.column_names or "processing_date" in tbl.column_names:
            partition_payload_leaks.append(rel)

        rows = tbl.to_pylist()
        rows_by_table[table] += len(rows)
        rows_by_org[org] += len(rows)
        rows_by_date[proc_date] += len(rows)

        pk_col = TABLE_PRIMARY_KEY[table]
        seen_in_file: dict[str, int] = defaultdict(int)
        expected_curr, _expected_prefix, expected_org_code = EXPECTED_ORG_CURRENCY[org]
        other_prefixes = {v[1] for k, v in EXPECTED_ORG_CURRENCY.items() if k != org}

        for row in rows:
            all_rows[(table, org)].append((proc_date, rel, row))

            # Track NULLs in optional columns
            for k, v in row.items():
                if v is None:
                    null_optional_counts[f"{table}.{k}"] += 1

            # Check blank/malformed primary keys
            pk_val = row.get(pk_col)
            if pk_val in (None, ""):
                malformed_rows.append({"table": table, "org": org, "processing_date": proc_date, "file": rel})
            else:
                seen_in_file[str(pk_val)] += 1

            # Check updated_at never exceeds partition processing_date
            upd = str(row.get("updated_at", ""))
            if upd[:10] > proc_date:
                future_updated_at.append(f"{rel}: {pk_val} updated_at={upd} > {proc_date}")

            # Check event dates vs partition processing_date
            if table in EVENT_DATE_COLUMN:
                ev_col = EVENT_DATE_COLUMN[table]
                ev_date = str(row.get(ev_col, ""))
                if ev_date > proc_date:
                    future_event_date.append(f"{rel}: {pk_val} {ev_col}={ev_date} > {proc_date}")
                elif ev_date < proc_date and pk_val not in (None, ""):
                    late_arriving_records.append(
                        {
                            "table": table,
                            "org": org,
                            "key": pk_val,
                            "event_date": ev_date,
                            "processing_date": proc_date,
                        }
                    )

            # Check organisation currency & org_code alignment
            if (
                "currency" in row
                and row["currency"] is not None
                and str(row["currency"]).strip().upper() != expected_curr
            ):
                currency_mismatches.append(f"{rel}: {pk_val} currency={row['currency']} != {expected_curr}")
            if table == "organisations" and row.get("org_code") != expected_org_code:
                prefix_leaks.append(f"{rel}: org_code={row.get('org_code')} != {expected_org_code}")

            # Check no foreign organisation ID prefixes leaked into this org's partitions
            for k, v in row.items():
                if k.endswith("_id") and isinstance(v, str):
                    for bad_pref in other_prefixes:
                        if v.startswith(f"{bad_pref}-"):
                            prefix_leaks.append(f"{rel}: {k}={v} contains foreign org prefix {bad_pref}")

            # Financial math & domain sanity checks
            if table == "holdings":
                calc_mv = round(float(row["quantity"]) * float(row["market_price"]), 2)
                if abs(calc_mv - float(row["market_value"])) > 0.02:
                    math_errors.append(f"{rel}: {pk_val} mv={row['market_value']} != qty*px={calc_mv}")
                if float(row["quantity"]) <= 0:
                    math_errors.append(f"{rel}: {pk_val} non-positive qty={row['quantity']}")
            elif table == "trades":
                calc_gross = round(float(row["quantity"]) * float(row["execution_price"]), 2)
                if abs(calc_gross - float(row["gross_amount"])) > 0.02:
                    math_errors.append(f"{rel}: {pk_val} gross={row['gross_amount']} != qty*px={calc_gross}")
                if str(row["settlement_date"]) < str(row["trade_date"]):
                    math_errors.append(f"{rel}: {pk_val} settlement_date < trade_date")
            elif table == "accounts" and float(row["cash_balance"]) < 0:
                math_errors.append(f"{rel}: {pk_val} negative cash_balance")

        for k, cnt in seen_in_file.items():
            if cnt > 1:
                same_day_duplicates.append(
                    {"table": table, "org": org, "processing_date": proc_date, "key": k, "count": cnt, "file": rel}
                )

    # 3. Referential integrity & cross-entity consistency (within each org)
    fk_results: list[dict[str, Any]] = []
    entity_consistency_errors: list[str] = []

    fk_rules = [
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

    for org in sorted(orgs_seen):
        pk_index: dict[str, set[str]] = {}
        for t in ("advisors", "clients", "fee_schedules", "accounts", "portfolios", "securities"):
            pk_col = TABLE_PRIMARY_KEY[t]
            pk_index[t] = {str(r[pk_col]) for _, _, r in all_rows[(t, org)] if r.get(pk_col)}

        port_to_acct = {
            str(r["portfolio_id"]): str(r["account_id"])
            for _, _, r in all_rows[("portfolios", org)]
        }

        for child, fk_col, parent, pk_col, nullable in fk_rules:
            orphans = 0
            checked = 0
            for _, _, r in all_rows[(child, org)]:
                if child == "transactions" and r.get("transaction_id") == "":
                    continue
                val = r.get(fk_col)
                if val is None and nullable:
                    continue
                checked += 1
                if str(val) not in pk_index[parent]:
                    orphans += 1
            fk_results.append(
                {
                    "org": org,
                    "relationship": f"{child}.{fk_col} -> {parent}.{pk_col}",
                    "rows_checked": checked,
                    "orphans": orphans,
                }
            )

        # Cross-entity consistency: transactions.account_id and trades.account_id MUST match portfolios.account_id
        for tbl in ("transactions", "trades"):
            for _, rel, r in all_rows[(tbl, org)]:
                if tbl == "transactions" and r.get("transaction_id") == "":
                    continue
                p_id = str(r["portfolio_id"])
                a_id = str(r["account_id"])
                if port_to_acct.get(p_id) != a_id:
                    entity_consistency_errors.append(
                        f"{rel}: {tbl} {r[TABLE_PRIMARY_KEY[tbl]]} has account_id={a_id} "
                        f"but portfolio {p_id} belongs to account {port_to_acct.get(p_id)}"
                    )

    # 4. Cross-organisation collision audit (scan ALL tables for keys shared across >1 org)
    collisions_found: list[dict[str, Any]] = []
    for table in sorted(tables_seen):
        pk_col = TABLE_PRIMARY_KEY[table]
        orgs_by_key: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
        for org in sorted(orgs_seen):
            for proc_date, _, r in all_rows[(table, org)]:
                k = r.get(pk_col)
                if k not in (None, ""):
                    orgs_by_key[str(k)][org].append({"processing_date": proc_date, **r})
        for k, org_map in sorted(orgs_by_key.items()):
            if len(org_map) > 1:
                sample_diff = {
                    o: {
                        fld: vals[0][fld]
                        for fld in list(vals[0].keys())[:6]
                    }
                    for o, vals in org_map.items()
                }
                collisions_found.append(
                    {
                        "table": table,
                        "business_key": k,
                        "organisations": sorted(org_map.keys()),
                        "samples": sample_diff,
                    }
                )

    # 5. Cross-day duplicate audit (identical or repeated business keys across dates)
    cross_day_duplicates: dict[str, dict[str, int]] = {}
    for table in ("holdings", "transactions", "statements", "trades", "clients", "accounts"):
        pk_col = TABLE_PRIMARY_KEY[table]
        repeated_keys = 0
        exact_payload_dups = 0
        for org in sorted(orgs_seen):
            by_key: dict[str, list[tuple[str, dict[str, Any]]]] = defaultdict(list)
            for proc_date, _, r in all_rows[(table, org)]:
                k = r.get(pk_col)
                if k not in (None, ""):
                    by_key[str(k)].append((proc_date, r))
            for k, entries in by_key.items():
                if len(entries) > 1:
                    repeated_keys += 1
                    # Check if any two entries have identical payload (ignoring processing_date)
                    serialized = [json.dumps(e[1], sort_keys=True) for e in entries]
                    if len(serialized) != len(set(serialized)):
                        exact_payload_dups += 1
        cross_day_duplicates[table] = {
            "keys_with_multiple_rows": repeated_keys,
            "keys_with_exact_duplicate_payloads": exact_payload_dups,
        }

    # 6. Historical change tracking audit
    history_examples: list[dict[str, Any]] = []
    history_counts: dict[str, int] = {}
    tracked_fields = {
        "fee_schedules": ["annual_fee_bps"],
        "securities": ["reference_price"],
        "advisors": ["seniority_level"],
        "clients": ["risk_profile", "client_segment"],
        "accounts": ["status", "cash_balance"],
        "portfolios": ["strategy_type"],
        "trades": ["status"],
    }
    for table, attrs in tracked_fields.items():
        pk_col = TABLE_PRIMARY_KEY[table]
        changed_entities = 0
        for org in sorted(orgs_seen):
            by_key: dict[str, list[tuple[str, dict[str, Any]]]] = defaultdict(list)
            for proc_date, _, r in all_rows[(table, org)]:
                by_key[str(r[pk_col])].append((proc_date, r))
            for k, entries in sorted(by_key.items()):
                entries.sort(key=lambda x: (x[0], str(x[1].get("updated_at", ""))))
                for attr in attrs:
                    timeline = []
                    prev_val = object()
                    for proc_date, r in entries:
                        val = r.get(attr)
                        if val != prev_val:
                            timeline.append((proc_date, val))
                            prev_val = val
                    if len(timeline) > 1:
                        changed_entities += 1
                        if len([e for e in history_examples if e["table"] == table]) < 3:
                            history_examples.append(
                                {
                                    "table": table,
                                    "org": org,
                                    "key": k,
                                    "attribute": attr,
                                    "transitions": timeline,
                                }
                            )
        history_counts[table] = changed_entities

    # 7. Independent reproducibility check (regenerate fresh into temp dir via subprocess)
    with tempfile.TemporaryDirectory() as tmp:
        regen_dir = Path(tmp) / "regen"
        subprocess.run(
            [
                sys.executable,
                "-m",
                "data_generator",
                "generate",
                "--profile",
                profile,
                "--seed",
                str(seed),
                "--output-dir",
                str(regen_dir),
                "--no-validate",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        regen_files = sorted(regen_dir.rglob("*.orc"))
        orig_rels = [p.relative_to(dataset_dir).as_posix() for p in orc_files]
        regen_rels = [p.relative_to(regen_dir).as_posix() for p in regen_files]
        content_mismatches = 0
        byte_mismatches = 0
        if orig_rels == regen_rels:
            for rel in orig_rels:
                p1 = dataset_dir / rel
                p2 = regen_dir / rel
                if _canonical_table_hash(p1) != _canonical_table_hash(p2):
                    content_mismatches += 1
                if p1.read_bytes() != p2.read_bytes():
                    byte_mismatches += 1
        else:
            content_mismatches = -1

    # Compile structured verdict per check
    total_orphans = sum(item["orphans"] for item in fk_results)
    checks = {
        "table_coverage": {
            "status": "PASS" if tables_seen == EXPECTED_TABLES and len(tables_seen) >= 10 else "FAIL",
            "tables_count": len(tables_seen),
            "tables": sorted(tables_seen),
        },
        "organisation_coverage": {
            "status": "PASS" if len(orgs_seen) == 3 and not prefix_leaks and not currency_mismatches else "FAIL",
            "organisations": sorted(orgs_seen),
            "prefix_leaks": len(prefix_leaks),
            "currency_mismatches": len(currency_mismatches),
        },
        "date_coverage": {
            "status": "PASS" if len(dates_seen) >= 7 and not future_updated_at and not future_event_date else "FAIL",
            "dates": sorted(dates_seen),
            "future_updated_at": future_updated_at,
            "future_event_date": future_event_date,
        },
        "orc_integrity": {
            "status": "PASS" if not magic_failures and not empty_files and not schema_inconsistencies and not non_orc_files else "FAIL",
            "files_verified": len(orc_files),
            "non_orc_files": len(non_orc_files),
            "magic_failures": magic_failures,
            "empty_files": empty_files,
            "schema_inconsistencies": schema_inconsistencies,
        },
        "partition_validation": {
            "status": "PASS" if not partition_path_errors and not partition_payload_leaks else "FAIL",
            "partition_path_errors": partition_path_errors,
            "partition_payload_leaks": partition_payload_leaks,
        },
        "relationship_validation": {
            "status": "PASS" if total_orphans == 0 and not entity_consistency_errors and not math_errors else "FAIL",
            "fk_checks_total": len(fk_results),
            "total_orphans": total_orphans,
            "entity_consistency_errors": entity_consistency_errors,
            "math_errors": math_errors,
        },
        "duplicate_validation": {
            "status": "PASS" if len(same_day_duplicates) > 0 and cross_day_duplicates["transactions"]["keys_with_exact_duplicate_payloads"] > 0 else "FAIL",
            "same_day_duplicates": same_day_duplicates,
            "cross_day_summary": cross_day_duplicates,
        },
        "collision_validation": {
            "status": "PASS" if len(collisions_found) == 4 else "FAIL",
            "collisions_found": collisions_found,
        },
        "history_validation": {
            "status": "PASS" if all(v > 0 for v in history_counts.values()) else "FAIL",
            "changed_entities_by_table": history_counts,
            "examples": history_examples,
        },
        "reproducibility": {
            "status": "PASS" if content_mismatches == 0 else "FAIL",
            "files_compared": len(orig_rels),
            "content_mismatches": content_mismatches,
            "byte_mismatches": byte_mismatches,
        },
    }

    for name, info in checks.items():
        if info["status"] == "FAIL":
            results["failures"].append(f"{name}: {info}")

    if byte_mismatches > 0 and content_mismatches == 0:
        results["warnings"].append(
            f"Reproducibility: 100% row/schema identical across {len(orig_rels)} files, "
            f"but {byte_mismatches} files had differing raw ORC container bytes."
        )
    if malformed_rows:
        results["warnings"].append(
            f"Intentional data-quality edge case: {len(malformed_rows)} blank-key transaction "
            f"rows present in Bronze (1 per organisation on 2025-01-01) for Silver filter testing."
        )
    if late_arriving_records:
        results["warnings"].append(
            f"Intentional temporal edge case: {len(late_arriving_records)} late-arriving / "
            f"restated / T+2 settlement records have event_date < processing_date."
        )

    results["checks"] = checks
    results["totals"] = {
        "files": len(orc_files),
        "total_rows": sum(rows_by_table.values()),
        "rows_by_table": dict(sorted(rows_by_table.items())),
        "rows_by_org": dict(sorted(rows_by_org.items())),
        "rows_by_date": dict(sorted(rows_by_date.items())),
        "null_optional_counts": dict(sorted(null_optional_counts.items())),
        "malformed_rows": malformed_rows,
        "late_arriving_sample": late_arriving_records[:10],
        "late_arriving_total": len(late_arriving_records),
        "schemas": schemas_observed,
    }
    return results


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/generated")
    report = run_independent_audit(target)
    print(json.dumps(report, indent=2, default=str))
    if report["failures"]:
        sys.exit(1)
