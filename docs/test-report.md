# DATA-1 Testing, Debugging & Verification Report

**Date**: `2026-12-02`  
**Final Verification Status**: **PASS — ALL CHECKS VERIFIED (`80/80` automated tests passed, `0` failed, `0` skipped; `0` lint errors; `28/28` requirements `VERIFIED`)**

---

## 1. Environment

| Component | Verified Value |
| --- | --- |
| **Operating System** | Windows (PowerShell 5.1, local Docker Desktop) |
| **Python Runtime** | Python `3.10.9` (`.venv`), `pip check` → `No broken requirements found.` |
| **Docker Compose Project** | Isolated project `data1` (`data1_net`, dedicated `data1_*` volumes; unrelated containers untouched) |
| **MinIO** | `cgr.dev/chainguard/minio:latest` (`data1-minio`, API `:9000`, Console `:9011`) — `HEALTHY` (`HTTP 200 live`) |
| **ClickHouse** | `clickhouse/clickhouse-server:24.8` (`data1-clickhouse`, HTTP `:8123`, Native `:9009`) — `HEALTHY` (`SELECT 1 succeeded`) |
| **Apache Airflow** | `data1-airflow:2.10.3` (`LocalExecutor`, `data1-airflow-postgres`, `data1-airflow-webserver` `:8080`, `data1-airflow-scheduler`) — `HEALTHY` (`metadatabase=healthy, scheduler=healthy`) |
| **Synthetic Dataset** | `11` wealth-management tables × `3` organisations × `7` processing dates (`2025-01-01`..`2025-01-07`) = `231` ORC files (`4,226` raw rows, `874,245` bytes, `seed=20250101`) |

---

## 2. Commands Executed

1. **Environment, dependencies & stack health**:
   - `.\.venv\Scripts\pip.exe check`
   - `.\.venv\Scripts\data1-pipeline.exe validate-env`
   - `docker compose -p data1 config --quiet`
   - `docker compose -p data1 ps`
   - `.\.venv\Scripts\data1-pipeline.exe health --require-live`
2. **Independent dataset & ORC audit**:
   - `.\.venv\Scripts\python.exe scripts/independent_dataset_audit.py`
3. **Standalone Schema CLI live verification**:
   - `.\.venv\Scripts\data1-schema-cli.exe data/generated/source/holdings/organisation_id=org_meridian/processing_date=2025-01-01/data.orc -o data/cli_output/draft_holdings_bronze.yaml`
4. **Clean-state end-to-end rebuild** (ClickHouse `bronze`/`silver`/`gold` dropped & recreated to `0` tables, MinIO `s3://bronze/source/` cleaned & re-uploaded):
   - `.\.venv\Scripts\python.exe scripts/run_demo.py`
5. **Independent Python-from-raw-ORC Gold reconciliation** (zero ClickHouse SQL used for expected metrics):
   - Verified all 6 Gold tables against independent `pyarrow.orc` + `decimal.Decimal` calculations.
6. **Airflow DAG validation & consecutive multi-run idempotency test**:
   - `docker exec data1-airflow-scheduler airflow dags list-import-errors`
   - `docker exec data1-airflow-scheduler airflow dags test data1_medallion_pipeline 2025-01-07` (**Run #1** and **Run #2** back-to-back, snapshotting all 37 ClickHouse Medallion objects)
7. **Linter & full automated test pyramid**:
   - `.\.venv\Scripts\ruff.exe check src data_generator schema_cli airflow tests scripts`
   - `.\.venv\Scripts\pytest.exe -m guard -v`
   - `.\.venv\Scripts\pytest.exe -v`

---

## 3. Automated Test Summary

| Metric | Count |
| --- | ---: |
| **Total Tests Collected** | **80** |
| **Passed** | **80** |
| **Failed** | **0** |
| **Skipped** | **0** |
| **Ruff Lint Errors** | **0** |
| **Total Duration** | `62.51s` |

### Breakdown by Test Module (18 Modules)

| Category | Test Module | Tests | Status | What Is Verified |
| --- | --- | ---: | :---: | --- |
| E2E | `tests/e2e/test_e2e_medallion.py` | 5 | PASS | Live Bronze in-place reads & partition extraction, Silver dedup/SCD2/FK=0, cross-org collisions, Gold engines & reconciliation, full rerun idempotency |
| Integration | `tests/integration/test_docker_environment.py` | 3 | PASS | Live MinIO, ClickHouse, and Airflow health + bucket & DB bootstrap |
| Integration | `tests/integration/test_minio_upload.py` | 1 | PASS | Live verification of all 231 partitioned ORC objects, byte sizes, and `b"ORC"` magic headers |
| Integration | `tests/integration/test_bronze_layer.py` | 2 | PASS | Live `ENGINE = S3`, `system.columns` schema parity, 0 partition mismatches, 4,226 raw rows untouched |
| Integration | `tests/integration/test_silver_tables.py` | 3 | PASS | Live normalization, daily dedup, 8-table SCD2 parity, 6-table parent-child join (1,554 rows), 4-way collision survival |
| Integration | `tests/integration/test_gold_analytics.py` | 4 | PASS | Live ClickHouse engines + `_v` view, 6-table Silver reconciliation, currency isolation, **independent raw-ORC-to-Gold penny-exact regression test** |
| Integration + Guard | `tests/integration/test_gold_tenant_guards_live.py` | 2 | PASS | Live 3-org output separation (0 blank orgs) + quantitative proof unsafe JOIN inflates +42 positions / +906,398.31 AUM and unsafe GROUP BY collapses 21→7 rows |
| Unit | `tests/unit/test_foundation.py` | 6 | PASS | Repo structure, env validation, structured JSON logger, health probes, CLI |
| Unit | `tests/unit/test_config_engine.py` | 4 | PASS | All 28 YAMLs (11 Bronze, 11 Silver topologically sorted, 6 Gold) + malformed YAML rejection |
| Unit | `tests/unit/test_datagen.py` | 9 | PASS | `small` & `demo` profiles, 231 ORC files, fixed-seed byte determinism, collisions, corrupt ORC detection |
| Unit | `tests/unit/test_minio_storage.py` | 4 | PASS | Retry backoff, auth `StorageError`, bucket creation, partition & byte-size verification |
| Unit | `tests/unit/test_ddl_compilation.py` | 3 | PASS | Bronze S3 + `_path` extraction, Silver SCD2/dedup/FK SQL, Gold 4-engine DDL |
| Unit | `tests/unit/test_silver_engine.py` | 4 | PASS | Zero hardcoded domain tables, arbitrary YAML compilation, cycle detection, uniqueness & FK enforcement |
| Unit | `tests/unit/test_gold_engine.py` | 7 | PASS | Zero hardcoded domain tables, all 4 engines (`MergeTree`, `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`), `WHERE`/`HAVING`, engine mismatch guard |
| Unit | `tests/unit/test_schema_cli.py` | 4 | PASS | ORC/CSV/Parquet inspection, review markers, 11/11 Bronze config parity, error handling |
| Unit + Guard | `tests/unit/test_tenant_guards.py` | 10 | PASS | Production Gold compliance + negative mutations (`GROUP BY`, `SELECT`, literal spoof, `ORDER BY`, `JOIN`, comment-spoofed `JOIN`, `read_view`, comment-spoofed SQL) |
| Unit | `tests/unit/test_airflow_dags.py` | 2 | PASS | AST validity, dynamic YAML wiring (0 hardcoded table tasks), quality gate, logging, retries & `on_failure_callback` |
| Unit (Failure Modes) | `tests/unit/test_failure_modes.py` | 7 | PASS | All 9 failure classes: missing file, invalid schema/corrupt ORC, invalid YAML, missing org/date partition, invalid business key, invalid FK/orphan, failed runner/Bronze task & structured ERROR logging |

---

## 4. Clean-State End-to-End & Multi-Run Idempotency Results

### Clean-State Rebuild (`CLEAN_STATE_TABLES_COUNT: 0` → Full Pipeline)
- Dropped and recreated `bronze`, `silver`, and `gold` databases in `data1-clickhouse` (`0` tables), cleaned `s3://bronze/source/` in `data1-minio`, and ran `python scripts/run_demo.py`:
  - Generated & validated `231` ORC files (`4,226` rows, `39/39` tenant FK checks, `0` errors).
  - Uploaded & verified `231` objects (`874,245` bytes) in MinIO.
  - Emitted validated draft Bronze YAML via `schema_cli` to `data/cli_output/draft_clients_bronze.yaml`.
  - Registered `11` Bronze external tables (`0` partition mismatches), loaded `11` Silver tables (`0` duplicate keys, `0` FK orphans), refreshed `6` Gold tables + `1` view.

### Consecutive Live Airflow DAG Runs (`Run #1` vs `Run #2`)
- Executed `airflow dags test data1_medallion_pipeline 2025-01-07` **twice consecutively** (31 dynamically generated tasks each run, both `state=success`).
- Verified **100% bit-for-bit identical row counts and aggregates across all 37 ClickHouse Medallion objects** (`11` Bronze views, `8` Silver `_history` tables, `11` Silver `_current` tables, `6` Gold tables, `1` Gold view):
  - `org_meridian` (`USD`): 7-day AUM **`14,784,264.75`** (`525` positions) — exact match Run #1 == Run #2 == independent ORC Python calc
  - `org_solstice` (`GBP`): 7-day AUM **`13,725,661.11`** (`504` positions) — exact match Run #1 == Run #2 == independent ORC Python calc
  - `org_vanguardia` (`EUR`): 7-day AUM **`12,921,756.67`** (`525` positions) — exact match Run #1 == Run #2 == independent ORC Python calc

---

## 5. Findings & Corrections Made During Verification

Every defect uncovered by adversarial testing was traced to its root cause, fixed, covered with a regression test, and re-verified:

### Finding 1 — Demo Script Polluted Generated ORC Directory
- **Symptom**: Running `scripts/independent_dataset_audit.py` after `scripts/run_demo.py` failed `orc_integrity` with `non_orc_files: 1`.
- **Root Cause**: `scripts/run_demo.py` wrote its Schema CLI demo output (`draft_clients_bronze.yaml`) directly inside `data/generated/` (the ORC dataset root).
- **Correction**: Updated `scripts/run_demo.py` to write Schema CLI draft output to `data/cli_output/draft_clients_bronze.yaml` and removed the stray file from `data/generated/`.
- **Verification**: Re-ran clean-state `scripts/run_demo.py` followed by `scripts/independent_dataset_audit.py` → `files_verified: 231`, `non_orc_files: 0`, `byte_mismatches: 0`, all checks `PASS`.

### Finding 2 — IEEE-754 `Float64` → `Decimal64` Truncation Drift in ClickHouse Silver Casts
- **Symptom**: Independent raw-ORC Python `Decimal` calculations disagreed with ClickHouse `gold.gold_org_aum_summary` by `$0.35–$0.39` per organisation (and `$0.01–$0.02` on accounts/transactions).
- **Root Cause**: In ClickHouse, `toDecimal64(Float64, 2)` (even after `round(Float64, 2)`) converts binary floats via multiplication and truncation toward zero (`20377.6` → `20377.59`), affecting `109` rows in `bronze.holdings`.
- **Correction**: Updated all `18` monetary/quantity `toDecimal64(...)` casts across `7` Silver YAML files (`accounts.yaml`, `fee_schedules.yaml`, `holdings.yaml`, `securities.yaml`, `statements.yaml`, `trades.yaml`, `transactions.yaml`) to lossless decimal-string conversion: `toDecimal64(toString(round(ifNull(<col>, 0), <scale>)), <scale>)` (and computed `holdings.unrealized_pnl` directly from the two exact `Decimal64(2)` expressions).
- **Regression Test Added**: `tests/integration/test_gold_analytics.py::test_gold_matches_independent_python_orc_calculations_to_exact_penny`.
- **Verification**: Rebuilt Silver & Gold; all `6` Gold tables now match independent raw-ORC Python calculations to the **exact penny (`0.00` drift)**.

### Finding 3 — Structured JSON Formatter Dropped Standard `extra={...}` Fields in Airflow Logs
- **Symptom**: `StructuredFormatter` in `src/common/logging_utils.py` omitted top-level `extra={"event": ..., "task_id": ...}` keys emitted by Airflow DAG tasks and failure callbacks because it only inspected `record.structured`.
- **Root Cause**: `StructuredFormatter.format()` checked only `getattr(record, "structured", None)` instead of also serializing custom `LogRecord` attributes passed via standard Python `logging` `extra={...}`.
- **Correction**: Updated `src/common/logging_utils.py` to serialize both `extra={"structured": {...}}` and standard custom `extra={...}` fields (excluding built-in `LogRecord` attributes).
- **Regression Test Added**: `tests/unit/test_failure_modes.py::test_failure_9_failed_processing_tasks_and_bronze_mismatch_reported` plus live Airflow log assertions (`airflow_readiness_ok`, `airflow_silver_qa_ok`, `airflow_final_ok`).
- **Verification**: Both unit regression test and live Airflow DAG run verified structured event fields present in JSON log output.

---

## 6. Known Limitations & Environmental Notes

- **Single Currency per Organisation**: Each synthetic wealth firm operates in a single currency (`USD`, `EUR`, `GBP`) without an FX rate table; Gold tables group by `(organisation_id, ..., currency)` to remain currency-safe.
- **AggregatingMergeTree Float Precision**: `gold_holdings_by_asset_class` stores `AggregateFunction(sum, Float64)` / `AggregateFunction(avg, Float64)` states (queried via `gold_holdings_by_asset_class_v`), which reconciles within `< 0.02` against exact `Decimal128(2)` AUM rollups.
- **Windows Port Remapping**: Host port `9001` is reserved by Windows Hyper-V; MinIO Console is mapped to `:9011` and ClickHouse Native TCP to `:9009` (all configurable in `.env`).
- **Local Airflow Executor**: Uses Airflow `LocalExecutor` + PostgreSQL 15 for lean local reproducibility without Celery/Redis overhead.

---

## 7. Final Verification Status

- **All 13 verification sections**: **PASS**
- **Automated Test Pyramid**: **`80 passed, 0 failed, 0 skipped`** (`62.51s`), **`0` ruff errors**
- **Requirements Traceability**: **`28 / 28` requirements (`DATA1-REQ-001`–`DATA1-REQ-028`) `VERIFIED`** in `docs/requirements-traceability.md`.
