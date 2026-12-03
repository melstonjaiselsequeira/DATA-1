# DATA-1 Testing & Quality Verification Guide

## Test Pyramid (80 Automated Tests)

| Suite | File | Count | Scope |
| --- | --- | ---: | --- |
| Foundation | `tests/unit/test_foundation.py` | 6 | Project layout, env validation, structured JSON logger, health probes, CLI |
| Config Engine | `tests/unit/test_config_engine.py` | 4 | 11 Bronze, 11 Silver (topological), 6 Gold YAMLs + invalid config error checks |
| Data Generator | `tests/unit/test_datagen.py` | 9 | `small` & `demo` profiles, 231 ORC files, fixed-seed determinism, collisions, corrupt ORC |
| MinIO Storage | `tests/unit/test_minio_storage.py` | 4 | Retry backoff, auth-error `StorageError`, bucket creation, partition & byte-size validation |
| Silver Engine | `tests/unit/test_silver_engine.py` | 4 | Zero hardcoded domain tables, arbitrary YAML compilation (SCD2 + dedup_current), cycle detection, uniqueness & strict FK errors |
| Gold Engine | `tests/unit/test_gold_engine.py` | 7 | Zero hardcoded domain tables, 4 ClickHouse engine DDL/SQL builds (`MergeTree`, `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`), `WHERE`/`HAVING`, rationale & engine validation, live `system.tables` engine check |
| DDL Compilation | `tests/unit/test_ddl_compilation.py` | 3 | Bronze S3 + `_path` extraction, Silver SCD2/dedup/FK SQL, Gold 4-engine DDL |
| Schema CLI | `tests/unit/test_schema_cli.py` | 4 | ORC/CSV/Parquet inspection, review annotations, 11-table Bronze config parity, error handling |
| Tenant Guards (Unit) | `tests/unit/test_tenant_guards.py` | 10 | Production Gold compliance + negative mutations (GROUP BY, SELECT, literal spoof, ORDER BY, JOIN, comment-spoofed JOIN, read_view, comment-spoofed SQL) |
| Airflow DAGs | `tests/unit/test_airflow_dags.py` | 2 | AST validity, dynamic YAML task generation (zero hardcoded table tasks), quality gate & final tenant check, structured logging, retries & `on_failure_callback` |
| Failure Modes | `tests/unit/test_failure_modes.py` | 7 | Missing files, invalid schema/corrupt ORC, invalid YAML, missing org/date partitions, invalid business keys, invalid FKs/orphans, failed runner/Bronze tasks & structured ERROR logs |
| Docker Stack | `tests/integration/test_docker_environment.py` | 3 | Live MinIO, ClickHouse, and Airflow health + bucket & DB bootstrap |
| MinIO Upload | `tests/integration/test_minio_upload.py` | 1 | Live verification of all 231 non-empty partitioned ORC objects |
| Bronze Layer | `tests/integration/test_bronze_layer.py` | 2 | Live `ENGINE = S3` verification, `system.columns` schema match, partition extraction, raw payload immutability |
| Silver Tables | `tests/integration/test_silver_tables.py` | 3 | Live normalization, daily dedup, 8-table SCD2 parity, 6-table parent-child join, 4-way cross-org collision proof |
| Gold Analytics | `tests/integration/test_gold_analytics.py` | 4 | Live 6-table Gold ClickHouse engines & `_v` view, Silver reconciliation, currency isolation, and independent raw-ORC-to-Gold penny-exact regression test |
| Tenant Guards (Live) | `tests/integration/test_gold_tenant_guards_live.py` | 2 | Live Gold output separation (0 blank orgs, exact 3-org partitions) + quantitative proof that dropping tenant JOIN/GROUP BY causes +42 phantom positions & +906,398.31 AUM mixing |
| End-to-End | `tests/e2e/test_e2e_medallion.py` | 5 | Live Bronze in-place reads & partition extraction, Silver dedup/SCD2/0-orphan FKs, cross-org collision isolation, Gold engines & AUM/txn reconciliation, rerun idempotency |

## Running Tests

```bash
# Fast offline unit + tenant guard tests
pytest -m unit -v

# Tenant isolation guard tests only
pytest -m guard -v

# Live integration & E2E tests against isolated `data1` Docker stack
pytest -m "integration or e2e" -v

# Full suite + linter
ruff check src data_generator schema_cli airflow tests scripts
pytest -v
```
