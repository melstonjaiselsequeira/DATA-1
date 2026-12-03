# DATA-1 Technical Demonstration Video Script (8–9 Minutes)

**Target Duration**: ~8.5 minutes (fits cleanly within 5–10 minutes)  
**Prerequisites**: Run `docker compose -p data1 up -d` beforehand so MinIO (`:9011`), ClickHouse (`:8123`), and Airflow (`:8080`) are already healthy before recording. Keep one terminal window and browser tabs for MinIO Console (`http://localhost:9011`) and Airflow UI (`http://localhost:8080`) open.

---

## Part 1 — Project Overview (0:00 – 0:50)
- **Screen**: Open `README.md` and `docs/architecture.md` (Mermaid diagram).
- **Talking Points**:
  - **Problem**: Multi-tenant wealth-management platforms ingest raw vendor snapshots across multiple firms where business keys (client IDs, account IDs, portfolio IDs, trade IDs) frequently collide across organisations.
  - **Architecture & Stack**: Configuration-driven Medallion platform (**Bronze → Silver → Gold**) built strictly on **Docker Compose**, **MinIO**, **ClickHouse 24.8**, **Apache Airflow 2.10**, **Python 3.10**, **PyArrow (ORC)**, and **YAML** (`28` configs total: `11` Bronze, `11` Silver, `6` Gold).
  - **Medallion Discipline**: Bronze reads raw ORC in-place with zero mutation; Silver runs generic YAML-driven normalization, `(organisation_id, business_key)` dedup, SCD Type 2 history, and tenant-scoped FK checks; Gold runs multi-table analytics across 4 deliberate ClickHouse engines guarded by automated tenant-isolation tests.

---

## Part 2 — Environment & Stack Health (0:50 – 1:35)
- **Screen**: Terminal + `docker-compose.yml` briefly.
- **Commands**:
  ```bash
  docker compose -p data1 ps
  data1-pipeline validate-env
  data1-pipeline health --require-live
  ```
- **Show**:
  - Isolated Compose project `data1` (`data1-minio`, `data1-clickhouse`, `data1-airflow-postgres`, `data1-airflow-webserver`, `data1-airflow-scheduler`, dedicated `data1_*` volumes, `data1_net`).
  - JSON output confirming `environment_valid: true` and `minio`, `clickhouse`, and `airflow` (`metadatabase=healthy, scheduler=healthy`) are all `HEALTHY`.

---

## Part 3 — Synthetic Wealth-Management Dataset & MinIO Partitions (1:35 – 2:30)
- **Screen**: Terminal + MinIO Console (`http://localhost:9011`, bucket `bronze/source/`).
- **Commands**:
  ```bash
  python -m data_generator generate-and-upload --profile demo --output-dir data/generated
  python scripts/independent_dataset_audit.py | Select-String -Pattern '"status"|files_verified|total_orphans|byte_mismatches'
  ```
- **Show**:
  - **11 relational tables**, **3 organisations** (`org_meridian` USD, `org_vanguardia` EUR, `org_solstice` GBP), **7 processing dates** (`2025-01-01`..`2025-01-07`) = **231 binary Apache ORC files** (`4,226` rows, `874,245` bytes, `seed=20250101`).
  - Browse MinIO Console to show Hive path layout: `s3://bronze/source/clients/organisation_id=org_meridian/processing_date=2025-01-01/data.orc`.
  - Emphasize that `organisation_id` and `processing_date` are intentionally omitted from raw ORC payloads so Bronze extracts them from paths.

---

## Part 4 — Bronze Layer (In-Place ORC & Partition Extraction) (2:30 – 3:25)
- **Screen**: Open `configs/bronze/clients.yaml` briefly, then terminal.
- **Commands**:
  ```bash
  data1-pipeline bronze
  pytest tests/integration/test_bronze_layer.py -v
  ```
- **Show**:
  - All `11` `bronze.*_raw` tables confirmed `ENGINE = S3` in `system.tables` (zero raw data copied into MergeTree).
  - Companion `bronze.<table>` views extract `organisation_id` (`String`) and `processing_date` (`Date`) from `CAST(_path AS String)` with `0` `_source_path` mismatches.
  - Raw noise (whitespace, lowercase currencies, `3` blank-key `transactions` rows) is preserved verbatim in Bronze.

---

## Part 5 — Silver Layer (YAML Engine, SCD2, Relationships & Collision Proof) (3:25 – 4:45)
- **Screen**: Open `configs/silver/clients.yaml` briefly, then terminal.
- **Commands**:
  ```bash
  data1-pipeline silver
  pytest tests/integration/test_silver_tables.py -v
  ```
- **Show**:
  - Zero hardcoded table names in `src/silver/engine.py`; topological sort runs parents before children (`organisations`/`fee_schedules`/`securities` → `advisors` → `clients` → `accounts` → `portfolios`/`statements` → `holdings`/`transactions`/`trades`).
  - Exact Decimal casts (`toDecimal64(toString(round(..., scale)), scale)`), `0` duplicate `(organisation_id, business_key)` rows, `0` FK orphans across all 13 tenant-scoped relationships, and `0` blank-key transactions.
  - **SCD Type 2 proof**: `CLIENT-COLL-001` in `org_meridian` has exactly `2` versions (`balanced → growth`, Days 5–7 identical re-deliveries suppressed via SHA-256 `record_hash` + `lagInFrame`); `TRD-COLL-001` tracks `executed → allocated → settled` (`3` versions).
  - **Collision proof**: `CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, and `TRD-COLL-001` survive separately for `org_meridian` (`USD`, `US`) and `org_vanguardia` (`EUR`, `DE`).

---

## Part 6 — Standalone Schema Auto-Configuration CLI (4:45 – 5:35)
- **Screen**: Terminal.
- **Commands**:
  ```bash
  data1-schema-cli data/generated/source/holdings/organisation_id=org_meridian/processing_date=2025-01-01/data.orc -o data/cli_output/draft_holdings_bronze.yaml
  Get-Content data/cli_output/draft_holdings_bronze.yaml | Select-Object -First 32
  pytest tests/unit/test_schema_cli.py -v
  ```
- **Show**:
  - Real inspection of generated `holdings` ORC file: auto-detects `table_name: holdings`, `path_prefix: source/holdings`, `Partition path found: True`, ClickHouse column types, and review markers (`REVIEW REQUIRED`, `inferred: true`, `confidence`, `review_note`).
  - `test_schema_cli.py` confirms 100% column/type parity across all 11 curated Bronze YAMLs and clean error handling on missing/corrupt files.

---

## Part 7 — Gold Layer (YAML Aggregations & ClickHouse Engines) (5:35 – 6:30)
- **Screen**: Open `configs/gold/gold_org_aum_summary.yaml` and `configs/gold/gold_holdings_by_asset_class.yaml` briefly, then terminal.
- **Commands**:
  ```bash
  data1-pipeline gold
  pytest tests/integration/test_gold_analytics.py -v
  ```
- **Show**:
  - 6 wealth-management Gold tables across **4 deliberate ClickHouse engines**:
    - `gold_org_aum_summary` → `SummingMergeTree` (additive daily AUM rollups)
    - `gold_org_account_counts`, `gold_portfolio_valuations`, `gold_advisor_client_metrics` → `ReplacingMergeTree(refreshed_at)` (mutable current snapshots)
    - `gold_holdings_by_asset_class` (+ `_v` view) → `AggregatingMergeTree` (non-additive `uniqExact` + `avg` states)
    - `gold_daily_transactions` → `MergeTree` (non-additive `settlement_rate_pct` ratio KPI)
  - Highlight the penny-exact reconciliation test (`0.00` drift between independent Python raw-ORC math and ClickHouse Gold tables).

---

## Part 8 — Automated Tenant Isolation Guard Tests (6:30 – 7:20)
- **Screen**: Open `src/gold/guards.py` briefly, then terminal.
- **Commands**:
  ```bash
  pytest -m guard -v
  ```
- **Show**:
  - All `12` guard tests (`10` unit mutation/anti-spoofing guards + `2` live ClickHouse cross-org mixing detectors) pass.
  - Explain how stripping `organisation_id` from `GROUP BY`, `SELECT`, `ORDER BY`, `JOIN condition`, `read_view`, or trying to spoof it via SQL comments or `'ALL_ORGS'` literals raises `TenantIsolationViolationError`.
  - Cite live quantitative proof: dropping `h.organisation_id = p.organisation_id` fans out colliding `PORT-COLL-001` by **+42 phantom positions** and **+906,398.31** cross-tenant AUM inflation.

---

## Part 9 — Apache Airflow Orchestration (7:20 – 8:15)
- **Screen**: Airflow UI (`http://localhost:8080`, `data1_medallion_pipeline` Graph view) + Terminal.
- **Commands**:
  ```bash
  docker compose -p data1 exec -T airflow-scheduler airflow dags list-import-errors
  docker compose -p data1 exec -T airflow-scheduler airflow dags test data1_medallion_pipeline 2025-01-07
  ```
- **Show**:
  - `0` DAG import errors; `31` dynamically generated tasks (`validate_configs_and_data_readiness` → `bronze_layer` [11] → parent-child wired `silver_layer` [11] → `validate_silver_quality` → `gold_layer` [6] → `verify_final_tenant_isolation`).
  - Zero hardcoded table names in `airflow/dags/data1_medallion_dag.py`; structured JSON logs and `on_failure_callback` telemetry; `state=success`.

---

## Part 10 — End-to-End Results, Test Pyramid & Limitations (8:15 – 8:50)
- **Screen**: Terminal (`python scripts/run_demo.py` summary + `docs/final-assessment-report.md`).
- **Commands**:
  ```bash
  python scripts/run_demo.py
  pytest -v
  ```
- **Closing Talking Points**:
  - Recap verified outputs: `org_meridian` USD `14,784,264.75`, `org_solstice` GBP `13,725,661.11`, `org_vanguardia` EUR `12,921,756.67` (exact penny match, verified idempotent across consecutive Airflow reruns).
  - Recap full quality bar: `80/80` automated tests passed, `0` skipped, `0` ruff errors, `28/28` requirements verified.
  - Mention honest limitations transparently: single currency per firm (no cross-currency FX table), 7-day batch scope rather than intraday streaming, and local `LocalExecutor` deployment.
