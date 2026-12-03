# DATA-1 Technical Judge Questions & Answers

All answers below describe the **actual implemented code, configurations, and verified execution behavior** in DATA-1.

---

### 1. Why did you choose the Medallion architecture (Bronze → Silver → Gold) for a multi-tenant wealth platform?
- **Bronze** isolates raw vendor ingestion (`s3://bronze/source/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc`) without mutating payloads, preserving an auditable replayable record — including raw noise like whitespace, lowercase currencies, and `3` malformed blank-key `transactions` rows.
- **Silver** enforces strict relational normalization, decimal precision, `(organisation_id, business_key)` deduplication, parent-child FK integrity, and SCD Type 2 history (`*_history` + `*_current`) purely from YAML definitions.
- **Gold** materializes business-ready, tenant-isolated analytical datasets tuned with specialized ClickHouse engines (`SummingMergeTree`, `ReplacingMergeTree`, `AggregatingMergeTree`, `MergeTree`) so executive queries never scan raw ORC files or risk cross-tenant mixing.

### 2. How do Bronze external tables read MinIO ORC files in-place without duplicating data?
- `src/bronze/engine.py` registers two ClickHouse objects per YAML config in `configs/bronze/*.yaml`:
  1. `bronze.<table>_raw` with `ENGINE = S3('http://minio:9000/bronze/source/<table>/organisation_id=*/processing_date=*/*.orc', ..., 'ORC')` and `input_format_orc_allow_missing_columns = 1`.
  2. `bronze.<table>` (`VIEW`) over `bronze.<table>_raw`.
- No data is copied into MergeTree storage at Bronze; queries stream directly from MinIO ORC files. `tests/integration/test_bronze_layer.py` queries `system.tables` to prove all 11 `*_raw` tables have `engine == 'S3'` and that all 4,226 raw rows match MinIO verbatim.

### 3. Why are `organisation_id` and `processing_date` omitted from raw ORC payloads in MinIO?
- In `data_generator/schemas.py`, every PyArrow ORC schema deliberately excludes `organisation_id` and `processing_date`. `BronzeConfig` (`src/config_engine/models.py`) also rejects any Bronze YAML whose payload `columns` overlap `partition_columns`.
- This guarantees that partition metadata is derived strictly from MinIO's Hive object path (`organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc`) rather than accidentally trusted from a payload column.

### 4. How does Bronze extract partition columns in ClickHouse 24.8, and what quirk did you hit?
- ClickHouse's virtual `_path` column has type `LowCardinality(String)`. Calling `toDate(extract(_path, ...))` directly raises ClickHouse error `Code 455: LowCardinality(Date) is prohibited`.
- `src/bronze/engine.py` unwraps `_path` explicitly via `CAST(extract(CAST(_path AS String), '<regex>') AS String)` for `organisation_id` and `CAST(toDate(extract(CAST(_path AS String), '<regex>')) AS Date)` for `processing_date`, while also exposing `_source_path` so `verify_bronze_table()` proves `0` rows have mismatched extracted partitions.

### 5. How does Silver normalization work without hardcoding table logic into the engine?
- `src/silver/engine.py` contains **zero wealth-domain table names** (enforced by `tests/unit/test_silver_engine.py::test_silver_engine_has_no_hardcoded_domain_tables`).
- Each `configs/silver/*.yaml` declares typed `columns` with ClickHouse SQL transformation expressions (trimming strings, upper/lowercasing codes, `parseDateTimeBestEffort`, `toDate`, and lossless decimal conversion `toDecimal64(toString(round(ifNull(col, 0), scale)), scale)`), plus `filters` (e.g. `trim(ifNull(transaction_id, '')) != ''` on `transactions.yaml`) that drop malformed records cleanly.

### 6. Why did you wrap Silver decimal casts with `toString(round(..., scale))`?
- During independent testing (comparing raw local ORC files read in Python `Decimal` against ClickHouse Gold outputs), we caught a real ClickHouse IEEE-754 bug: `toDecimal64(Float64, 2)` truncates binary floats toward zero (`20377.6` → `20377.59`), affecting `109` rows in `bronze.holdings` and causing `$0.35–$0.39` AUM drift per organisation.
- Switching all 18 Silver monetary/quantity casts to `toDecimal64(toString(round(ifNull(col, 0), scale)), scale)` eliminated the truncation completely; `test_gold_matches_independent_python_orc_calculations_to_exact_penny` now verifies `0.00` penny drift across all 6 Gold tables.

### 7. How does organisation-aware deduplication work?
- `SilverConfig.scoped_business_keys` (`src/config_engine/models.py`) always prepends `organisation_id` to `business_keys`, and `order_by[0]` must be `organisation_id`.
- In `src/silver/engine.py`, `dedup_current` mode partitions `row_number() OVER (PARTITION BY organisation_id, <business_keys> ORDER BY <version_columns DESC>, processing_date DESC)` and keeps `rn = 1`.
- In `scd2_and_current` mode, daily deduplication first collapses intra-day duplicates within `(organisation_id, <business_keys>, processing_date)` before SCD2 change detection runs.
- After every Silver load, `apply_silver_config()` runs a post-load duplicate-key check and raises `ValueError` if any `(organisation_id, business_key)` group has `count() > 1`.

### 8. How does SCD Type 2 change history suppress identical re-deliveries?
- For the 8 mutable entities (`organisations`, `fee_schedules`, `securities`, `advisors`, `clients`, `accounts`, `portfolios`, `trades`), `src/silver/engine.py` computes `hex(SHA256(concatWithSeparator('|', ...)))` over `tracked_attributes`.
- Using `lagInFrame(record_hash, 1, '') OVER (PARTITION BY organisation_id, <business_keys> ORDER BY processing_date ASC, <version_columns ASC>)`, rows whose `record_hash` equals the previous day's hash are suppressed.
- Remaining genuine changes receive `version_num` (`row_number()`), `valid_from`, `valid_to` via `leadInFrame(..., toDateTime('2099-12-31 23:59:59'))`, and `is_current` (`1` on the latest version, `0` on prior versions).
- Proof: `CLIENT-COLL-001` in `org_meridian` changes on Day 4 and receives identical snapshots on Days 5–7, producing exactly **2** versions (not 5); `TRD-COLL-001` tracks all **3** lifecycle transitions (`executed → allocated → settled`).

### 9. How are parent-child relationships ordered and enforced across tenants?
- `sort_silver_configs()` (`src/config_engine/loader.py`) runs Kahn's topological sort over `depends_on` and `parent_relationships`, guaranteeing parents execute before children and raising `ConfigurationError` on missing parents or dependency cycles.
- `ParentRelationshipConfig` requires `enforce_tenant_match: true` (rejected by Pydantic if set to `false`).
- After each Silver table loads, `apply_silver_config(strict_fk=True)` executes a tenant-scoped `LEFT ANTI JOIN` (`child.organisation_id = parent.organisation_id AND child.<local_key> = parent.<parent_key>`, respecting `nullable: true` on `transactions.security_id`) and raises `ValueError` if any orphan count `> 0`. All 13 relationships across 3 organisations currently verify `0` orphans.

### 10. How do you prove cross-organisation business-key collisions stay isolated?
- The generator deliberately seeds 4 identical keys (`CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, `TRD-COLL-001`) into both `org_meridian` (`USD`, `US`, `Meridian Sovereign Family Office`, `trust`, `BUY`) and `org_vanguardia` (`EUR`, `DE`, `Vanguardia Alpine Holdings AG`, `corporate`, `SELL`).
- Because every Silver dedup partition, SCD2 window, FK join, and Gold `JOIN`/`GROUP BY` includes `organisation_id`, both organisations' records survive independently in `silver.*_history`, `silver.*_current`, and `gold.gold_portfolio_valuations` (`PORT-COLL-001`: `org_meridian` USD `89,969.56` vs `org_vanguardia` EUR `42,013.06`).

### 11. Why did you choose 4 different ClickHouse engines in the Gold layer?
Each engine matches its table's exact merge and query workload (`docs/gold-design.md`, verified live via `system.tables`):
- **`SummingMergeTree`** (`gold_org_aum_summary`): Strictly additive daily rollups (`total_market_value`, `total_cost_basis`, `unrealized_pnl`, `position_count`, `total_units`) automatically fold on `(organisation_id, as_of_date, currency)` during background merges.
- **`ReplacingMergeTree(refreshed_at)`** (`gold_org_account_counts`, `gold_portfolio_valuations`, `gold_advisor_client_metrics`): Mutable current-state entity/operational snapshots keyed by `organisation_id` + dimension/entity key.
- **`AggregatingMergeTree` + `View`** (`gold_holdings_by_asset_class` + `gold_holdings_by_asset_class_v`): Stores binary `AggregateFunction` states (`sumState`, `uniqExactState` for portfolios/clients, `avgState`) merged accurately via `*Merge` in the companion view.
- **`MergeTree`** (`gold_daily_transactions`): Contains pre-computed non-additive ratio KPI `settlement_rate_pct` where merge-time summing/collapsing would corrupt percentages.

### 12. How do the Gold tenant guard tests avoid naive substring matching?
- `src/gold/guards.py` validates **5 structural and semantic invariants** before any Gold DDL/DML executes:
  1. `SELECT` must project `organisation_id` from a real column reference (rejecting constant literal spoofing like `'ALL_ORGS' AS organisation_id`).
  2. Both YAML `group_by` and `sqlparse`-comment-stripped compiled SQL `GROUP BY` must include `organisation_id`.
  3. ClickHouse `engine.order_by[0]` must be `organisation_id`.
  4. Every `JOIN` `condition` (after `sqlparse` comment stripping) must explicitly equate `<join_alias>.organisation_id = <upstream_alias>.organisation_id`.
  5. Any companion `read_view` must also select and `GROUP BY organisation_id`.
- `tests/unit/test_tenant_guards.py` (10 tests) clones production Gold configs, strips or spoofs `organisation_id` in each position, and proves `TenantIsolationViolationError` is raised.
- `tests/integration/test_gold_tenant_guards_live.py` (2 live tests) additionally demonstrates quantitatively on live Silver data that dropping `h.organisation_id = p.organisation_id` fans out colliding `PORT-COLL-001` by **+42 phantom positions** and **+906,398.31 AUM** mixing.

### 13. Why does Gold YAML use `condition:` instead of `on:` for JOINs?
- PyYAML implements YAML 1.1, which parses an unquoted key `on:` as boolean `True`. Naming the field `condition:` in `GoldJoinConfig` and `configs/gold/*.yaml` eliminates silent YAML 1.1 boolean-key bugs cleanly.

### 14. How does the standalone Schema Auto-Configuration CLI handle uncertainty?
- `schema_cli/` (`data1-schema-cli` / `python -m schema_cli`) inspects `.orc`, `.parquet`, `.csv`, and `.json`/`.jsonl` files via PyArrow.
- Every emitted column includes `inferred: true`, `confidence: high | medium | low`, and explicit `review_note` hints (e.g., `Float64` columns warn to verify `Decimal` precision in Silver; 100%-NULL columns downgrade to `String` with `confidence: low` and `REVIEW REQUIRED`).
- Output YAML carries a `# REVIEW REQUIRED BEFORE PRODUCTION` header banner and validates cleanly against `BronzeConfig`. `tests/unit/test_schema_cli.py` confirms 100% column/type parity against all 11 curated Bronze YAMLs.

### 15. How is Airflow orchestration configuration-driven and fault-tolerant?
- `airflow/dags/data1_medallion_dag.py` loads `configs/{bronze,silver,gold}/*.yaml` at parse time and dynamically constructs **31 tasks** across 6 stages (`validate_configs_and_data_readiness` → `bronze_layer` [11] → parent-child wired `silver_layer` [11] → `validate_silver_quality` → `gold_layer` [6] → `verify_final_tenant_isolation`) with zero hardcoded table tasks.
- Every task inherits `retries=1`, `retry_delay=1m`, `catchup=False`, structured JSON logging (`get_logger`), and `on_failure_callback` telemetry (logging `dag_id`, `task_id`, `run_id`, `error_type` without dumping raw rows).

### 16. How is pipeline idempotency guaranteed on reruns?
- **MinIO upload**: `upload_orc_dataset(..., clean_first=True)` replaces the target prefix cleanly and verifies exact remote keys and byte sizes.
- **Bronze**: `CREATE OR REPLACE TABLE` (`S3` engine) and `CREATE OR REPLACE VIEW`.
- **Silver & Gold**: Deterministic `CREATE TABLE IF NOT EXISTS` + atomic `TRUNCATE TABLE` + deterministic `INSERT INTO ... SELECT` recomputation (with `ORDER BY` tie-breaking in window functions).
- **Proof**: Executing `airflow dags test data1_medallion_pipeline 2025-01-07` **twice consecutively** produced **100% identical row counts across all 37 ClickHouse tables/views** and exact AUM totals.

### 17. How are errors and invalid inputs handled across the platform?
- Explicit exception hierarchy (`src/common/exceptions.py`: `Data1Error`, `EnvironmentValidationError`, `ServiceHealthError`, `ConfigurationError`, `StorageError`, `WarehouseError`) plus `TenantIsolationViolationError` and `SchemaInspectionError`.
- MinIO operations use exponential-backoff retries (`_run_with_retry`) for transient errors while immediately surfacing `StorageError` on auth/client failures.
- `tests/unit/test_failure_modes.py` verifies all 9 failure classes (missing file, corrupt ORC, malformed YAML, missing org/date partitions, invalid business keys, disabled tenant FK match / live FK orphans, and failed task/Bronze checks).

### 18. What are the honest limitations of the current DATA-1 implementation?
1. **Batch full-refresh in Silver/Gold**: Silver and Gold use `TRUNCATE` + full deterministic recomputation over the 7-day window rather than incremental partition swapping (`ALTER TABLE ... REPLACE PARTITION`), which is ideal for this dataset scale (~4.2k rows) but would be refactored to partition-scoped merges at multi-terabyte scale.
2. **Single currency per organisation**: Each synthetic wealth firm operates in one base currency (`USD`, `EUR`, `GBP`) with no FX rate conversion table; Gold tables preserve `currency` in every grain to prevent mixed-currency summation.
3. **`AggregatingMergeTree` Float64 states**: `gold_holdings_by_asset_class` stores `AggregateFunction(sum, Float64)` rather than `Decimal128`, reconciling within `< 0.02` against exact `Decimal128(2)` AUM rollups.
4. **Local Airflow `LocalExecutor` & uninitialized `.git`**: Uses single-node `LocalExecutor` (appropriate for local Docker Compose) and requires `git init` before pushing to a remote repository.
