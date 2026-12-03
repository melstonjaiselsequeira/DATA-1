# DATA-1 End-to-End Data Workflow

## 1. Workflow Diagram

```mermaid
flowchart TD
    S1["1. Generate Synthetic Wealth Data\n(11 Tables x 3 Orgs x 7 Dates, Fixed Seed)"] --> S2["2. Serialize Apache ORC Files\n(PyArrow, Partition Columns Excluded from Payload)"]
    S2 --> S3["3. Upload ORC Files to MinIO\n(s3://bronze/)"]
    S3 --> S4["4. Hive Partition Layout Verified\n(source/<table>/organisation_id=<org>/processing_date=<date>/data.orc)"]
    S4 --> S5["5. Create ClickHouse Bronze S3 Tables\n(bronze.*_raw, In-Place ORC Read)"]
    S5 --> S6["6. Extract Partition Columns via View\n(organisation_id & processing_date from _path)"]
    S6 --> S7["7. Execute YAML-Driven Silver Engine\n(Topologically Ordered Parents -> Children)"]
    S7 --> S8["8. Organisation-Aware Deduplication\n(PARTITION BY organisation_id, business_key)"]
    S8 --> S9["9. Relational Normalization & Filtering\n(Types, Trimming, Decimals, Bad-Row Exclusion)"]
    S9 --> S10["10. SCD Type 2 History & Current State\n(*_history with SHA-256 + *_current)"]
    S10 --> S11["11. Tenant Isolation & FK Integrity Checks\n(0 Orphans + Cross-Org Collision Isolated)"]
    S11 --> S12["12. Execute YAML-Driven Gold Aggregations\n(6 Wealth-Management Tables, 4 CH Engines)"]
    S12 --> S13["13. Enforce Tenant Guard Validation\n(Pre-Execution & Automated Mutation Tests)"]
    S13 --> S14["14. Airflow Orchestration\n(Dynamic TaskGroups + Verify Isolation Task)"]
    S14 --> S15["15. Final Multi-Tenant Wealth Analytics\n(AUM, Accounts, Portfolios, Holdings, Txns, Advisors)"]
```

---

## 2. Detailed 15-Step Execution Process

1. **Synthetic Source Data Generation (`data_generator/generator.py`)**:
   - Seeds deterministic RNG (`DATA1_SEED=20250101`) for 3 wealth-management organisations (`org_meridian`, `org_vanguardia`, `org_solstice`) across 7 processing dates (`2025-01-01`..`2025-01-07`).
   - Generates all 11 relational tables plus intentional duplicates, SCD2 updates, cross-org business-key collisions, and messy/malformed vendor records.
2. **ORC Generation**:
   - Converts each `(table, organisation_id, processing_date)` batch into a typed PyArrow table and writes `data.orc` via `pyarrow.orc.write_table`.
   - `organisation_id` and `processing_date` are deliberately excluded from the ORC schema so downstream Bronze views must derive them from partition paths.
3. **Upload to MinIO (`data_generator/uploader.py`)**:
   - Ensures bucket `bronze` exists and uploads all 231 ORC files idempotently via `boto3` S3 path-style API.
4. **Organisation/Date Partitioning**:
   - Objects land strictly at `s3://bronze/source/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc`.
5. **Bronze ClickHouse External Table Creation (`src/bronze/engine.py`)**:
   - Reads `configs/bronze/*.yaml` and creates `bronze.<table>_raw` with `ENGINE = S3(..., 'ORC')` and `input_format_orc_allow_missing_columns = 1`.
6. **Partition-Column Extraction**:
   - Creates `bronze.<table>` (`VIEW`) extracting `organisation_id` (`String`) and `processing_date` (`Date`) from `CAST(_path AS String)` using each config's RE2 `path_regex`, while keeping all raw payload columns completely unmodified.
7. **Silver Processing (`src/silver/engine.py`)**:
   - Loads `configs/silver/*.yaml`, validates schemas, and executes tables in topological order (parents before children: `organisations`, `securities`, `fee_schedules` → `advisors` → `clients` → `accounts` → `portfolios`, `statements` → `holdings`, `transactions`, `trades`).
8. **Deduplication**:
   - Collapses exact intra-day and cross-day duplicates strictly within `(organisation_id, <business_key>)` using `row_number()` window functions ordered by version timestamps and `processing_date`.
9. **Normalization**:
   - Applies declarative YAML SQL expressions: trimming strings, standardizing currency/country/status casing, casting ISO strings to `Date`/`DateTime`, casting monetary amounts to `Decimal64(2)`/`Decimal64(4)`, coalescing nullable numeric defaults, and excluding invalid blank-key rows.
10. **Change-History Handling (SCD Type 2)**:
    - Computes SHA-256 `record_hash` over `tracked_attributes`.
    - Suppresses identical re-deliveries with `lagInFrame(record_hash, 1, '')`.
    - Writes version intervals (`version_num`, `valid_from`, `valid_to`, `is_current`) to `silver.<table>_history` and active rows (`is_current = 1`) to `silver.<table>_current`.
11. **Tenant Isolation Checks**:
    - Runs tenant-scoped `LEFT ANTI JOIN` FK orphan queries on every declared parent-child relationship (`c.organisation_id = p.organisation_id AND c.<fk> = p.<pk>`).
    - Verifies deliberate colliding keys (`CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, `TRD-COLL-001`) remain distinct for `org_meridian` and `org_vanguardia`.
12. **Gold Aggregation (`src/gold/engine.py`)**:
    - Loads `configs/gold/*.yaml`, joins normalized Silver `_current` tables on matching `organisation_id` + keys, and materializes 6 analytical Gold tables across 4 ClickHouse engines.
13. **Gold Tenant Guard Tests (`src/gold/guards.py`, `tests/unit/test_tenant_guards.py`, `tests/integration/test_gold_tenant_guards_live.py`)**:
    - Guard engine runs automatically before every Gold DDL/DML compilation and raises `TenantIsolationViolationError` on any violation.
    - 12 automated guard tests (`pytest -m guard -v`) prove that removing or spoofing `organisation_id` in `GROUP BY`, `SELECT`, `ORDER BY`, `JOIN condition`, `read_view`, or compiled SQL fails deterministically, and live tests prove zero cross-org data mixing.
14. **Airflow Orchestration (`airflow/dags/data1_medallion_dag.py`)**:
    - Dynamically generates 31 tasks directly from `configs/` with zero hardcoded table logic: `validate_configs_and_data_readiness` → `bronze_layer` (11 tasks) → parent-child wired `silver_layer` (11 tasks) → `validate_silver_quality` → `gold_layer` (6 tasks) → `verify_final_tenant_isolation`, with structured JSON logging and `on_failure_callback` hooks.
15. **Final Analytics**:
    - Serves tenant-isolated wealth-management KPIs: AUM by organisation, account counts & status mix, portfolio valuations, holdings by asset class, daily transaction flows, and advisor/client book performance.
