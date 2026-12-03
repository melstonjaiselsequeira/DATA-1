# DATA-1 Phased Implementation Plan

> **Completion Status**: All phases complete and verified end-to-end (`28/28` requirements `VERIFIED` in `docs/requirements-traceability.md`; `72/72` automated tests passing; `0` lint errors; isolated `data1` Docker stack healthy).

This roadmap breaks DATA-1 into **8 incremental, independently testable delivery milestones** (covering all 14 phased execution checkpoints). Each milestone maps directly to `DATA1-REQ-*` requirements in `docs/requirements-traceability.md`.

---

## Phase 1 — Project Creation & Initialization *(Verified)*
- **Objective**: Establish repository layout, governance (`AGENTS.md`), complete design documentation, dependency configuration, and initial Docker Compose blueprint.
- **Requirements Addressed**: `DATA1-REQ-004` (partial), `DATA1-REQ-005`, `DATA1-REQ-006` (partial), `DATA1-REQ-028` (partial).
- **Files / Components**: `AGENTS.md`, `README.md`, `pyproject.toml`, `requirements.txt`, `.env.example`, `docker-compose.yml`, `docs/*.md`, package skeletons (`src/`, `configs/`, `data_generator/`, `schema_cli/`, `airflow/`, `tests/`, `scripts/`, `data/`).
- **Dependencies**: None.
- **Tests / Verification**: `docker compose config --quiet`, directory & documentation completeness check.
- **Acceptance Criteria**: All 9 design documents, `AGENTS.md`, `README.md`, `.env.example`, and clean package hierarchy exist; no premature pipeline code leaks into initialization.

---

## Phase 2 — Docker Infrastructure & Common Platform Clients
- **Objective**: Stand up healthy local MinIO, ClickHouse, and Apache Airflow containers and implement shared config, logging, MinIO, and ClickHouse client modules.
- **Requirements Addressed**: `DATA1-REQ-002`, `DATA1-REQ-004`, `DATA1-REQ-006`.
- **Files / Components**: `docker-compose.yml`, `docker/airflow/Dockerfile`, `docker/clickhouse/*`, `src/common/{settings,logging_utils,minio_client,clickhouse_client}.py`, `src/config_engine/{models,loader}.py`.
- **Dependencies**: Phase 1.
- **Implementation Steps**: Implement env settings loader, structured JSON logger, idempotent MinIO & ClickHouse clients, Pydantic v2 YAML models, and topological Silver dependency sorter; verify `docker compose up -d`.
- **Tests**: `tests/unit/test_config_engine.py` (valid & malformed YAML, duplicate table names, circular dependencies, missing leading `organisation_id`).
- **Acceptance Criteria**: All Docker services healthy (`MinIO`, `ClickHouse`, `Airflow`), `bronze`/`silver`/`gold` ClickHouse DBs and `bronze` MinIO bucket initialized, unit config tests pass.

---

## Phase 3 — Synthetic Wealth-Management ORC Generator & MinIO Loader
- **Objective**: Build the deterministic 11-table wealth-management synthetic data generator, ORC serializer, and MinIO partitioned uploader.
- **Requirements Addressed**: `DATA1-REQ-007`, `DATA1-REQ-008`, `DATA1-REQ-009`, `DATA1-REQ-010`, `DATA1-REQ-011`, `DATA1-REQ-012`.
- **Files / Components**: `data_generator/{schemas,generator,uploader,cli}.py`.
- **Dependencies**: Phase 2.
- **Implementation Steps**: Implement all 11 PyArrow schemas (excluding partition columns from payloads), seed 3 wealth organisations × 7 dates = 231 ORC files, seed deliberate collisions (`CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, `TRD-COLL-001`), duplicates, SCD2 changes, and invalid raw records; upload to `s3://bronze/`.
- **Tests**: `tests/unit/test_datagen.py` (reproducibility with fixed seed, 231 files, partition purity, collision seeding).
- **Acceptance Criteria**: Fixed seed produces byte/row-identical datasets across runs; all 231 partitioned ORC files uploaded to MinIO.

---

## Phase 4 — Bronze Layer Engine, 11 Bronze YAMLs & Schema Auto-Config CLI
- **Objective**: Implement ClickHouse in-place Bronze S3 external tables + partition views and the standalone Schema Auto-Configuration CLI.
- **Requirements Addressed**: `DATA1-REQ-013`, `DATA1-REQ-014`, `DATA1-REQ-025`.
- **Files / Components**: `src/bronze/engine.py`, `configs/bronze/*.yaml` (11 files), `schema_cli/{inspector,cli}.py`.
- **Dependencies**: Phase 3.
- **Implementation Steps**: Compile `ENGINE = S3(..., 'ORC')` tables + `_path` regex views (`CAST(_path AS String)`); author all 11 Bronze YAMLs; build `data1-schema-cli` supporting ORC/Parquet/CSV/JSON with `inferred`/`confidence`/`review_note` markers.
- **Tests**: `tests/unit/test_bronze_ddl.py`, `tests/unit/test_schema_cli.py`, `tests/integration/test_minio_bronze.py`.
- **Acceptance Criteria**: All 11 Bronze tables read live MinIO ORC in-place with 0 partition extraction mismatches; malformed raw rows preserved untouched; CLI produces `BronzeConfig`-valid draft YAMLs.

---

## Phase 5 — Silver Transformation Engine, 11 Silver YAMLs, SCD2 & Collision Proof
- **Objective**: Implement YAML-driven Silver normalization, organisation-aware deduplication, SCD Type 2 history + current state, parent-child FK checks, and cross-org collision isolation proof.
- **Requirements Addressed**: `DATA1-REQ-015`, `DATA1-REQ-016`, `DATA1-REQ-017`, `DATA1-REQ-018`, `DATA1-REQ-019`, `DATA1-REQ-020`.
- **Files / Components**: `src/silver/engine.py`, `configs/silver/*.yaml` (11 files).
- **Dependencies**: Phase 4.
- **Implementation Steps**: Implement `scd2_and_current` (SHA-256 `record_hash`, `lagInFrame` no-op suppression, `leadInFrame` `valid_to`) and `dedup_current` SQL compilers, tenant-scoped `LEFT ANTI JOIN` FK checks, and all 11 Silver YAMLs.
- **Tests**: `tests/unit/test_silver_ddl.py`, `tests/integration/test_silver.py`, `tests/integration/test_tenant_isolation.py`.
- **Acceptance Criteria**: 0 duplicate scoped keys, 0 FK orphans across all parent-child links, Day-5 no-op re-delivery produces 2 (not 3) SCD2 versions, `CLIENT/ACCT/PORT/TRD-COLL-001` isolated between `org_meridian` and `org_vanguardia`.

---

## Phase 6 — Gold Aggregation Engine, 6 Gold YAMLs & Tenant Isolation Guard Tests
- **Objective**: Implement YAML-driven Gold analytics across 4 deliberate ClickHouse engines and enforce multi-tenant grouping via automated guard tests.
- **Requirements Addressed**: `DATA1-REQ-021`, `DATA1-REQ-022`, `DATA1-REQ-023`, `DATA1-REQ-024`.
- **Files / Components**: `src/gold/{engine,guards}.py`, `configs/gold/*.yaml` (6 files), `src/common/runner.py`.
- **Dependencies**: Phase 5.
- **Implementation Steps**: Implement 5-point Tenant Isolation Guard Engine (config + `sqlparse` SQL AST checks), Gold DDL/DML compiler with `read_view` support for `AggregatingMergeTree`, and all 6 wealth-management Gold YAMLs.
- **Tests**: `tests/unit/test_tenant_guards.py` (`@pytest.mark.guard` including negative mutation tests), `tests/unit/test_gold_ddl.py`, `tests/integration/test_gold.py`.
- **Acceptance Criteria**: All 6 Gold tables populate across 3 orgs, ClickHouse `system.tables` engines match YAML specs, Gold AUM/transactions reconcile with Silver, and every negative guard mutation fails with `TenantIsolationViolationError`.

---

## Phase 7 — Local Apache Airflow Orchestration
- **Objective**: Build dynamic configuration-driven Airflow DAGs and execute the full Medallion workflow through local Airflow.
- **Requirements Addressed**: `DATA1-REQ-001`, `DATA1-REQ-026`.
- **Files / Components**: `airflow/dags/data1_medallion_dag.py`, `airflow/dags/data1_seed_and_upload_dag.py`.
- **Dependencies**: Phase 6.
- **Implementation Steps**: Dynamically construct `validate_configs_and_guards`, `bronze_layer`, parent-child wired `silver_layer`, `gold_layer`, and `verify_tenant_isolation` tasks directly from `configs/`.
- **Tests**: `tests/unit/test_airflow_dags.py` + live `airflow dags list-import-errors` and `airflow dags test data1_medallion_pipeline 2025-01-07`.
- **Acceptance Criteria**: 0 DAG import errors; full Airflow DAG run finishes with `state=success`.

---

## Phase 8 — End-to-End Verification, Final Documentation & Demo Preparation
- **Objective**: Execute full test pyramid, idempotency verification, reproducible demo script, and finalize traceability matrix.
- **Requirements Addressed**: `DATA1-REQ-003`, `DATA1-REQ-027`, `DATA1-REQ-028`.
- **Files / Components**: `tests/e2e/test_e2e_medallion.py`, `scripts/run_demo.py`, `docs/testing.md`, `docs/troubleshooting.md`, `docs/demo-guide.md`, final `docs/requirements-traceability.md`.
- **Dependencies**: Phase 7.
- **Tests**: Full `pytest -v`, `ruff check`, and `python scripts/run_demo.py`.
- **Acceptance Criteria**: All tests pass with zero skipped integration checks, pipeline rerun is provably idempotent, and all `DATA1-REQ-*` items reach `VERIFIED` with recorded evidence.
