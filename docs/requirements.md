# DATA-1 Requirements Specification

This document extracts all authoritative DATA-1 requirements from the project guidelines and clearly distinguishes **mandatory requirements** from **engineering implementation choices**.

---

## 1. Project Objective

Build a reproducible, well-tested, configuration-driven Medallion data engineering platform (**Bronze → Silver → Gold**) for a multi-tenant wealth-management dataset that demonstrates:
- In-place lakehouse querying of partitioned raw ORC files in MinIO from ClickHouse.
- YAML-driven Silver normalization, organisation-aware deduplication, parent-child modeling, and SCD Type 2 change history / current state.
- Proven multi-tenant isolation under deliberate cross-organisation business-key collisions.
- A real standalone schema inspection CLI that generates draft Bronze YAML configs.
- YAML-driven Gold analytical models using deliberately selected and documented ClickHouse engines protected by automated tenant-isolation guard tests.
- Local end-to-end orchestration via Apache Airflow in Docker Compose.

---

## 2. Mandatory Requirements vs. Implementation Choices

| Category | Mandatory Requirements (Authoritative) | Implementation Choices (Documented Decisions) |
| --- | --- | --- |
| **Platform Stack** | Python, Docker Compose, Apache Airflow, MinIO, ClickHouse, ORC, PyArrow (or justified ORC library), YAML configs | Python 3.10+, PyArrow (`pyarrow.orc`), Pydantic v2 for YAML validation, `clickhouse-connect`, `boto3`, `click`, `sqlparse`, `pytest`, `ruff` |
| **Domain & Scale** | Synthetic data only; ≥ 10 distinct Bronze tables; 3 fake organisations; 7 distinct processing dates; reproducible fixed seed | Wealth-management domain with **11 tables** (`organisations`, `advisors`, `clients`, `accounts`, `portfolios`, `holdings`, `securities`, `transactions`, `trades`, `fee_schedules`, `statements`); organisations `org_meridian`, `org_vanguardia`, `org_solstice`; dates `2025-01-01` through `2025-01-07`; default seed `20250101` |
| **MinIO Container** | Run MinIO in Docker Compose with `organisation_id`/`processing_date` partitioning | Use `cgr.dev/chainguard/minio:latest` (since Docker Hub/Quay removed anonymous pulls for legacy `minio/minio`) and host console port `9011` (avoiding Windows excluded port `9001`) |
| **Airflow Executor** | Local Airflow running Silver & Gold processing | Airflow 2.10.3 with `LocalExecutor` + PostgreSQL 15 metadata DB; dynamic `TaskGroup` DAG generated directly from `configs/` YAML files |
| **Bronze In-Place Read** | ClickHouse Bronze reads raw ORC in-place and extracts `organisation_id` & `processing_date` from partition paths | Two-object pattern per table: `bronze.<table>_raw` (`ENGINE = S3(..., 'ORC')`) + `bronze.<table>` (`VIEW`) extracting partition columns via `CAST(extract(CAST(_path AS String), ...) ...)` |
| **Silver History & Current** | Support change history and current record state with org-aware business keys | Dual-table pattern for mutable entities (`silver.<table>_history` on `MergeTree` with SHA-256 hash + `valid_from`/`valid_to`/`is_current` + `silver.<table>_current` on `ReplacingMergeTree`), and `dedup_current` for append/snapshot entities |

---

## 3. Functional Requirements

- **DATA1-REQ-001**: Implement a configuration-driven Medallion pipeline spanning **Bronze → Silver → Gold** with zero hardcoded table processing in orchestration.
- **DATA1-REQ-002**: Provide strict YAML configuration validation prior to execution with clear, actionable error messages on invalid configurations.
- **DATA1-REQ-003**: Support idempotent re-execution of Bronze, Silver, and Gold pipelines without introducing duplicate records or corrupting metrics.

## 4. Technical & Architecture Requirements

- **DATA1-REQ-004**: Stand up **Apache Airflow**, **MinIO**, and **ClickHouse** via **Docker Compose** using environment variables (`.env` / `.env.example`) for all credentials and endpoints.
- **DATA1-REQ-005**: Use **Python** and **PyArrow** for ORC file generation and schema inspection; do not substitute required platform components.
- **DATA1-REQ-006**: Maintain modular architecture (`src/bronze`, `src/silver`, `src/gold`, `src/config_engine`, `src/common`, `data_generator`, `schema_cli`), type hints, structured logging (never logging raw row dumps), and explicit exception handling.

## 5. Synthetic Data Requirements

- **DATA1-REQ-007**: Generate 100% synthetic wealth-management data from scratch with zero real customer or financial PII, reproducible via a fixed random seed.
- **DATA1-REQ-008**: Generate raw datasets in **Apache ORC** format across at least **10 distinct tables** (11 wealth-management tables designed).
- **DATA1-REQ-009**: Span **3 synthetic organisations** and **7 distinct processing dates** across all tables.
- **DATA1-REQ-010**: Seed realistic relational links and intentional edge cases: exact & late-arriving duplicate records, historical attribute changes, parent-child hierarchies, records arriving on different dates, and malformed/missing raw values.
- **DATA1-REQ-011**: Seed a deliberate **cross-organisation business-key collision** where two different organisations share identical business keys (e.g., `CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, `TRD-COLL-001`) with distinct attributes.

## 6. Bronze Layer Requirements

- **DATA1-REQ-012**: Store raw ORC files in MinIO under Hive-style `organisation_id=<org>/processing_date=<YYYY-MM-DD>` partition paths.
- **DATA1-REQ-013**: Create ClickHouse Bronze external tables that query MinIO ORC files **in-place** without copying or silently altering raw vendor source data.
- **DATA1-REQ-014**: Populate `organisation_id` and `processing_date` accurately from partition paths (verified against `_source_path`, with partition columns absent from the raw ORC payload).

## 7. Silver Layer Requirements

- **DATA1-REQ-015**: Execute all Silver transformations from **YAML configurations** (`configs/silver/*.yaml`).
- **DATA1-REQ-016**: Deduplicate records using **organisation-aware business keys** (`(organisation_id, <business_key>)`) so duplicates within an organisation collapse while cross-organisation records remain separate.
- **DATA1-REQ-017**: Apply relational normalization (strict typing, string trimming/casing, decimal precision, null handling, invalid-record filtering).
- **DATA1-REQ-018**: Support **change history (SCD Type 2)** and **current record state** for mutable entities, suppressing consecutive no-op re-deliveries.
- **DATA1-REQ-019**: Model and verify **parent-child relationships** within each organisation (zero cross-tenant or orphan foreign keys).
- **DATA1-REQ-020**: Prove that the deliberate cross-organisation business-key collision remains completely isolated in Silver history and current tables.

## 8. Gold Layer Requirements

- **DATA1-REQ-021**: Build YAML-configured Gold analytical aggregation tables (`configs/gold/*.yaml`) joining normalized Silver tables to produce wealth-management business metrics.
- **DATA1-REQ-022**: Deliberately select ClickHouse table engines (`SummingMergeTree`, `ReplacingMergeTree`, `AggregatingMergeTree`, `MergeTree`) per analytical workload and document every engine rationale.
- **DATA1-REQ-023**: Enforce `organisation_id` across Gold `SELECT`, `GROUP BY`, ClickHouse `ORDER BY`, `JOIN ON` predicates, and companion views so organisations are never combined.
- **DATA1-REQ-024**: Implement automated **tenant-isolation guard tests** that validate Gold YAML configs and compiled SQL and deterministically **fail** when `organisation_id` grouping or tenant join predicates are removed.

## 9. Schema Auto-Configuration CLI Requirements

- **DATA1-REQ-025**: Build a real, executable standalone CLI (`schema_cli` / `data1-schema-cli`) that inspects an input file (ORC, Parquet, CSV, JSON), detects columns and types, produces a draft Bronze YAML config, clearly marks inferred/uncertain metadata, supports selectable output path, reports helpful errors, and is covered by automated tests.

## 10. Airflow Orchestration Requirements

- **DATA1-REQ-026**: Execute configured Bronze, Silver, and Gold processing through local **Apache Airflow** using dynamically generated DAG tasks driven by YAML configurations (respecting Silver parent-child dependencies).

## 11. Testing & Acceptance Criteria

- **DATA1-REQ-027**: Build and run automated unit, configuration, data generation, schema, Bronze partition, Silver deduplication, SCD2 history, tenant isolation, Schema CLI, Gold aggregation, guard, Airflow DAG, and end-to-end integration tests.
- **DATA1-REQ-028**: Maintain complete technical documentation (`README.md`, `docs/*`) and a reproducible end-to-end demonstration script.

### Final Acceptance Criteria
The project is complete only when:
1. All 11 Bronze tables exist in MinIO as ORC files across 3 organisations and 7 dates (`11 × 3 × 7 = 231` partitioned ORC files) and are queried in-place by ClickHouse with verified partition extraction.
2. Silver YAML pipelines run cleanly with deduplication, normalization, SCD Type 2 history + current state, zero FK orphans, and proven cross-org collision isolation.
3. Schema Auto-Configuration CLI runs on real ORC/CSV/Parquet files and outputs valid, review-annotated draft Bronze YAML.
4. Gold YAML tables materialize with verified ClickHouse engines, reconciled wealth-management metrics, and passing tenant guard tests (including negative mutation failures).
5. Local Airflow parses and executes the Medallion DAG end-to-end with zero import errors and `success` state.
6. Automated tests pass and every `VERIFIED` status in `docs/requirements-traceability.md` is backed by real execution evidence.
