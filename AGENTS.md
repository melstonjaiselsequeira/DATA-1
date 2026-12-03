# AGENTS.md — DATA-1 Engineering Charter & Operating Rules

## 1. Mission
Build **DATA-1**, a configuration-driven, multi-tenant Medallion data engineering platform (**Bronze → Silver → Gold**) for a synthetic **wealth-management** domain, using **Docker Compose**, **Apache Airflow**, **MinIO**, **ClickHouse**, **Python**, **PyArrow (ORC)**, and **YAML configurations**.

## 2. Authoritative Constraints
- **No technology substitutions**: Docker Compose, Airflow, MinIO, ClickHouse, Python, ORC (PyArrow), and YAML configuration are mandatory.
- **Medallion discipline**:
  - **Bronze**: Immutable raw vendor ORC files in MinIO (`organisation_id=<org>/processing_date=<YYYY-MM-DD>`), queried **in-place** via ClickHouse external tables with partition columns populated from partition paths.
  - **Silver**: YAML-driven cleaning, typing, relational normalization, organisation-aware deduplication (`(organisation_id, business_key)`), parent-child relationships, change history (SCD Type 2), and current record state.
  - **Gold**: YAML-driven multi-table analytical aggregations with deliberate, documented ClickHouse table engines, strict `organisation_id` grouping/join isolation, and automated guard tests that fail if tenant grouping is removed.
- **Synthetic data only**: Never use real customer or financial PII. Fixed random seed for reproducibility across **11 wealth-management tables** (≥ 10 required), **3 synthetic organisations**, and **7 processing dates**, including deliberate cross-organisation business-key collisions, duplicates, historical changes, parent-child links, and invalid/missing value edge cases.
- **Standalone Schema CLI**: Real executable CLI inspecting input files and emitting draft Bronze YAML with clearly marked inferred/uncertain metadata.
- **Traceability & honesty**: Maintain `docs/requirements-traceability.md` using IDs `DATA1-REQ-001`+. Mark a requirement `VERIFIED` only when backed by actual executed command or test output. Never fabricate test results.

## 3. Engineering Standards
- Modular Python with type hints, structured logging (never log raw sensitive/synthetic row dumps), explicit exceptions, idempotent loads, and `.env` / environment variables for secrets.
- Incremental phased delivery per `docs/implementation-plan.md`.
- Maintain documentation alongside code changes.
