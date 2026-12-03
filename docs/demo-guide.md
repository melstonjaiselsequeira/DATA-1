# DATA-1 Reproducible Wealth-Management Technical Demo Guide

## 1. Verify Isolated Docker Stack (`data1`)
```bash
docker compose -p data1 up -d --build
docker compose -p data1 ps
data1-pipeline health --require-live
```
- Airflow UI: `http://localhost:8080` (`admin` / `admin`)
- MinIO Console: `http://localhost:9011` (`minioadmin` / `minioadmin123`)

## 2. Run the Automated End-to-End Demo Script
```bash
python scripts/run_demo.py
```
Demonstrates live:
1. Generation & validation of 231 ORC files (4,226 rows) across 11 wealth tables, 3 organisations, and 7 dates, uploaded to `s3://bronze/source/`.
2. Real execution of `python -m schema_cli` emitting an annotated draft Bronze YAML for `clients`.
3. Full YAML-driven Bronze (11) → Silver (11) → Gold (6) execution in ClickHouse.
4. Proof that `CLIENT-COLL-001` and `PORT-COLL-001` remain completely isolated between `org_meridian` (USD) and `org_vanguardia` (EUR) across Silver and Gold.
5. Proof of SCD Type 2 history (`CLIENT-COLL-001` has 2 versions with Days 5–7 no-ops suppressed; `TRD-COLL-001` tracks `executed → allocated → settled`).
6. Verification of all 4 ClickHouse Gold engines and reconciled tenant AUM totals.

## 3. Run Through Apache Airflow (31 Dynamic Tasks)
```bash
docker compose -p data1 exec -T airflow-scheduler airflow dags list-import-errors
docker compose -p data1 exec -T airflow-scheduler airflow dags test data1_medallion_pipeline 2025-01-07
```
Executes `validate_configs_and_data_readiness` → `bronze_layer` (11) → `silver_layer` (11) → `validate_silver_quality` → `gold_layer` (6) → `verify_final_tenant_isolation` with `state=success`.

## 4. Run Complete Test Suite (80 Tests) & Tenant Guard Proof (12 Guard Tests)
```bash
ruff check src data_generator schema_cli airflow tests scripts
pytest -m guard -v
pytest -v
```
