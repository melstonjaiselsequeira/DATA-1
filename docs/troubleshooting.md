# DATA-1 Troubleshooting & Docker Safety Guide

## 1. Docker Safety & Project Isolation
DATA-1 uses Compose project name **`data1`**, container prefix `data1-*`, dedicated volumes (`data1_minio_data`, `data1_clickhouse_data`, `data1_airflow_pg_data`, `data1_airflow_logs`), and network `data1_net`. Always scope Compose commands with `-p data1` and **never** run `docker system prune`, `docker volume prune`, or `down -v` against unrelated projects.

## 2. Windows Port Conflicts (`9000` / `9001`)
- Host ports used: MinIO API `9000`, MinIO Console `9011` (avoids Windows Hyper-V excluded port `9001`), ClickHouse HTTP `8123`, ClickHouse Native `9009` (avoids host clash with MinIO `:9000`), Airflow UI `8080`.
- Override any port in `.env` if occupied by another local service.

## 3. Windows PyArrow ORC Timezone Error
- `src/common/tz.py` automatically sets `TZDIR` to the bundled `tzdata` zoneinfo directory on Windows when `src.common`, `data_generator`, or `schema_cli` is imported.

## 4. MinIO Public Registry Restriction
- Legacy public anonymous pulls for `minio/minio` and `quay.io/minio/minio` were discontinued. DATA-1 runs `cgr.dev/chainguard/minio:latest` and bootstraps the `bronze` bucket via `boto3` in `data1-minio-init`.

## 5. ClickHouse 24.8 `LowCardinality(Date)` on S3 `_path`
- ClickHouse's virtual `_path` column has type `LowCardinality(String)`. `src/bronze/engine.py` unwraps `_path` via `CAST(_path AS String)` before casting `processing_date` to `Date`.

## 6. Inspecting Airflow DAG Import Errors
```bash
docker compose -p data1 exec -T airflow-scheduler airflow dags list-import-errors
```
