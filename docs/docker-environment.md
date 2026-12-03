# DATA-1 Docker Environment Guide

## 1. Services, Isolation & Dependency Graph

`docker-compose.yml` uses the dedicated Docker Compose project name **`data1`**, unique container prefixes (`data1-*`), dedicated named volumes (`data1_minio_data`, `data1_clickhouse_data`, `data1_airflow_pg_data`, `data1_airflow_logs`), and an isolated bridge network (`data1_net`) so DATA-1 never interferes with other local Docker projects:

| Service | Container Name | Image | Role | Depends On |
| --- | --- | --- | --- | --- |
| `minio` | `data1-minio` | `cgr.dev/chainguard/minio:latest` | S3-compatible object storage for Bronze ORC partitions | — |
| `minio-init` | `data1-minio-init` | `data1-airflow:2.10.3` | Waits for MinIO `/minio/health/live` and idempotently creates the `bronze` bucket | `minio` |
| `clickhouse` | `data1-clickhouse` | `clickhouse/clickhouse-server:24.8` | Analytical warehouse (Bronze S3 views, Silver SCD2/current, Gold engines) | — |
| `airflow-postgres` | `data1-airflow-postgres` | `postgres:15-alpine` | Airflow metadata database | — |
| `airflow-init` | `data1-airflow-init` | `data1-airflow:2.10.3` | Runs `airflow db migrate` and bootstraps admin user | `airflow-postgres` (healthy), `minio-init` (completed), `clickhouse` (healthy) |
| `airflow-webserver` | `data1-airflow-webserver` | `data1-airflow:2.10.3` | Airflow Web UI & REST API | `airflow-init` (completed), `minio-init`, `clickhouse` |
| `airflow-scheduler` | `data1-airflow-scheduler` | `data1-airflow:2.10.3` | Airflow LocalExecutor scheduler | `airflow-init` (completed), `minio-init`, `clickhouse` |

---

## 2. Port Mapping & Endpoints

All ports and credentials are controlled via `.env` (copied from `.env.example`):

| Service | Host Port | Container Port | URL / Endpoint | Env Variable(s) |
| --- | :---: | :---: | --- | --- |
| MinIO S3 API | `9000` | `9000` | `http://localhost:9000` | `MINIO_API_PORT`, `MINIO_ENDPOINT` |
| MinIO Web Console | `9011` | `9001` | `http://localhost:9011` | `MINIO_CONSOLE_PORT` (avoids Windows reserved port `9001`) |
| ClickHouse HTTP | `8123` | `8123` | `http://localhost:8123` | `CLICKHOUSE_HTTP_PORT` |
| ClickHouse Native TCP | `9009` | `9000` | `localhost:9009` | `CLICKHOUSE_NATIVE_PORT` (avoids host clash with MinIO `:9000`) |
| Apache Airflow UI | `8080` | `8080` | `http://localhost:8080` | `AIRFLOW_WEBSERVER_PORT` |

Inside the `data1_net` Docker network, containers communicate using service DNS names (`http://minio:9000`, `clickhouse:8123`, `airflow-postgres:5432`).

---

## 3. Persistent Volumes & Health Checks

### Persistent Volumes (Dedicated to `data1`)
- `data1_minio_data` → `/data` (MinIO buckets & ORC partitions)
- `data1_clickhouse_data` → `/var/lib/clickhouse` (ClickHouse databases & MergeTree data parts)
- `data1_airflow_pg_data` → `/var/lib/postgresql/data` (Airflow DAG runs & task history)
- `data1_airflow_logs` → `/opt/airflow/logs` (Airflow task execution logs)

### Health Checks
- `airflow-postgres`: `pg_isready -U ${AIRFLOW_DB_USER}`
- `clickhouse`: `wget --spider http://localhost:8123/ping`
- `airflow-webserver`: `curl --fail http://localhost:8080/health`
- `airflow-scheduler`: `airflow jobs check --job-type SchedulerJob --hostname "$HOSTNAME"`
- `minio`: probed via `/minio/health/live` by `minio-init` and `data1-pipeline health` (distroless Chainguard image has no shell/curl inside the container).

---

## 4. Reproducible Startup & Verification Commands

```bash
# 1. Create local environment file from template
cp .env.example .env

# 2. Validate Docker Compose syntax & interpolated variables
docker compose config --quiet

# 3. Build custom Airflow image and start all services
docker compose up -d --build

# 4. Inspect running container health
docker compose ps

# 5. Run live platform health check (exits 0 only when env + MinIO + ClickHouse + Airflow are all healthy)
data1-pipeline health --require-live

# 6. Run live Docker infrastructure integration tests
pytest tests/integration/test_docker_environment.py -v

# 7. Stop services (add -v to wipe persistent volumes)
docker compose down
```
