# DATA-1 System Architecture

## 1. Architectural Overview

DATA-1 is a configuration-driven, multi-tenant Medallion data platform (**Bronze → Silver → Gold**) designed for a synthetic **wealth-management** domain. Every layer is governed by validated YAML configurations (`configs/`), orchestrated by **Apache Airflow**, backed by **MinIO** (S3-compatible object storage for raw Apache ORC files) and **ClickHouse** (analytical database), and packaged reproducibly in **Docker Compose**.

```mermaid
flowchart TB
    subgraph LocalDev["Local CLI & Developer Tooling"]
        GEN["Synthetic Wealth Data Generator\n(data_generator/, PyArrow ORC, Fixed Seed)"]
        CLI["Schema Auto-Config CLI\n(schema_cli/, Draft Bronze YAML)"]
        TESTS["Automated Test Suite\n(tests/unit, integration, e2e + Tenant Guards)"]
    end

    subgraph ConfigRepo["YAML Configuration Repository (configs/)"]
        BCFG["configs/bronze/*.yaml\n(11 Tables)"]
        SCFG["configs/silver/*.yaml\n(11 Normalized Tables)"]
        GCFG["configs/gold/*.yaml\n(6 Analytical Tables)"]
    end

    subgraph DockerStack["Docker Compose Infrastructure (project: data1, network: data1_net)"]
        subgraph ObjectStore["MinIO Object Storage (:9000 API / :9011 Console)"]
            MINIO[("s3://bronze/source/<table>/\norganisation_id=<org>/\nprocessing_date=<YYYY-MM-DD>/data.orc")]
        end

        subgraph Orchestration["Apache Airflow 2.10 (:8080 UI)"]
            PG[("PostgreSQL 15\nMetadata DB")]
            SCHED["Airflow Scheduler\n(LocalExecutor)"]
            WEB["Airflow Webserver"]
            DAGS["Dynamic YAML-Driven DAGs\n(airflow/dags/)"]
            SCHED --- PG
            WEB --- PG
            DAGS --> SCHED
        end

        subgraph Warehouse["ClickHouse 24.8 (:8123 HTTP / :9009 Native)"]
            BRONZE[("bronze.*_raw (S3 Engine)\n+ bronze.* (Partition Views)")]
            SILVER[("silver.*_history (SCD2 MergeTree)\n+ silver.*_current (ReplacingMergeTree)")]
            GOLD[("gold.* (Summing / Replacing /\nAggregating / MergeTree)")]
        end
    end

    GEN -->|"231 Partitioned ORC Files\n(11 Tables x 3 Orgs x 7 Dates)"| MINIO
    MINIO -.->|"Sample ORC Inspection"| CLI
    CLI -.->|"Draft YAML + Review Markers"| BCFG
    BCFG --> DAGS
    SCFG --> DAGS
    GCFG --> DAGS
    MINIO -->|"In-Place S3 Engine Read\n(Zero Raw Mutation)"| BRONZE
    SCHED -->|"Bronze DDL Registration"| BRONZE
    BRONZE -->|"Silver Config Engine\n(Dedup + SCD2 + FK Checks)"| SILVER
    SILVER -->|"Gold Config Engine\n+ Tenant Isolation Guards"| GOLD
    TESTS -.->|"Validates Configs, Guards,\nBronze, Silver, Gold, Airflow"| Warehouse
```

---

## 2. Core Platform Components

### 2.1 Docker Compose Environment (`docker-compose.yml`)
- **`minio`** (`cgr.dev/chainguard/minio:latest`): Provides S3-compatible storage on `9000` (API) and `${MINIO_CONSOLE_PORT:-9011}:9001` (Web Console; `9011` avoids Windows Hyper-V excluded port `9001`).
- **`minio-init`**: One-shot container waiting for `/minio/health/live` and idempotently creating the `bronze` bucket via `boto3`.
- **`clickhouse`** (`clickhouse/clickhouse-server:24.8`): Analytical warehouse exposed on `8123` (HTTP) and `${CLICKHOUSE_NATIVE_PORT:-9009}:9000` (Native TCP, avoiding port `9000` collision with MinIO). Bootstraps `bronze`, `silver`, and `gold` databases via init SQL.
- **`airflow-postgres`**, **`airflow-init`**, **`airflow-webserver`**, **`airflow-scheduler`**: Local Apache Airflow 2.10.3 using `LocalExecutor` (parallel task execution without Redis/Celery overhead) with `./src`, `./configs`, `./data_generator`, and `./airflow/dags` mounted.

### 2.2 Synthetic ORC Generator (`data_generator/`)
- Generates 100% synthetic wealth-management records across **11 relational tables**, **3 organisations** (`org_meridian`, `org_vanguardia`, `org_solstice`), and **7 processing dates** (`2025-01-01` through `2025-01-07`) using a fixed random seed (`DATA1_SEED=20250101`).
- Writes Apache ORC files using `pyarrow.orc.write_table` with strict schemas that **omit** `organisation_id` and `processing_date` from the raw payload so partition metadata comes strictly from MinIO paths.

### 2.3 Bronze Layer (`src/bronze/`, `configs/bronze/`)
- Reads raw ORC files **in-place** from MinIO without duplicating storage or altering raw payloads.
- Two-object pattern per table:
  1. `bronze.<table>_raw` (`ENGINE = S3('http://minio:9000/bronze/source/<table>/organisation_id=*/processing_date=*/*.orc', ..., 'ORC')`)
  2. `bronze.<table>` (`VIEW`) exposing raw payload columns untouched plus `organisation_id`, `processing_date`, and `_source_path` extracted via `CAST(extract(CAST(_path AS String), ...) ...)` (unwrapping ClickHouse's `LowCardinality(String)` virtual `_path` column).

### 2.4 Configuration Engine (`src/config_engine/`)
- Pydantic v2 schema validators for Bronze, Silver, and Gold YAML files.
- Topological dependency resolver (`sort_silver_configs`) ensuring parent entities always run before child entities and rejecting cycles or unknown references with explicit errors.

### 2.5 Silver Layer (`src/silver/`, `configs/silver/`)
- Compiles validated Silver YAML files into idempotent ClickHouse SQL:
  - Cleaning, typing, decimal scaling, null coalescing, and invalid-record filtering.
  - Organisation-aware deduplication (`PARTITION BY organisation_id, <business_key>`).
  - Dual-table SCD Type 2 history (`silver.<table>_history`, `MergeTree`, SHA-256 `record_hash`, `lagInFrame` no-op suppression, `valid_from`/`valid_to`/`is_current`) + current state (`silver.<table>_current`, `ReplacingMergeTree`).
  - Automated tenant-scoped parent-child referential integrity verification (`LEFT ANTI JOIN` requiring `c.organisation_id = p.organisation_id`).

### 2.6 Gold Layer & Tenant Isolation Guard Engine (`src/gold/`, `configs/gold/`)
- Compiles validated Gold YAML multi-table aggregations across normalized Silver tables using deliberately selected ClickHouse engines (`SummingMergeTree`, `ReplacingMergeTree`, `AggregatingMergeTree` + merge view, `MergeTree`).
- **Tenant Isolation Guard Engine** (`src/gold/guards.py`) blocks execution if `organisation_id` is absent from `SELECT`, `GROUP BY` (YAML and parsed SQL), ClickHouse `ORDER BY`, any `JOIN` predicate, or any companion `read_view`.

### 2.7 Schema Auto-Configuration CLI (`schema_cli/`)
- Standalone executable CLI (`data1-schema-cli`) inspecting ORC, Parquet, CSV, or JSON/JSONL files via PyArrow and producing validated draft Bronze YAML configs with clear review markers (`inferred`, `confidence`, `review_note`, and header warnings).

### 2.8 Testing Architecture (`tests/`)
- `tests/unit/`: Fast offline tests for YAML validation, synthetic ORC generation, Schema CLI, DDL compilation, DAG AST checks, and **negative mutation Tenant Guard tests** (`@pytest.mark.guard`).
- `tests/integration/`: Live tests against Dockerized MinIO, ClickHouse, and Airflow verifying partition extraction, Silver dedup/SCD2/FK=0, cross-org collision isolation, and Gold engine/metric reconciliation.
- `tests/e2e/`: Full Medallion execution and idempotency verification.
