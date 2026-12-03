# DATA-1 — Configuration-Driven Wealth-Management Medallion Platform

DATA-1 is a multi-tenant, configuration-driven Medallion data engineering platform (**Bronze → Silver → Gold**) built on **Docker Compose**, **Apache Airflow**, **MinIO**, **ClickHouse**, **Python**, **PyArrow (ORC)**, and **YAML configurations** for a synthetic **wealth-management** domain.

> **Status**: Complete & Verified End-to-End (Phases 1–14). All 28 requirements (`DATA1-REQ-001`–`DATA1-REQ-028`) verified live against the isolated `data1` Docker Compose stack.

## Domain Scope

- **11 Relational Source Tables**: `organisations`, `advisors`, `clients`, `accounts`, `portfolios`, `holdings`, `securities`, `transactions`, `trades`, `fee_schedules`, `statements`
- **3 Synthetic Wealth Organisations**: `org_meridian` (USD), `org_vanguardia` (EUR), `org_solstice` (GBP)
- **7 Processing Dates**: `2025-01-01` through `2025-01-07` (`231` partitioned ORC files in MinIO)
- **Deliberate Multi-Tenant Collision Scenario**: `CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, and `TRD-COLL-001` seeded across `org_meridian` and `org_vanguardia`

## Repository Structure

```text
DATA-1/
├── AGENTS.md
├── README.md
├── docker-compose.yml
├── .env.example
├── pyproject.toml
├── requirements.txt
├── docker/
│   ├── airflow/
│   └── clickhouse/
├── docs/
│   ├── requirements.md
│   ├── requirements-traceability.md
│   ├── docker-environment.md
│   ├── architecture.md
│   ├── workflow.md
│   ├── data-model.md
│   ├── dataset-description.md
│   ├── dataset-validation-report.md
│   ├── silver-design.md
│   ├── gold-design.md
│   ├── configuration.md
│   ├── schema-cli-design.md
│   ├── testing.md
│   ├── test-report.md
│   ├── troubleshooting.md
│   ├── demo-guide.md
│   ├── video-demo-script.md
│   ├── submission-checklist.md
│   ├── judge-questions-and-answers.md
│   ├── final-assessment-report.md
│   └── implementation-plan.md
├── configs/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── data_generator/
├── schema_cli/
├── airflow/
│   └── dags/
├── src/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── config_engine/
│   └── common/
├── tests/
│   ├── unit/
│   ├── integration/
│   └── e2e/
├── scripts/
└── data/
```

## Documentation Index

- [Requirements Specification](docs/requirements.md)
- [Requirements Traceability Matrix (`DATA1-REQ-*`)](docs/requirements-traceability.md)
- [Docker Environment & Isolation Guide](docs/docker-environment.md)
- [System Architecture](docs/architecture.md)
- [End-to-End Workflow](docs/workflow.md)
- [Wealth-Management Data Model](docs/data-model.md)
- [Dataset Description](docs/dataset-description.md)
- [Independent Dataset Validation Report](docs/dataset-validation-report.md)
- [Silver Layer Design & Collision Scenario](docs/silver-design.md)
- [Gold Layer Design & ClickHouse Engine Decisions](docs/gold-design.md)
- [YAML Configuration Reference](docs/configuration.md)
- [Schema Auto-Configuration CLI Design](docs/schema-cli-design.md)
- [Testing & Guard Guide](docs/testing.md)
- [Testing, Debugging & Verification Report](docs/test-report.md)
- [Troubleshooting & Docker Safety](docs/troubleshooting.md)
- [Reproducible Demo Guide](docs/demo-guide.md)
- [Technical Video Demo Script (5–10 min)](docs/video-demo-script.md)
- [Submission Readiness Checklist](docs/submission-checklist.md)
- [Judge Questions & Answers](docs/judge-questions-and-answers.md)
- [Final Independent Assessment Report](docs/final-assessment-report.md)
- [Phased Implementation Plan](docs/implementation-plan.md)

## Service Endpoints (Docker Compose)

| Service | Host Endpoint | Default Credentials (`.env.example`) |
| --- | --- | --- |
| MinIO S3 API | `http://localhost:9000` | `minioadmin` / `minioadmin123` |
| MinIO Web Console | `http://localhost:9011` | `minioadmin` / `minioadmin123` |
| ClickHouse HTTP | `http://localhost:8123` | `data1` / `data1_secret_password` |
| ClickHouse Native TCP | `localhost:9009` | `data1` / `data1_secret_password` |
| Apache Airflow UI | `http://localhost:8080` | `admin` / `admin` |

## Quick Environment Setup & End-to-End Execution

```bash
cp .env.example .env
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\pip install -e ".[dev]"

# Validate environment & isolated Docker Compose topology (project: data1):
data1-pipeline validate-env
docker compose -p data1 config --quiet

# Launch isolated MinIO, ClickHouse, and Apache Airflow stack:
docker compose -p data1 up -d --build
data1-pipeline health --require-live

# Run complete end-to-end demo (Generate -> ORC -> MinIO -> Schema CLI -> Bronze -> Silver -> Gold):
python scripts/run_demo.py

# Run complete 31-task Medallion DAG through local Apache Airflow:
docker compose -p data1 exec -T airflow-scheduler airflow dags list-import-errors
docker compose -p data1 exec -T airflow-scheduler airflow dags test data1_medallion_pipeline 2025-01-07

# Run full 80-test automated suite (unit, tenant guards, live integration & E2E) + linter:
ruff check src data_generator schema_cli airflow tests scripts
pytest -v
```
