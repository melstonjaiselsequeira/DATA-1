"""Manual Airflow utility DAG to generate synthetic wealth ORC data and upload to MinIO."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.operators.python import PythonOperator

from airflow import DAG
from data_generator.generator import WealthDataGenerator
from data_generator.uploader import upload_orc_dataset
from data_generator.validator import validate_generated_dataset
from src.common.logging_utils import get_logger
from src.common.minio_client import MinIOClient
from src.common.settings import load_settings

logger = get_logger("data1.airflow.seed_minio")


def _on_seed_failure(context: dict[str, Any]) -> None:
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "Seed DAG task failed",
        extra={
            "event": "airflow_seed_failed",
            "task_id": getattr(ti, "task_id", "unknown"),
            "error_type": type(exc).__name__ if exc else "UnknownError",
        },
    )


def _generate_validate_and_upload() -> dict[str, int | str]:
    settings = load_settings()
    out_dir = Path("/tmp/data1_wealth_orc")
    gen = WealthDataGenerator(seed=settings.seed, profile="demo")
    gen_rep = gen.generate(out_dir)

    val_rep = validate_generated_dataset(out_dir)
    if not val_rep.passed:
        raise ValueError(f"Generated dataset failed validation: {val_rep.errors}")

    minio = MinIOClient(settings.minio)
    up_rep = upload_orc_dataset(out_dir, minio, clean_first=True)
    summary: dict[str, int | str] = {
        "seed": gen_rep.seed,
        "profile": gen_rep.profile,
        "files_uploaded": up_rep.verified_remote_objects,
        "total_rows": gen_rep.total_rows,
        "bucket": up_rep.bucket,
    }
    logger.info("Synthetic ORC generation and MinIO upload succeeded", extra={"event": "airflow_seed_ok", **summary})
    return summary


with DAG(
    dag_id="data1_generate_and_seed_minio",
    description="Generate deterministic synthetic wealth ORC files and upload to MinIO Bronze bucket",
    default_args={
        "owner": "data1-platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": _on_seed_failure,
    },
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["data1", "wealth", "datagen", "minio"],
) as dag:
    PythonOperator(
        task_id="generate_validate_and_upload_orc",
        python_callable=_generate_validate_and_upload,
    )
