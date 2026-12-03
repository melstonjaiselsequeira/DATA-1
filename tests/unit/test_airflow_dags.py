"""Unit tests for Airflow DAG AST validity, structured logging, failure hooks, and dynamic YAML wiring."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.unit
def test_airflow_dags_parse_and_use_dynamic_yaml_task_generation() -> None:
    dags_dir = PROJECT_ROOT / "airflow" / "dags"
    dag_files = sorted(dags_dir.glob("*.py"))
    assert len(dag_files) == 2

    for dag_file in dag_files:
        tree = ast.parse(dag_file.read_text(encoding="utf-8"), filename=str(dag_file))
        assert tree is not None

    src = (dags_dir / "data1_medallion_dag.py").read_text(encoding="utf-8")
    assert "load_all_bronze_configs" in src
    assert "load_all_silver_configs" in src
    assert "load_all_gold_configs" in src
    assert "build_gold_ddl" in src
    assert 'TaskGroup(group_id="bronze_layer")' in src
    assert 'TaskGroup(group_id="silver_layer")' in src
    assert 'TaskGroup(group_id="gold_layer")' in src
    assert 'task_id="validate_configs_and_data_readiness"' in src
    assert 'task_id="validate_silver_quality"' in src
    assert 'task_id="verify_final_tenant_isolation"' in src

    # Ensure table tasks are not hardcoded
    for tbl in ("holdings", "securities", "fee_schedules", "statements", "trades", "transactions"):
        assert f'task_id="bronze_{tbl}"' not in src
        assert f'task_id="silver_{tbl}"' not in src


@pytest.mark.unit
def test_airflow_dags_configure_logging_retries_and_failure_callbacks() -> None:
    dags_dir = PROJECT_ROOT / "airflow" / "dags"
    for filename in ("data1_medallion_dag.py", "data1_seed_and_upload_dag.py"):
        src = (dags_dir / filename).read_text(encoding="utf-8")
        assert "get_logger(" in src
        assert '"on_failure_callback"' in src
        assert '"retries": 1' in src
        assert "catchup=False" in src
