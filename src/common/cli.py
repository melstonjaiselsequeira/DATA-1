"""Common platform CLI entrypoint (`data1-pipeline` / `python -m src.common.cli`)."""

from __future__ import annotations

import json
import os
import sys
import webbrowser
from pathlib import Path

import click

from src.common.env_validation import validate_environment
from src.common.health import run_health_checks
from src.common.runner import (
    run_bronze_layer,
    run_full_medallion,
    run_gold_layer,
    run_silver_layer,
)
from src.common.settings import load_settings


@click.group(name="data1-pipeline")
def main() -> None:
    """DATA-1 platform foundation, validation, health, and Medallion CLI."""


@main.command("validate-env")
@click.option("--project-root", type=click.Path(path_type=Path), default=None)
@click.option("--config-dir", type=click.Path(path_type=Path), default=None)
def cmd_validate_env(project_root: Path | None, config_dir: Path | None) -> None:
    """Validate environment variables, secrets hygiene, and project directory layout."""
    settings = load_settings(config_dir=config_dir)
    result = validate_environment(settings=settings, project_root=project_root)
    payload = {
        "passed": result.passed,
        "project_root": str(result.project_root),
        "config_dir": str(result.config_dir),
        "issues": result.issues,
        "warnings": result.warnings,
    }
    click.echo(json.dumps(payload, indent=2))
    if not result.passed:
        sys.exit(1)


@main.command("health")
@click.option("--timeout", type=float, default=3.0, show_default=True)
@click.option("--require-live", is_flag=True, default=False)
def cmd_health(timeout: float, require_live: bool) -> None:
    """Check environment readiness and live health of MinIO, ClickHouse, and Airflow."""
    report = run_health_checks(timeout_seconds=timeout)
    click.echo(json.dumps(report.to_dict(), indent=2))
    if not report.environment_valid or (require_live and not report.all_services_healthy):
        sys.exit(1)


@main.command("bronze")
@click.option("--table", type=str, default=None, help="Optional single Bronze table name.")
@click.option("--config-dir", type=click.Path(path_type=Path), default=None)
def cmd_bronze(table: str | None, config_dir: Path | None) -> None:
    """Register Bronze external S3 tables and partition views."""
    settings = load_settings(config_dir=config_dir)
    click.echo(json.dumps(run_bronze_layer(settings=settings, table_name=table), indent=2))


@main.command("silver")
@click.option("--table", type=str, default=None, help="Optional single Silver table name.")
@click.option("--config-dir", type=click.Path(path_type=Path), default=None)
@click.option("--no-strict-fk", is_flag=True, default=False)
def cmd_silver(table: str | None, config_dir: Path | None, no_strict_fk: bool) -> None:
    """Run YAML-configured Silver transformations, deduplication, SCD2, and FK checks."""
    settings = load_settings(config_dir=config_dir)
    click.echo(
        json.dumps(
            run_silver_layer(settings=settings, table_name=table, strict_fk=not no_strict_fk),
            indent=2,
        )
    )


@main.command("gold")
@click.option("--table", type=str, default=None, help="Optional single Gold table name.")
@click.option("--config-dir", type=click.Path(path_type=Path), default=None)
def cmd_gold(table: str | None, config_dir: Path | None) -> None:
    """Run YAML-configured Gold analytical aggregations with tenant guard enforcement."""
    settings = load_settings(config_dir=config_dir)
    click.echo(json.dumps(run_gold_layer(settings=settings, table_name=table), indent=2))


@main.command("urls")
@click.option("--open", "open_browser", is_flag=True, default=False, help="Open all UIs in your default browser.")
def cmd_urls(open_browser: bool) -> None:
    """Print clickable URLs for Airflow UI, MinIO Console, and ClickHouse Play."""
    settings = load_settings()
    airflow_port = os.getenv("AIRFLOW_WEBSERVER_PORT", "8080")
    minio_console_port = os.getenv("MINIO_CONSOLE_PORT", "9011")
    ch_host = settings.clickhouse.host
    ch_port = settings.clickhouse.port

    endpoints = [
        ("Apache Airflow UI", f"http://localhost:{airflow_port}"),
        ("MinIO Web Console", f"http://localhost:{minio_console_port}"),
        ("ClickHouse Play UI", f"http://{ch_host}:{ch_port}/play"),
        ("MinIO S3 API", settings.minio.endpoint),
    ]
    click.echo("DATA-1 Live Web Dashboards & Endpoints:")
    for label, url in endpoints:
        click.echo(f"  - {label:<20}: {url}")
    if open_browser:
        for _, url in endpoints[:3]:
            webbrowser.open(url)


@main.command("all")
@click.option("--config-dir", type=click.Path(path_type=Path), default=None)
def cmd_all(config_dir: Path | None) -> None:
    """Run the full Bronze -> Silver -> Gold Medallion pipeline."""
    click.echo(json.dumps(run_full_medallion(config_dir=config_dir), indent=2))


if __name__ == "__main__":
    main()
