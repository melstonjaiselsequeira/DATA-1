"""Reproducible End-to-End Technical Demo Script for DATA-1 Wealth-Management Platform."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from data_generator.config import (
    COLLISION_CLIENT_ID,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
)
from data_generator.generator import WealthDataGenerator
from data_generator.partitioning import build_object_key
from data_generator.uploader import upload_orc_dataset
from data_generator.validator import validate_generated_dataset
from src.common.clickhouse_client import ClickHouseClient
from src.common.minio_client import MinIOClient
from src.common.runner import run_full_medallion
from src.common.settings import load_settings


def _banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)


def main() -> None:
    settings = load_settings()
    output_dir = Path("data/generated")

    _banner("1. SYNTHETIC WEALTH-MANAGEMENT ORC GENERATION & MINIO UPLOAD")
    gen = WealthDataGenerator(seed=settings.seed, profile="demo")
    gen_rep = gen.generate(output_dir)
    val_rep = validate_generated_dataset(output_dir)
    if not val_rep.passed:
        raise RuntimeError(f"Dataset validation failed: {val_rep.errors}")
    print(
        f"Generated & validated {gen_rep.files_written} ORC files ({gen_rep.total_rows} rows) "
        f"across {len(gen_rep.tables)} tables, {len(gen_rep.organisations)} orgs, "
        f"and {len(gen_rep.processing_dates)} dates."
    )

    minio = MinIOClient(settings.minio)
    up_rep = upload_orc_dataset(output_dir, minio, clean_first=True)
    print(
        f"Uploaded & verified {up_rep.verified_remote_objects} ORC files to "
        f"s3://{up_rep.bucket}/{up_rep.source_prefix}/."
    )

    _banner("2. STANDALONE SCHEMA AUTO-CONFIGURATION CLI DEMO")
    sample_orc = output_dir / build_object_key("clients", "org_meridian", "2025-01-01")
    draft_yaml = Path("data/cli_output/draft_clients_bronze.yaml")
    subprocess.run(
        [sys.executable, "-m", "schema_cli", str(sample_orc), "-o", str(draft_yaml)],
        check=True,
    )
    print("\n".join(draft_yaml.read_text(encoding="utf-8").splitlines()[:24]))

    _banner("3. CONFIGURATION-DRIVEN MEDALLION PIPELINE (BRONZE -> SILVER -> GOLD)")
    results = run_full_medallion(config_dir=settings.config_dir, strict_fk=True)
    print(
        f"Bronze tables registered : {len(results['bronze'])}\n"
        f"Silver tables loaded     : {len(results['silver'])}\n"
        f"Gold tables refreshed    : {len(results['gold'])}"
    )

    ch = ClickHouseClient(settings.clickhouse)
    try:
        _banner("4. CROSS-ORGANISATION COLLISION ISOLATION PROOF")
        for row in ch.query_dicts(
            "SELECT organisation_id, client_id, client_name, client_segment, risk_profile, country_code, version_num "
            f"FROM silver.clients_current WHERE client_id = '{COLLISION_CLIENT_ID}' ORDER BY organisation_id"
        ):
            print(f"  Silver client  -> {row}")

        for row in ch.query_dicts(
            "SELECT organisation_id, portfolio_id, portfolio_name, currency, toFloat64(latest_holdings_value) AS mv "
            f"FROM gold.gold_portfolio_valuations FINAL WHERE portfolio_id = '{COLLISION_PORTFOLIO_ID}' ORDER BY organisation_id"
        ):
            print(f"  Gold portfolio -> {row}")

        _banner("5. SCD TYPE 2 CHANGE HISTORY PROOF (org_meridian)")
        for row in ch.query_dicts(
            "SELECT version_num, risk_profile, valid_from, valid_to, is_current "
            f"FROM silver.clients_history WHERE organisation_id = 'org_meridian' AND client_id = '{COLLISION_CLIENT_ID}' ORDER BY version_num"
        ):
            print(f"  Client SCD2 -> {row}")
        for row in ch.query_dicts(
            "SELECT version_num, status, valid_from, valid_to, is_current "
            f"FROM silver.trades_history WHERE organisation_id = 'org_meridian' AND trade_id = '{COLLISION_TRADE_ID}' ORDER BY version_num"
        ):
            print(f"  Trade SCD2  -> {row}")

        _banner("6. GOLD CLICKHOUSE ENGINES & TENANT AUM SUMMARY")
        for row in ch.query_dicts(
            "SELECT name, engine FROM system.tables WHERE database = 'gold' ORDER BY name"
        ):
            print(f"  Gold object -> {row['name']}: {row['engine']}")
        for row in ch.query_dicts(
            "SELECT organisation_id, currency, round(toFloat64(sum(total_market_value)), 2) AS total_mv, "
            "sum(position_count) AS positions "
            "FROM gold.gold_org_aum_summary GROUP BY organisation_id, currency ORDER BY organisation_id"
        ):
            print(f"  Gold AUM    -> {row}")
    finally:
        ch.close()

    _banner("LIVE WEB DASHBOARDS (Ctrl+Click in Terminal)")
    airflow_port = os.getenv("AIRFLOW_WEBSERVER_PORT", "8080")
    minio_console_port = os.getenv("MINIO_CONSOLE_PORT", "9011")
    print(f"  Apache Airflow UI  : http://localhost:{airflow_port}")
    print(f"  MinIO Web Console  : http://localhost:{minio_console_port}")
    print(f"  ClickHouse Play UI : http://{settings.clickhouse.host}:{settings.clickhouse.port}/play")

    _banner("DEMO COMPLETED SUCCESSFULLY")


if __name__ == "__main__":
    main()
