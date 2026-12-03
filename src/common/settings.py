"""Environment-driven configuration settings for DATA-1."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


def _load_dotenv_if_present() -> None:
    env_path = Path.cwd() / ".env"
    if env_path.exists():
        load_dotenv(env_path, override=False)


@dataclass(frozen=True)
class MinIOSettings:
    endpoint: str
    internal_endpoint: str
    access_key: str
    secret_key: str
    region: str
    bronze_bucket: str


@dataclass(frozen=True)
class ClickHouseSettings:
    host: str
    port: int
    user: str
    password: str
    bronze_db: str
    silver_db: str
    gold_db: str


@dataclass(frozen=True)
class PlatformSettings:
    minio: MinIOSettings
    clickhouse: ClickHouseSettings
    config_dir: Path
    seed: int


def load_settings(config_dir: str | Path | None = None) -> PlatformSettings:
    """Load platform settings from environment variables and optional .env file."""
    _load_dotenv_if_present()

    resolved_config_dir = Path(
        config_dir or os.getenv("DATA1_CONFIG_DIR", "configs")
    ).resolve()

    minio = MinIOSettings(
        endpoint=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        internal_endpoint=os.getenv("MINIO_INTERNAL_ENDPOINT", "http://minio:9000"),
        access_key=os.getenv("MINIO_ROOT_USER", ""),
        secret_key=os.getenv("MINIO_ROOT_PASSWORD", ""),
        region=os.getenv("MINIO_REGION", "us-east-1"),
        bronze_bucket=os.getenv("MINIO_BRONZE_BUCKET", "bronze"),
    )

    clickhouse = ClickHouseSettings(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        user=os.getenv("CLICKHOUSE_USER", "data1"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        bronze_db=os.getenv("CLICKHOUSE_BRONZE_DB", "bronze"),
        silver_db=os.getenv("CLICKHOUSE_SILVER_DB", "silver"),
        gold_db=os.getenv("CLICKHOUSE_GOLD_DB", "gold"),
    )

    return PlatformSettings(
        minio=minio,
        clickhouse=clickhouse,
        config_dir=resolved_config_dir,
        seed=int(os.getenv("DATA1_SEED", "20250101")),
    )
