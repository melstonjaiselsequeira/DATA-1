"""DATA-1 synthetic wealth-management ORC dataset generator package."""

from data_generator.config import (
    COLLISION_ACCOUNT_ID,
    COLLISION_CLIENT_ID,
    COLLISION_ORGS,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
    DEFAULT_SEED,
    ORGANISATIONS,
    PROCESSING_DATES,
    PROFILES,
)
from data_generator.generator import GenerationReport, WealthDataGenerator
from data_generator.partitioning import (
    build_object_key,
    build_relative_partition_path,
    parse_partition_path,
)
from data_generator.schemas import TABLE_ORDER, TABLE_SCHEMAS
from data_generator.uploader import UploadReport, upload_orc_dataset
from data_generator.validator import (
    DatasetValidationError,
    ValidationReport,
    validate_generated_dataset,
)
from src.common.tz import ensure_pyarrow_tzdata

ensure_pyarrow_tzdata()

__all__ = [
    "COLLISION_ACCOUNT_ID",
    "COLLISION_CLIENT_ID",
    "COLLISION_ORGS",
    "COLLISION_PORTFOLIO_ID",
    "COLLISION_TRADE_ID",
    "DEFAULT_SEED",
    "ORGANISATIONS",
    "PROCESSING_DATES",
    "PROFILES",
    "TABLE_ORDER",
    "TABLE_SCHEMAS",
    "DatasetValidationError",
    "GenerationReport",
    "UploadReport",
    "ValidationReport",
    "WealthDataGenerator",
    "build_object_key",
    "build_relative_partition_path",
    "parse_partition_path",
    "upload_orc_dataset",
    "validate_generated_dataset",
]
