"""Orchestrator for deterministic multi-tenant wealth-management ORC generation."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from pathlib import Path

from data_generator.builders import build_organisation_dataset
from data_generator.config import (
    DEFAULT_SEED,
    DEFAULT_SOURCE_PREFIX,
    ORGANISATIONS,
    PROCESSING_DATES,
    get_profile,
)
from data_generator.orc_writer import write_orc_partition
from data_generator.partitioning import build_relative_partition_path
from data_generator.schemas import TABLE_ORDER, TABLE_SCHEMAS
from src.common.logging_utils import get_logger

logger = get_logger(__name__)


@dataclass
class GenerationReport:
    seed: int
    profile: str
    output_dir: Path
    source_prefix: str
    tables: list[str] = field(default_factory=list)
    organisations: list[str] = field(default_factory=list)
    processing_dates: list[str] = field(default_factory=list)
    files_written: int = 0
    rows_by_table: dict[str, int] = field(default_factory=dict)
    rows_by_organisation: dict[str, int] = field(default_factory=dict)

    @property
    def total_rows(self) -> int:
        return sum(self.rows_by_table.values())


class WealthDataGenerator:
    """Generates deterministic partitioned ORC files for all 11 wealth tables."""

    def __init__(
        self,
        seed: int = DEFAULT_SEED,
        profile: str = "demo",
        source_prefix: str = DEFAULT_SOURCE_PREFIX,
    ) -> None:
        self.seed = seed
        self.profile = get_profile(profile)
        self.source_prefix = source_prefix

    def generate(self, output_dir: str | Path) -> GenerationReport:
        """Write all 11 tables x 3 orgs x 7 dates = 231 non-empty ORC files."""
        root = Path(output_dir)
        root.mkdir(parents=True, exist_ok=True)

        report = GenerationReport(
            seed=self.seed,
            profile=self.profile.name,
            output_dir=root,
            source_prefix=self.source_prefix,
            tables=list(TABLE_ORDER),
            organisations=list(ORGANISATIONS),
            processing_dates=list(PROCESSING_DATES),
            rows_by_table={t: 0 for t in TABLE_ORDER},
            rows_by_organisation={o: 0 for o in ORGANISATIONS},
        )

        for org_idx, org_id in enumerate(ORGANISATIONS):
            rng = random.Random(self.seed + (org_idx + 1) * 10007)
            org_tables = build_organisation_dataset(org_id, self.profile, rng)

            for table_name in TABLE_ORDER:
                schema = TABLE_SCHEMAS[table_name]
                for proc_date in PROCESSING_DATES:
                    rows = org_tables[table_name][proc_date]
                    rel_path = build_relative_partition_path(
                        table_name=table_name,
                        organisation_id=org_id,
                        processing_date=proc_date,
                        source_prefix=self.source_prefix,
                    )
                    written = write_orc_partition(
                        file_path=root / rel_path,
                        schema=schema,
                        rows=rows,
                        allow_empty=False,
                    )
                    report.files_written += 1
                    report.rows_by_table[table_name] += written
                    report.rows_by_organisation[org_id] += written

        logger.info(
            "Wealth-management synthetic ORC dataset generated",
            extra={
                "structured": {
                    "seed": self.seed,
                    "profile": self.profile.name,
                    "tables": len(report.tables),
                    "organisations": len(report.organisations),
                    "dates": len(report.processing_dates),
                    "files_written": report.files_written,
                    "total_rows": report.total_rows,
                }
            },
        )
        return report
