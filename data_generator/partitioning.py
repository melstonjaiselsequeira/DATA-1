"""Consistent Hive-style organisation/date partition path builder and parser.

Standard object key layout inside MinIO bucket `bronze`:

    source/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from data_generator.config import DEFAULT_ORC_FILENAME, DEFAULT_SOURCE_PREFIX

PARTITION_PATH_RE = re.compile(
    r"(?:^|/)(?P<prefix>[^/]+)/(?P<table>[a-zA-Z_][a-zA-Z0-9_]*)/"
    r"organisation_id=(?P<organisation_id>[^/]+)/"
    r"processing_date=(?P<processing_date>[0-9]{4}-[0-9]{2}-[0-9]{2})/"
    r"(?P<filename>[^/]+\.orc)$"
)


@dataclass(frozen=True)
class PartitionCoordinates:
    source_prefix: str
    table_name: str
    organisation_id: str
    processing_date: str
    filename: str


def build_relative_partition_path(
    table_name: str,
    organisation_id: str,
    processing_date: str,
    source_prefix: str = DEFAULT_SOURCE_PREFIX,
    filename: str = DEFAULT_ORC_FILENAME,
) -> Path:
    """Return relative Path `source/<table>/organisation_id=<org>/processing_date=<date>/data.orc`."""
    return (
        Path(source_prefix)
        / table_name
        / f"organisation_id={organisation_id}"
        / f"processing_date={processing_date}"
        / filename
    )


def build_object_key(
    table_name: str,
    organisation_id: str,
    processing_date: str,
    source_prefix: str = DEFAULT_SOURCE_PREFIX,
    filename: str = DEFAULT_ORC_FILENAME,
) -> str:
    """Return POSIX S3/MinIO object key string for a partitioned ORC file."""
    return build_relative_partition_path(
        table_name=table_name,
        organisation_id=organisation_id,
        processing_date=processing_date,
        source_prefix=source_prefix,
        filename=filename,
    ).as_posix()


def parse_partition_path(path_or_key: str | Path) -> PartitionCoordinates:
    """Extract table, organisation_id, and processing_date from a partition path or S3 key."""
    posix = Path(path_or_key).as_posix() if isinstance(path_or_key, Path) else path_or_key.replace("\\", "/")
    match = PARTITION_PATH_RE.search(posix)
    if not match:
        raise ValueError(
            f"Path '{path_or_key}' does not match required partition format "
            "'<prefix>/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/<file>.orc'."
        )
    return PartitionCoordinates(
        source_prefix=match.group("prefix"),
        table_name=match.group("table"),
        organisation_id=match.group("organisation_id"),
        processing_date=match.group("processing_date"),
        filename=match.group("filename"),
    )
