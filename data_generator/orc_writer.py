"""PyArrow Apache ORC serializer and reader helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.orc as pa_orc

from src.common.tz import ensure_pyarrow_tzdata

ensure_pyarrow_tzdata()


class ORCWriteError(Exception):
    """Raised when writing or verifying an ORC partition file fails."""


def write_orc_partition(
    file_path: Path,
    schema: pa.Schema,
    rows: list[dict[str, Any]],
    allow_empty: bool = False,
) -> int:
    """Write rows to a typed Apache ORC file and return the written row count."""
    if not rows and not allow_empty:
        raise ORCWriteError(
            f"Refusing to write empty ORC file at '{file_path}'. Every partition must have >= 1 row."
        )

    file_path.parent.mkdir(parents=True, exist_ok=True)
    columns: dict[str, list[Any]] = {field.name: [] for field in schema}
    for row in rows:
        for field in schema:
            columns[field.name].append(row.get(field.name))

    try:
        table = pa.table(columns, schema=schema)
        pa_orc.write_table(table, str(file_path))
    except Exception as exc:
        raise ORCWriteError(f"Failed writing ORC file '{file_path}': {exc}") from exc

    return table.num_rows


def read_orc_partition(file_path: Path) -> pa.Table:
    """Read an Apache ORC file into a PyArrow Table."""
    ensure_pyarrow_tzdata()
    return pa_orc.read_table(str(file_path))
