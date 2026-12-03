"""Schema inspection and draft Bronze YAML generator for DATA-1."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
import pyarrow.orc as pa_orc
import pyarrow.parquet as pa_parquet
import yaml

from src.common.tz import ensure_pyarrow_tzdata

ensure_pyarrow_tzdata()

ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ISO_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}")
ORG_PART_RE = re.compile(r"organisation_id=([^/\\]+)")
DATE_PART_RE = re.compile(r"processing_date=([0-9]{4}-[0-9]{2}-[0-9]{2})")
SAFE_IDENT_RE = re.compile(r"[^a-zA-Z0-9_]+")

SUPPORTED_EXTENSIONS = {".orc", ".parquet", ".csv", ".json", ".jsonl"}


class SchemaInspectionError(Exception):
    """Raised when an input data file cannot be inspected."""


@dataclass
class InspectionResult:
    table_name: str
    source_format: str
    row_count: int
    partition_detected: bool
    draft_config: dict[str, Any]
    warnings: list[str]


def _sanitize_identifier(raw: str, fallback: str = "unnamed_table") -> str:
    cleaned = SAFE_IDENT_RE.sub("_", raw).strip("_").lower()
    if not cleaned:
        return fallback
    if cleaned[0].isdigit():
        cleaned = f"t_{cleaned}"
    return cleaned


def _arrow_to_clickhouse_type(arrow_type: pa.DataType) -> tuple[str, str, str | None]:
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return ("String", "high", None)
    if pa.types.is_boolean(arrow_type):
        return ("Bool", "high", None)
    if pa.types.is_int8(arrow_type):
        return ("Int8", "high", None)
    if pa.types.is_int16(arrow_type):
        return ("Int16", "high", None)
    if pa.types.is_int32(arrow_type):
        return ("Int32", "high", None)
    if pa.types.is_int64(arrow_type):
        return ("Int64", "high", None)
    if pa.types.is_uint8(arrow_type):
        return ("UInt8", "high", None)
    if pa.types.is_uint16(arrow_type):
        return ("UInt16", "high", None)
    if pa.types.is_uint32(arrow_type):
        return ("UInt32", "high", None)
    if pa.types.is_uint64(arrow_type):
        return ("UInt64", "high", None)
    if pa.types.is_float32(arrow_type):
        return (
            "Float32",
            "medium",
            "REVIEW: Floating-point column; confirm precision or convert to Decimal in Silver.",
        )
    if pa.types.is_float64(arrow_type):
        return (
            "Float64",
            "medium",
            "REVIEW: Floating-point column; verify if monetary Decimal is required in Silver.",
        )
    if pa.types.is_decimal(arrow_type):
        return (f"Decimal({arrow_type.precision}, {arrow_type.scale})", "high", None)
    if pa.types.is_date(arrow_type):
        return ("Date", "high", None)
    if pa.types.is_timestamp(arrow_type):
        return ("DateTime", "medium", "REVIEW: Verify timezone semantics for timestamp column.")
    if pa.types.is_null(arrow_type):
        return (
            "String",
            "low",
            "REVIEW REQUIRED: Column had null/unknown Arrow type; defaulted to String.",
        )
    return (
        "String",
        "low",
        f"REVIEW REQUIRED: Unmapped Arrow type '{arrow_type}'; defaulted to String.",
    )


def _read_table(input_path: Path) -> tuple[pa.Table, str]:
    if not input_path.exists():
        raise SchemaInspectionError(f"Input file does not exist: {input_path}")
    if not input_path.is_file():
        raise SchemaInspectionError(f"Input path is not a file: {input_path}")

    ext = input_path.suffix.lower()
    if ext not in SUPPORTED_EXTENSIONS:
        raise SchemaInspectionError(
            f"Unsupported file extension '{ext}'. Supported formats: {sorted(SUPPORTED_EXTENSIONS)}"
        )

    try:
        ensure_pyarrow_tzdata()
        if ext == ".orc":
            return pa_orc.read_table(str(input_path)), "ORC"
        if ext == ".parquet":
            return pa_parquet.read_table(str(input_path)), "ORC"
        if ext == ".csv":
            return pa_csv.read_csv(str(input_path)), "ORC"
        return pa_json.read_json(str(input_path)), "ORC"
    except Exception as exc:
        raise SchemaInspectionError(
            f"Failed to read schema from '{input_path}' ({ext}): {exc}"
        ) from exc


def _infer_table_and_prefix(input_path: Path) -> tuple[str, str, bool]:
    path_str = input_path.as_posix()
    partition_detected = bool(ORG_PART_RE.search(path_str) and DATE_PART_RE.search(path_str))
    parts = list(input_path.parts)
    for idx, part in enumerate(parts):
        if part.startswith("organisation_id=") and idx > 0:
            tbl = _sanitize_identifier(parts[idx - 1])
            prefix = f"source/{tbl}"
            if idx >= 2 and parts[idx - 2].lower() == "source":
                prefix = f"source/{tbl}"
            return tbl, prefix, partition_detected

    tbl = _sanitize_identifier(input_path.stem)
    return tbl, f"source/{tbl}", partition_detected


def _inspect_column_samples(column: pa.ChunkedArray, arrow_type: pa.DataType) -> list[str]:
    notes: list[str] = []
    total = len(column)
    if total == 0:
        notes.append("REVIEW: Input file contains 0 rows; schema inferred from footer metadata only.")
        return notes
    if column.null_count == total:
        notes.append("REVIEW REQUIRED: 100% of sampled values are NULL; verify actual data type.")
        return notes

    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        non_null = [v.as_py() for v in column if v.is_valid][:25]
        stripped = [s.strip() for s in non_null if isinstance(s, str) and s.strip()]
        if stripped:
            if all(ISO_TS_RE.match(s) for s in stripped):
                notes.append(
                    "INFERRED: String values match ISO timestamp pattern; keep String in Bronze and parse to DateTime in Silver."
                )
            elif all(ISO_DATE_RE.match(s) for s in stripped):
                notes.append(
                    "INFERRED: String values match YYYY-MM-DD date pattern; keep String in Bronze and cast to Date in Silver."
                )
            if any(isinstance(s, str) and s != s.strip() for s in non_null):
                notes.append(
                    "OBSERVED: Leading/trailing whitespace detected; trim in Silver transformation."
                )
    return notes


def inspect_file(
    input_path: Path,
    table_name: str | None = None,
    bucket: str = "bronze",
    path_prefix: str | None = None,
) -> InspectionResult:
    """Inspect a raw input file and return a BronzeConfig-compatible draft dict."""
    table, target_format = _read_table(input_path)
    inferred_table, inferred_prefix, partition_detected = _infer_table_and_prefix(input_path)
    effective_table = _sanitize_identifier(table_name) if table_name else inferred_table
    effective_prefix = path_prefix or (f"source/{effective_table}" if table_name else inferred_prefix)

    warnings: list[str] = []
    if input_path.suffix.lower() != ".orc":
        warnings.append(
            f"Input file extension is '{input_path.suffix.lower()}'; draft Bronze YAML targets "
            "source_format='ORC' per DATA-1 platform standards."
        )
    if not partition_detected:
        warnings.append(
            "Hive-style organisation_id=<org>/processing_date=<date> partition path was NOT "
            "detected; default partition regexes were inserted and require review."
        )
    if table.num_rows == 0:
        warnings.append("Input file has 0 rows; column values could not be sampled.")

    columns_yaml: list[dict[str, Any]] = []
    reserved = {"organisation_id", "processing_date"}

    for field in table.schema:
        col_name = _sanitize_identifier(field.name, fallback="col")
        if col_name in reserved:
            warnings.append(
                f"Excluded payload column '{field.name}' because partition metadata must be "
                "extracted from MinIO partition paths."
            )
            continue

        ch_type, confidence, type_note = _arrow_to_clickhouse_type(field.type)
        sample_notes = _inspect_column_samples(table[field.name], field.type)
        all_notes = [n for n in [type_note, *sample_notes] if n]

        if any("REVIEW REQUIRED" in n for n in all_notes):
            confidence = "low"
        elif all_notes and confidence == "high":
            confidence = "medium"

        col_entry: dict[str, Any] = {
            "name": col_name,
            "type": ch_type,
            "nullable": True,
            "inferred": True,
            "confidence": confidence,
        }
        if all_notes:
            col_entry["review_note"] = " | ".join(all_notes)
        columns_yaml.append(col_entry)

    if not columns_yaml:
        raise SchemaInspectionError(
            f"No usable payload columns found in '{input_path}' after excluding partition keys."
        )

    draft_config: dict[str, Any] = {
        "layer": "bronze",
        "table_name": effective_table,
        "description": (
            f"[DRAFT - REVIEW REQUIRED] Auto-inferred Bronze schema from '{input_path.name}' "
            f"({table.num_rows} sampled rows)."
        ),
        "source_format": target_format,
        "bucket": bucket,
        "path_prefix": effective_prefix,
        "file_glob": "organisation_id=*/processing_date=*/*.orc",
        "partition_columns": [
            {
                "name": "organisation_id",
                "type": "String",
                "path_regex": r"organisation_id=([^/]+)",
            },
            {
                "name": "processing_date",
                "type": "Date",
                "path_regex": r"processing_date=([0-9]{4}-[0-9]{2}-[0-9]{2})",
            },
        ],
        "columns": columns_yaml,
    }

    return InspectionResult(
        table_name=effective_table,
        source_format=target_format,
        row_count=table.num_rows,
        partition_detected=partition_detected,
        draft_config=draft_config,
        warnings=warnings,
    )


def render_draft_yaml(result: InspectionResult, source_file: Path) -> str:
    """Render an InspectionResult as annotated draft Bronze YAML."""
    header = [
        "# =============================================================================",
        "# AUTO-GENERATED DRAFT BRONZE CONFIGURATION — REVIEW REQUIRED BEFORE PRODUCTION",
        f"# Source file inspected : {source_file.name}",
        f"# Sampled rows          : {result.row_count}",
        f"# Partition path found  : {result.partition_detected}",
        "# Action required       : Verify table_name, path_prefix, column types, and review_notes.",
    ]
    if result.warnings:
        header.append("# Warnings:")
        for w in result.warnings:
            header.append(f"#   - {w}")
    header.append(
        "# ============================================================================="
    )
    body = yaml.safe_dump(result.draft_config, sort_keys=False, default_flow_style=False)
    return "\n".join(header) + "\n" + body
