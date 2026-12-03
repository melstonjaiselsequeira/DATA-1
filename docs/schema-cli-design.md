# DATA-1 Schema Auto-Configuration CLI Design

## 1. Purpose

The Schema Auto-Configuration CLI (`schema_cli/`) accelerates onboarding new raw vendor datasets into the Bronze layer by inspecting real data files, inferring column schemas and ClickHouse Bronze types, detecting Hive partition hints, and emitting a **draft Bronze YAML configuration** with explicit review markers for inferred or uncertain metadata.

---

## 2. CLI Command & Arguments

- **Installed Entrypoint**: `data1-schema-cli` (also invocable as `python -m schema_cli`)
- **Usage**:
  ```bash
  data1-schema-cli <INPUT_FILE> [OPTIONS]
  ```
- **Arguments & Options**:
  | Flag / Arg | Required | Default | Description |
  | --- | --- | --- | --- |
  | `INPUT_FILE` | Yes | — | Path to a local `.orc`, `.parquet`, `.csv`, `.json`, or `.jsonl` file |
  | `-o, --output <PATH>` | No | stdout | Destination file path for the generated draft Bronze YAML (creates parent directories automatically) |
  | `--table-name <NAME>` | No | Inferred from path/filename | Override inferred Bronze table identifier |
  | `--bucket <BUCKET>` | No | `bronze` | Target MinIO bucket name |
  | `--path-prefix <PREFIX>` | No | `source/<table_name>` | Override MinIO prefix under the bucket |

---

## 3. Supported Input Formats & Schema Inspection

| Extension | Reader Implementation | Notes |
| --- | --- | --- |
| `.orc` | `pyarrow.orc.read_table` | Primary DATA-1 raw format; automatic `TZDIR` via `tzdata` on Windows |
| `.parquet` | `pyarrow.parquet.read_table` | Inspects full Arrow schema + sample stats; emits warning to convert to ORC for Bronze |
| `.csv` | `pyarrow.csv.read_csv` | Infers types from CSV data; emits warning to convert to ORC for Bronze |
| `.json` / `.jsonl` | `pyarrow.json.read_json` | Infers types from newline-delimited JSON; emits warning to convert to ORC for Bronze |

---

## 4. Type Inference & Uncertainty / Review Marking

### Arrow → ClickHouse Bronze Type Mapping
- `string` / `large_string` → `String` (`confidence: high`, downgraded to `medium` if string matches ISO date/timestamp or contains whitespace)
- `bool` → `Bool` (`confidence: high`)
- `int8/16/32/64`, `uint8/16/32/64` → matching ClickHouse `Int*` / `UInt*` (`confidence: high`)
- `float32` / `float64` → `Float32` / `Float64` (`confidence: medium`, `review_note`: verify whether exact `Decimal` is needed in Silver)
- `decimal(p, s)` → `Decimal(p, s)` (`confidence: high`)
- `date32` / `date64` → `Date` (`confidence: high`)
- `timestamp` → `DateTime` (`confidence: medium`, `review_note`: verify timezone semantics)
- `null` / unmapped / 100% NULL sampled column → `String` (`confidence: low`, `review_note: "REVIEW REQUIRED: ..."`)

### Partition Path & Metadata Detection
- Scans `INPUT_FILE` path for `organisation_id=<org>` and `processing_date=<YYYY-MM-DD>`.
- If detected: infers `table_name` from the directory immediately preceding `organisation_id=...` and marks `Partition path found: True`.
- If not detected: infers `table_name` from filename stem, marks `Partition path found: False`, inserts default partition regexes, and emits a header warning requiring human verification.
- Any source payload column named `organisation_id` or `processing_date` is flagged with a warning and excluded from raw payload `columns` so partition columns remain path-derived.

---

## 5. Generated YAML Output Behavior

- Header comment banner explicitly marks `# AUTO-GENERATED DRAFT BRONZE CONFIGURATION — REVIEW REQUIRED BEFORE PRODUCTION`, sampled row count, partition detection status, and warnings list.
- Every column carries `inferred: true`, `confidence: high | medium | low`, and optional `review_note`.
- Output YAML is guaranteed to validate cleanly against `BronzeConfig` (`src/config_engine/models.py`).
- Prints to stdout when `-o/--output` is omitted; writes UTF-8 file and prints a concise summary when `-o/--output` is provided.

---

## 6. Error Handling

Returns clear, user-friendly error messages on `stderr` and exits with non-zero status (`1`) for:
- Missing file path (`Input file does not exist`)
- Directory passed instead of file (`Input path is not a file`)
- Unsupported file extension (`Unsupported file extension '.txt'. Supported formats: [...]`)
- Corrupted/unreadable ORC, Parquet, CSV, or JSON files (`Failed to read schema from ...`)
- Files containing zero usable payload columns

---

## 7. Automated Test Coverage (`tests/unit/test_schema_cli.py`)

1. Inspect real generated wealth-management ORC file with Hive partition path → verify `Partition path found: True`, `REVIEW REQUIRED` annotations, and `BronzeConfig` schema validation.
2. Verify 100% column-name and ClickHouse type parity between `data1-schema-cli` output and all 11 curated `configs/bronze/*.yaml` files.
3. Inspect CSV file without partition path and 100%-NULL column → verify warning header, `confidence: low`, and `REVIEW REQUIRED` note; inspect Parquet file writing to stdout → verify valid YAML output.
4. Error-path tests: missing file, unsupported extension, corrupted ORC payload → verify non-zero exit code and clear error message.
