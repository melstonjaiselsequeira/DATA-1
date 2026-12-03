"""Standalone Schema Auto-Configuration CLI (`data1-schema-cli` / `python -m schema_cli`)."""

from __future__ import annotations

import sys
from pathlib import Path

import click

from schema_cli.inspector import SchemaInspectionError, inspect_file, render_draft_yaml


@click.command(name="data1-schema-cli")
@click.argument("input_file", type=click.Path(path_type=Path))
@click.option(
    "-o",
    "--output",
    type=click.Path(path_type=Path),
    default=None,
    help="Output file path for generated draft Bronze YAML (defaults to stdout).",
)
@click.option("--table-name", type=str, default=None, help="Override inferred Bronze table name.")
@click.option("--bucket", type=str, default="bronze", show_default=True, help="Target MinIO bucket.")
@click.option("--path-prefix", type=str, default=None, help="Override MinIO object path prefix.")
def main(
    input_file: Path,
    output: Path | None,
    table_name: str | None,
    bucket: str,
    path_prefix: str | None,
) -> None:
    """Inspect a raw data file and emit a validated draft Bronze YAML configuration."""
    try:
        result = inspect_file(
            input_path=input_file,
            table_name=table_name,
            bucket=bucket,
            path_prefix=path_prefix,
        )
        yaml_text = render_draft_yaml(result, source_file=input_file)
    except SchemaInspectionError as exc:
        click.echo(f"ERROR: {exc}", err=True)
        sys.exit(1)

    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(yaml_text, encoding="utf-8")
        click.echo(
            f"Draft Bronze YAML written to {output} "
            f"(table='{result.table_name}', columns={len(result.draft_config['columns'])}, "
            f"warnings={len(result.warnings)})"
        )
    else:
        click.echo(yaml_text)


if __name__ == "__main__":
    main()
