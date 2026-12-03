"""CLI entrypoint for DATA-1 synthetic wealth-management ORC generator."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import click

from data_generator.config import DEFAULT_SEED, PROFILES
from data_generator.generator import WealthDataGenerator
from data_generator.uploader import upload_orc_dataset
from data_generator.validator import validate_generated_dataset
from src.common.minio_client import MinIOClient
from src.common.settings import load_settings


@click.group(name="data1-generate")
def main() -> None:
    """Generate, validate, and upload DATA-1 synthetic wealth-management ORC datasets."""


@main.command("generate")
@click.option(
    "--profile",
    type=click.Choice(sorted(PROFILES.keys()), case_sensitive=False),
    default="demo",
    show_default=True,
    help="Dataset scale profile ('small' for fast tests, 'demo' for full demonstrations).",
)
@click.option(
    "--seed",
    type=int,
    default=None,
    help=f"Fixed random seed for reproducibility (defaults to DATA1_SEED or {DEFAULT_SEED}).",
)
@click.option(
    "--output-dir",
    type=click.Path(path_type=Path),
    default=Path("data/generated"),
    show_default=True,
    help="Local output directory for partitioned ORC files.",
)
@click.option(
    "--validate/--no-validate",
    default=True,
    show_default=True,
    help="Validate all generated ORC files immediately after generation.",
)
def cmd_generate(profile: str, seed: int | None, output_dir: Path, validate: bool) -> None:
    """Generate deterministic partitioned ORC files locally."""
    settings = load_settings()
    effective_seed = settings.seed if seed is None else seed

    gen = WealthDataGenerator(seed=effective_seed, profile=profile)
    report = gen.generate(output_dir=output_dir)

    click.echo(
        f"Generated {report.files_written} ORC files ({report.total_rows} rows) "
        f"[profile={report.profile}, seed={report.seed}] in {report.output_dir}"
    )
    click.echo(json.dumps(report.rows_by_table, indent=2))

    if validate:
        val = validate_generated_dataset(output_dir)
        if not val.passed:
            for err in val.errors:
                click.echo(f"VALIDATION ERROR: {err}", err=True)
            sys.exit(1)
        click.echo(
            f"Validation PASSED: {val.files_checked} files, {val.total_rows} rows, "
            f"{val.fk_checks_passed} tenant FK checks, "
            f"{len(val.collision_keys_verified)} collision keys verified."
        )


@main.command("validate")
@click.option(
    "--input-dir",
    type=click.Path(path_type=Path),
    default=Path("data/generated"),
    show_default=True,
    help="Directory containing generated partitioned ORC files.",
)
def cmd_validate(input_dir: Path) -> None:
    """Validate schemas, partitions, integrity, and edge cases of generated ORC files."""
    val = validate_generated_dataset(input_dir)
    summary = {
        "passed": val.passed,
        "files_checked": val.files_checked,
        "total_rows": val.total_rows,
        "tables": len(val.tables_found),
        "organisations": val.organisations_found,
        "dates": val.dates_found,
        "fk_checks_passed": val.fk_checks_passed,
        "collision_keys_verified": val.collision_keys_verified,
        "duplicate_scenarios": val.duplicate_scenarios_verified,
        "history_scenarios": val.history_scenarios_verified,
        "late_arriving_rows": val.late_arriving_rows,
        "malformed_test_rows": val.malformed_test_rows,
        "errors": val.errors,
    }
    click.echo(json.dumps(summary, indent=2))
    if not val.passed:
        sys.exit(1)


@main.command("upload")
@click.option(
    "--input-dir",
    type=click.Path(path_type=Path),
    default=Path("data/generated"),
    show_default=True,
    help="Local directory containing generated partitioned ORC files.",
)
@click.option(
    "--clean-minio/--no-clean-minio",
    default=True,
    show_default=True,
    help="Clean existing source/ objects in MinIO before uploading.",
)
def cmd_upload(input_dir: Path, clean_minio: bool) -> None:
    """Upload locally generated partitioned ORC files to MinIO Bronze bucket."""
    settings = load_settings()
    minio = MinIOClient(settings.minio)
    up = upload_orc_dataset(local_dir=input_dir, minio_client=minio, clean_first=clean_minio)
    click.echo(
        f"Uploaded and verified {up.verified_remote_objects} ORC files to "
        f"s3://{up.bucket}/{up.source_prefix}/ ({len(up.tables_uploaded)} tables)"
    )


@main.command("generate-and-upload")
@click.option(
    "--profile",
    type=click.Choice(sorted(PROFILES.keys()), case_sensitive=False),
    default="demo",
    show_default=True,
)
@click.option("--seed", type=int, default=None)
@click.option(
    "--output-dir",
    type=click.Path(path_type=Path),
    default=Path("data/generated"),
    show_default=True,
)
@click.option("--clean-minio/--no-clean-minio", default=True, show_default=True)
def cmd_generate_and_upload(
    profile: str, seed: int | None, output_dir: Path, clean_minio: bool
) -> None:
    """Generate, validate, and upload partitioned ORC datasets to MinIO."""
    settings = load_settings()
    effective_seed = settings.seed if seed is None else seed

    gen = WealthDataGenerator(seed=effective_seed, profile=profile)
    report = gen.generate(output_dir=output_dir)
    val = validate_generated_dataset(output_dir)
    if not val.passed:
        for err in val.errors:
            click.echo(f"VALIDATION ERROR: {err}", err=True)
        sys.exit(1)

    minio = MinIOClient(settings.minio)
    up = upload_orc_dataset(local_dir=output_dir, minio_client=minio, clean_first=clean_minio)
    click.echo(
        f"Generated ({report.total_rows} rows, profile={report.profile}), validated "
        f"({val.files_checked} files, {val.fk_checks_passed} FK checks), and uploaded "
        f"{up.verified_remote_objects} ORC files to s3://{up.bucket}/{up.source_prefix}/"
    )


if __name__ == "__main__":
    main()
