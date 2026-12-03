"""Standalone Schema Auto-Configuration CLI package."""

from schema_cli.inspector import (
    InspectionResult,
    SchemaInspectionError,
    inspect_file,
    render_draft_yaml,
)

__all__ = ["InspectionResult", "SchemaInspectionError", "inspect_file", "render_draft_yaml"]
