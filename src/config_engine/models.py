"""Pydantic v2 configuration models for Bronze, Silver, and Gold YAML pipelines."""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def _validate_identifier(value: str, field_name: str) -> str:
    if not IDENTIFIER_RE.match(value):
        raise ValueError(
            f"Invalid SQL identifier '{value}' for '{field_name}'. "
            "Must match ^[a-zA-Z_][a-zA-Z0-9_]*$."
        )
    return value


class PartitionColumnConfig(BaseModel):
    name: str
    type: str
    path_regex: str = Field(
        ..., description="RE2 regex with 1 capture group applied to ClickHouse virtual _path."
    )

    @field_validator("name")
    @classmethod
    def check_name(cls, v: str) -> str:
        return _validate_identifier(v, "partition_columns.name")


class BronzeColumnConfig(BaseModel):
    name: str
    type: str
    nullable: bool = True
    inferred: bool = False
    confidence: Literal["high", "medium", "low"] | None = None
    review_note: str | None = None

    @field_validator("name")
    @classmethod
    def check_name(cls, v: str) -> str:
        return _validate_identifier(v, "columns.name")


class BronzeConfig(BaseModel):
    layer: Literal["bronze"] = "bronze"
    table_name: str
    description: str = ""
    source_format: Literal["ORC"] = "ORC"
    bucket: str = "bronze"
    path_prefix: str
    file_glob: str = "organisation_id=*/processing_date=*/*.orc"
    partition_columns: list[PartitionColumnConfig] = Field(
        default_factory=lambda: [
            PartitionColumnConfig(
                name="organisation_id",
                type="String",
                path_regex=r"organisation_id=([^/]+)",
            ),
            PartitionColumnConfig(
                name="processing_date",
                type="Date",
                path_regex=r"processing_date=([0-9]{4}-[0-9]{2}-[0-9]{2})",
            ),
        ]
    )
    columns: list[BronzeColumnConfig] = Field(..., min_length=1)

    @field_validator("table_name")
    @classmethod
    def check_table_name(cls, v: str) -> str:
        return _validate_identifier(v, "table_name")

    @model_validator(mode="after")
    def validate_bronze_invariants(self) -> BronzeConfig:
        col_names = [c.name for c in self.columns]
        if len(col_names) != len(set(col_names)):
            raise ValueError(
                f"Duplicate column names detected in Bronze config '{self.table_name}'."
            )
        part_names = {p.name for p in self.partition_columns}
        if not {"organisation_id", "processing_date"}.issubset(part_names):
            raise ValueError(
                f"Bronze config '{self.table_name}' must declare both 'organisation_id' "
                "and 'processing_date' in partition_columns."
            )
        overlap = set(col_names).intersection(part_names)
        if overlap:
            raise ValueError(
                f"Bronze config '{self.table_name}' has columns {sorted(overlap)} overlapping "
                "partition_columns. Partition columns must be derived from object paths."
            )
        return self


class SilverColumnConfig(BaseModel):
    name: str
    type: str
    expression: str = Field(
        ..., description="ClickHouse SQL expression computed from Bronze source columns."
    )
    nullable: bool = False
    description: str = ""

    @field_validator("name")
    @classmethod
    def check_name(cls, v: str) -> str:
        return _validate_identifier(v, "columns.name")


class ParentRelationshipConfig(BaseModel):
    parent_table: str = Field(..., description="Logical Silver parent table name (without _current).")
    local_key: str
    parent_key: str
    nullable: bool = False
    enforce_tenant_match: bool = True

    @field_validator("parent_table", "local_key", "parent_key")
    @classmethod
    def check_ids(cls, v: str) -> str:
        return _validate_identifier(v, "parent_relationships")


class SilverConfig(BaseModel):
    layer: Literal["silver"] = "silver"
    table_name: str
    source_bronze_table: str
    description: str = ""
    mode: Literal["scd2_and_current", "dedup_current"] = "scd2_and_current"
    tenant_column: Literal["organisation_id"] = "organisation_id"
    business_keys: list[str] = Field(..., min_length=1)
    version_columns: list[str] = Field(..., min_length=1)
    tracked_attributes: list[str] = Field(default_factory=list)
    parent_relationships: list[ParentRelationshipConfig] = Field(default_factory=list)
    depends_on: list[str] = Field(default_factory=list)
    filters: list[str] = Field(default_factory=list)
    columns: list[SilverColumnConfig] = Field(..., min_length=1)
    order_by: list[str] = Field(..., min_length=1)

    @field_validator("table_name", "source_bronze_table")
    @classmethod
    def check_table_names(cls, v: str) -> str:
        return _validate_identifier(v, "table_name")

    @model_validator(mode="after")
    def validate_silver_invariants(self) -> SilverConfig:
        col_names = [c.name for c in self.columns]
        if len(col_names) != len(set(col_names)):
            raise ValueError(
                f"Duplicate column names detected in Silver config '{self.table_name}'."
            )
        col_set = set(col_names)
        for req in ("organisation_id", "processing_date"):
            if req not in col_set:
                raise ValueError(
                    f"Silver config '{self.table_name}' must include '{req}' in columns."
                )
        if self.order_by[0] != "organisation_id":
            raise ValueError(
                f"Silver config '{self.table_name}' order_by must begin with 'organisation_id'."
            )
        for key in self.business_keys:
            if key not in col_set:
                raise ValueError(
                    f"Silver config '{self.table_name}': business key '{key}' not in columns."
                )
        for vcol in self.version_columns:
            if vcol not in col_set:
                raise ValueError(
                    f"Silver config '{self.table_name}': version column '{vcol}' not in columns."
                )
        for attr in self.tracked_attributes:
            if attr not in col_set:
                raise ValueError(
                    f"Silver config '{self.table_name}': tracked attribute '{attr}' not in columns."
                )
        if self.mode == "scd2_and_current" and not self.tracked_attributes:
            raise ValueError(
                f"Silver config '{self.table_name}' uses 'scd2_and_current' and must specify tracked_attributes."
            )
        for rel in self.parent_relationships:
            if rel.local_key not in col_set:
                raise ValueError(
                    f"Silver config '{self.table_name}': parent relationship local_key "
                    f"'{rel.local_key}' not found in columns."
                )
            if not rel.enforce_tenant_match:
                raise ValueError(
                    f"Silver config '{self.table_name}': parent relationship to '{rel.parent_table}' "
                    "must enforce_tenant_match=true."
                )
        return self

    @property
    def scoped_business_keys(self) -> list[str]:
        """Return organisation-aware business keys with organisation_id leading."""
        if "organisation_id" in self.business_keys:
            return ["organisation_id"] + [k for k in self.business_keys if k != "organisation_id"]
        return ["organisation_id", *self.business_keys]


class GoldEngineConfig(BaseModel):
    type: Literal[
        "MergeTree",
        "ReplacingMergeTree",
        "SummingMergeTree",
        "AggregatingMergeTree",
    ]
    params: list[str] = Field(default_factory=list)
    order_by: list[str] = Field(..., min_length=1)
    partition_by: str | None = None
    rationale: str = Field(..., min_length=20)


class GoldJoinConfig(BaseModel):
    table: str
    alias: str
    join_type: Literal["INNER", "LEFT"] = "INNER"
    condition: str

    @field_validator("table", "alias")
    @classmethod
    def check_ids(cls, v: str) -> str:
        return _validate_identifier(v, "joins")


class GoldSourceConfig(BaseModel):
    base_table: str
    alias: str
    joins: list[GoldJoinConfig] = Field(default_factory=list)

    @field_validator("base_table", "alias")
    @classmethod
    def check_ids(cls, v: str) -> str:
        return _validate_identifier(v, "source")


class GoldSelectColumn(BaseModel):
    name: str
    type: str
    expression: str
    description: str = ""

    @field_validator("name")
    @classmethod
    def check_name(cls, v: str) -> str:
        return _validate_identifier(v, "select.name")


class GoldViewConfig(BaseModel):
    name: str
    select: list[GoldSelectColumn] = Field(..., min_length=1)
    group_by: list[str] = Field(..., min_length=1)

    @field_validator("name")
    @classmethod
    def check_name(cls, v: str) -> str:
        return _validate_identifier(v, "read_view.name")


class GoldConfig(BaseModel):
    layer: Literal["gold"] = "gold"
    table_name: str
    description: str = ""
    engine: GoldEngineConfig
    source: GoldSourceConfig
    select: list[GoldSelectColumn] = Field(..., min_length=1)
    where: list[str] = Field(default_factory=list)
    group_by: list[str] = Field(..., min_length=1)
    having: list[str] = Field(default_factory=list)
    read_view: GoldViewConfig | None = None
    depends_on_silver: list[str] = Field(default_factory=list)

    @field_validator("table_name")
    @classmethod
    def check_table_name(cls, v: str) -> str:
        return _validate_identifier(v, "table_name")

    @model_validator(mode="after")
    def validate_gold_basic_invariants(self) -> GoldConfig:
        col_names = [c.name for c in self.select]
        if len(col_names) != len(set(col_names)):
            raise ValueError(
                f"Duplicate select column names detected in Gold config '{self.table_name}'."
            )
        return self
