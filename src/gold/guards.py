"""Tenant Isolation Guard Engine for Gold analytical configurations and compiled SQL.

Enforces 5 defense-in-depth multi-tenant safety invariants before any Gold DDL/DML runs:
  1. `organisation_id` must be projected in SELECT.
  2. `organisation_id` must appear in YAML GROUP BY AND parsed SQL GROUP BY.
  3. `organisation_id` must be the leading ClickHouse engine ORDER BY key.
  4. Every JOIN predicate must explicitly equate `organisation_id` between tenants.
  5. Any companion read_view (e.g. AggregatingMergeTree merge view) must also project
     and GROUP BY `organisation_id`.
"""

from __future__ import annotations

import re

import sqlparse

from src.config_engine.models import GoldConfig

TENANT_COL = "organisation_id"
_GROUP_BY_RE = re.compile(
    r"\bGROUP\s+BY\b(?P<body>.*?)(?:\bHAVING\b|\bORDER\s+BY\b|\bLIMIT\b|\bSETTINGS\b|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_TENANT_JOIN_EQ_RE = re.compile(
    r"\b(?P<lhs>[a-zA-Z_][a-zA-Z0-9_]*)\.`?organisation_id`?\s*=\s*"
    r"(?P<rhs>[a-zA-Z_][a-zA-Z0-9_]*)\.`?organisation_id`?\b",
    re.IGNORECASE,
)


class TenantIsolationViolationError(Exception):
    """Raised when a Gold configuration or SQL query violates tenant isolation rules."""

    def __init__(self, table_name: str, violations: list[str]) -> None:
        self.table_name = table_name
        self.violations = violations
        formatted = "; ".join(violations)
        super().__init__(
            f"Tenant isolation guard FAILED for Gold table '{table_name}': {formatted}"
        )


def _strip_quotes_and_spaces(expr: str) -> str:
    return expr.strip().replace("`", "").replace('"', "")


def _is_tenant_group_expr(expr: str, base_alias: str | None = None) -> bool:
    normalized = _strip_quotes_and_spaces(expr)
    if normalized == TENANT_COL:
        return True
    if base_alias and normalized == f"{base_alias}.{TENANT_COL}":
        return True
    return bool(re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*\.organisation_id$", normalized))


def check_sql_group_by_tenant(sql: str, table_name: str = "<raw_sql>") -> list[str]:
    """Parse SQL via sqlparse and verify its outermost GROUP BY includes organisation_id."""
    cleaned = sqlparse.format(sql, strip_comments=True)
    matches = list(_GROUP_BY_RE.finditer(cleaned))
    if not matches:
        return [f"SQL for '{table_name}' has no GROUP BY clause containing '{TENANT_COL}'."]

    group_by_body = matches[-1].group("body")
    items = [item.strip() for item in group_by_body.split(",") if item.strip()]
    if not any(_is_tenant_group_expr(item) for item in items):
        return [
            (
                f"SQL GROUP BY clause for '{table_name}' does not group by '{TENANT_COL}': "
                f"found [{', '.join(items)}]."
            )
        ]
    return []


def validate_gold_tenant_isolation(
    config: GoldConfig, compiled_insert_sql: str | None = None
) -> list[str]:
    """Return a list of tenant isolation violations (empty list means compliant)."""
    violations: list[str] = []
    base_alias = config.source.alias

    # 1. SELECT must project a real organisation_id column expression (not a constant literal)
    select_by_name = {col.name: col for col in config.select}
    if TENANT_COL not in select_by_name:
        violations.append(
            f"SELECT columns must include '{TENANT_COL}' to preserve tenant identity."
        )
    elif not _is_tenant_group_expr(select_by_name[TENANT_COL].expression, base_alias=base_alias):
        violations.append(
            f"SELECT '{TENANT_COL}' must reference a tenant column (e.g. '{base_alias}.{TENANT_COL}'), "
            f"not expression '{select_by_name[TENANT_COL].expression}'."
        )

    # 2. GROUP BY must include organisation_id
    if not any(_is_tenant_group_expr(g, base_alias=base_alias) for g in config.group_by):
        violations.append(
            f"GROUP BY must include '{TENANT_COL}' (or '{base_alias}.{TENANT_COL}') "
            "to prevent cross-organisation metric mixing."
        )

    # 3. ClickHouse ORDER BY must lead with organisation_id
    if not config.engine.order_by or _strip_quotes_and_spaces(config.engine.order_by[0]) != TENANT_COL:
        violations.append(
            f"ClickHouse engine order_by must start with '{TENANT_COL}' "
            f"(found: {config.engine.order_by})."
        )

    # 4. Every JOIN predicate (after stripping SQL comments) must equate organisation_id
    bound_aliases = {base_alias}
    for join in config.source.joins:
        cleaned_condition = sqlparse.format(join.condition, strip_comments=True)
        matched_join = False
        for m in _TENANT_JOIN_EQ_RE.finditer(cleaned_condition):
            lhs, rhs = m.group("lhs"), m.group("rhs")
            if (lhs == join.alias and rhs in bound_aliases) or (
                rhs == join.alias and lhs in bound_aliases
            ):
                matched_join = True
                break
        if not matched_join:
            violations.append(
                f"JOIN on '{join.table} AS {join.alias}' is missing an explicit "
                f"'{TENANT_COL}' equality predicate against upstream aliases "
                f"{sorted(bound_aliases)} (condition: '{join.condition}')."
            )
        bound_aliases.add(join.alias)

    # 5. Companion read_view must also preserve tenant grouping
    if config.read_view is not None:
        if TENANT_COL not in {c.name for c in config.read_view.select}:
            violations.append(
                f"read_view '{config.read_view.name}' must select '{TENANT_COL}'."
            )
        if not any(_is_tenant_group_expr(g) for g in config.read_view.group_by):
            violations.append(
                f"read_view '{config.read_view.name}' must include '{TENANT_COL}' in group_by."
            )

    # 6. Compiled SQL GROUP BY verification
    if compiled_insert_sql is not None:
        violations.extend(check_sql_group_by_tenant(compiled_insert_sql, config.table_name))

    return violations


def assert_gold_tenant_isolation(
    config: GoldConfig, compiled_insert_sql: str | None = None
) -> None:
    """Raise TenantIsolationViolationError if any tenant guard check fails."""
    violations = validate_gold_tenant_isolation(config, compiled_insert_sql=compiled_insert_sql)
    if violations:
        raise TenantIsolationViolationError(config.table_name, violations)
