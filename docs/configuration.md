# DATA-1 YAML Configuration Reference

All Bronze (11), Silver (11), and Gold (6) pipeline definitions live under `configs/` and are strictly validated with Pydantic v2 (`src/config_engine/models.py`, `src/config_engine/loader.py`) prior to execution.

## 1. Bronze YAML (`configs/bronze/<table_name>.yaml`)
- Declares `bucket: bronze`, `path_prefix: source/<table_name>`, `file_glob: organisation_id=*/processing_date=*/*.orc`, `source_format: ORC`.
- Requires both `organisation_id` and `processing_date` in `partition_columns` and rejects overlap with raw payload `columns`.
- Draft files emitted by `data1-schema-cli` additionally carry `inferred`, `confidence`, and `review_note` fields.

## 2. Silver YAML (`configs/silver/<table_name>.yaml`)
- Supports `mode: scd2_and_current` (8 mutable wealth entities: `organisations`, `fee_schedules`, `securities`, `advisors`, `clients`, `accounts`, `portfolios`, `trades`) and `mode: dedup_current` (3 snapshot/ledger entities: `holdings`, `transactions`, `statements`).
- Enforces `order_by[0] == "organisation_id"`, prepends `organisation_id` to `scoped_business_keys`, requires `tracked_attributes` for SCD2, enforces `enforce_tenant_match: true` on all `parent_relationships` (with `nullable: true` supported for optional FKs like `transactions.security_id`), and topologically sorts parents before children.

## 3. Gold YAML (`configs/gold/<table_name>.yaml`)
- Declares deliberate `engine.type` (`SummingMergeTree`, `ReplacingMergeTree`, `AggregatingMergeTree`, `MergeTree`) with mandatory `engine.rationale` (≥ 20 chars), multi-table `source.joins` using `condition:` (avoiding YAML 1.1 unquoted `on:` coercion), `select`, `group_by`, and optional `read_view` for `AggregatingMergeTree` merge views.
- Enforced automatically by `src/gold/guards.py` before any SQL runs (including anti-spoofing checks rejecting literal `'ALL' AS organisation_id` and comment-spoofed JOIN/GROUP BY clauses).

## 4. Validating & Executing Configurations

```bash
# Validate all 28 YAML files (11 Bronze, 11 Silver topological sort, 6 Gold) + negative checks:
pytest tests/unit/test_config_engine.py -v

# Execute individual layers or full Medallion pipeline via CLI:
data1-pipeline bronze
data1-pipeline silver
data1-pipeline gold
data1-pipeline all
```
