"""Explicit PyArrow schemas for all 11 wealth-management Bronze ORC tables.

Partition columns (`organisation_id` and `processing_date`) are intentionally
excluded from the raw ORC payload so Bronze ClickHouse views extract them from
MinIO object paths.
"""

from __future__ import annotations

import pyarrow as pa

TABLE_ORDER: tuple[str, ...] = (
    "organisations",
    "fee_schedules",
    "securities",
    "advisors",
    "clients",
    "accounts",
    "portfolios",
    "holdings",
    "transactions",
    "trades",
    "statements",
)

TABLE_SCHEMAS: dict[str, pa.Schema] = {
    "organisations": pa.schema(
        [
            ("org_code", pa.string()),
            ("firm_name", pa.string()),
            ("base_currency", pa.string()),
            ("regulatory_region", pa.string()),
            ("status", pa.string()),
            ("created_at", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "fee_schedules": pa.schema(
        [
            ("fee_schedule_id", pa.string()),
            ("schedule_name", pa.string()),
            ("annual_fee_bps", pa.float64()),
            ("min_annual_fee", pa.float64()),
            ("billing_frequency", pa.string()),
            ("is_active", pa.int32()),
            ("updated_at", pa.string()),
        ]
    ),
    "securities": pa.schema(
        [
            ("security_id", pa.string()),
            ("ticker", pa.string()),
            ("isin", pa.string()),
            ("security_name", pa.string()),
            ("asset_class", pa.string()),
            ("sector", pa.string()),
            ("currency", pa.string()),
            ("reference_price", pa.float64()),
            ("is_active", pa.int32()),
            ("updated_at", pa.string()),
        ]
    ),
    "advisors": pa.schema(
        [
            ("advisor_id", pa.string()),
            ("advisor_name", pa.string()),
            ("branch_city", pa.string()),
            ("seniority_level", pa.string()),
            ("status", pa.string()),
            ("hire_date", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "clients": pa.schema(
        [
            ("client_id", pa.string()),
            ("advisor_id", pa.string()),
            ("client_name", pa.string()),
            ("client_segment", pa.string()),
            ("risk_profile", pa.string()),
            ("country_code", pa.string()),
            ("kyc_status", pa.string()),
            ("onboarded_date", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "accounts": pa.schema(
        [
            ("account_id", pa.string()),
            ("client_id", pa.string()),
            ("fee_schedule_id", pa.string()),
            ("account_type", pa.string()),
            ("status", pa.string()),
            ("currency", pa.string()),
            ("cash_balance", pa.float64()),
            ("opened_date", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "portfolios": pa.schema(
        [
            ("portfolio_id", pa.string()),
            ("account_id", pa.string()),
            ("portfolio_name", pa.string()),
            ("strategy_type", pa.string()),
            ("benchmark_code", pa.string()),
            ("status", pa.string()),
            ("inception_date", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "holdings": pa.schema(
        [
            ("holding_id", pa.string()),
            ("portfolio_id", pa.string()),
            ("security_id", pa.string()),
            ("as_of_date", pa.string()),
            ("quantity", pa.float64()),
            ("cost_basis", pa.float64()),
            ("market_price", pa.float64()),
            ("market_value", pa.float64()),
            ("currency", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "transactions": pa.schema(
        [
            ("transaction_id", pa.string()),
            ("account_id", pa.string()),
            ("portfolio_id", pa.string()),
            ("security_id", pa.string()),
            ("transaction_date", pa.string()),
            ("transaction_type", pa.string()),
            ("amount", pa.float64()),
            ("currency", pa.string()),
            ("status", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "trades": pa.schema(
        [
            ("trade_id", pa.string()),
            ("account_id", pa.string()),
            ("portfolio_id", pa.string()),
            ("security_id", pa.string()),
            ("trade_date", pa.string()),
            ("settlement_date", pa.string()),
            ("side", pa.string()),
            ("quantity", pa.float64()),
            ("execution_price", pa.float64()),
            ("gross_amount", pa.float64()),
            ("commission", pa.float64()),
            ("currency", pa.string()),
            ("status", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "statements": pa.schema(
        [
            ("statement_id", pa.string()),
            ("account_id", pa.string()),
            ("statement_date", pa.string()),
            ("beginning_value", pa.float64()),
            ("net_flows", pa.float64()),
            ("ending_value", pa.float64()),
            ("accrued_fees", pa.float64()),
            ("currency", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
}
