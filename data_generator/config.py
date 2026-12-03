"""Configuration profiles, constants, and organisation metadata for synthetic generation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

DEFAULT_SEED = 20250101
DEFAULT_SOURCE_PREFIX = "source"
DEFAULT_ORC_FILENAME = "data.orc"

ORGANISATIONS: tuple[str, ...] = (
    "org_meridian",
    "org_vanguardia",
    "org_solstice",
)

PROCESSING_DATES: tuple[str, ...] = (
    "2025-01-01",
    "2025-01-02",
    "2025-01-03",
    "2025-01-04",
    "2025-01-05",
    "2025-01-06",
    "2025-01-07",
)

# Deliberate cross-organisation business-key collisions seeded in org_meridian & org_vanguardia
COLLISION_ORGS: tuple[str, str] = ("org_meridian", "org_vanguardia")
COLLISION_CLIENT_ID = "CLIENT-COLL-001"
COLLISION_ACCOUNT_ID = "ACCT-COLL-001"
COLLISION_PORTFOLIO_ID = "PORT-COLL-001"
COLLISION_TRADE_ID = "TRD-COLL-001"


@dataclass(frozen=True)
class ScaleProfile:
    """Controls dataset volume per organisation while preserving all edge cases."""

    name: str
    advisors_per_org: int
    standard_clients_per_org: int
    accounts_per_client: int
    securities_per_org: int
    fee_schedules_per_org: int
    daily_transactions_per_org: int
    daily_trades_per_org: int


PROFILES: dict[str, ScaleProfile] = {
    "small": ScaleProfile(
        name="small",
        advisors_per_org=2,
        standard_clients_per_org=4,
        accounts_per_client=1,
        securities_per_org=6,
        fee_schedules_per_org=2,
        daily_transactions_per_org=3,
        daily_trades_per_org=2,
    ),
    "demo": ScaleProfile(
        name="demo",
        advisors_per_org=5,
        standard_clients_per_org=12,
        accounts_per_client=2,
        securities_per_org=12,
        fee_schedules_per_org=3,
        daily_transactions_per_org=8,
        daily_trades_per_org=6,
    ),
}


def get_profile(profile_name: str) -> ScaleProfile:
    """Resolve a named dataset scale profile ('small' or 'demo')."""
    normalized = profile_name.strip().lower()
    if normalized not in PROFILES:
        raise ValueError(
            f"Unknown dataset profile '{profile_name}'. Supported profiles: {sorted(PROFILES)}"
        )
    return PROFILES[normalized]


ORG_METADATA: dict[str, dict[str, Any]] = {
    "org_meridian": {
        "org_code": "MER-WM-01",
        "prefix": "MER",
        "firm_name": "Meridian Private Wealth",
        "base_currency": "USD",
        "country_code": "US",
        "regulatory_region": "US",
        "cities": ["New York", "Boston", "Chicago", "San Francisco", "Austin"],
        "collision_client_name": "Meridian Sovereign Family Office",
        "collision_segment": "uhnw",
        "collision_risk_day1": "balanced",
        "collision_risk_day4": "growth",
        "collision_account_type": "trust",
        "collision_cash_day1": 250000.00,
        "collision_cash_day4": 310000.00,
        "collision_portfolio_name": "Meridian Core US Equity",
        "collision_strategy_day1": "core_equity",
        "collision_strategy_day4": "global_macro",
        "collision_benchmark": "SP500",
        "collision_trade_side": "BUY",
        "collision_trade_qty": 150.0,
    },
    "org_vanguardia": {
        "org_code": "VAN-WM-02",
        "prefix": "VAN",
        "firm_name": "Vanguardia Asset Advisory",
        "base_currency": "EUR",
        "country_code": "DE",
        "regulatory_region": "EU",
        "cities": ["Frankfurt", "Munich", "Zurich", "Vienna", "Hamburg"],
        "collision_client_name": "Vanguardia Alpine Holdings AG",
        "collision_segment": "institutional",
        "collision_risk_day1": "conservative",
        "collision_risk_day4": "balanced",
        "collision_account_type": "corporate",
        "collision_cash_day1": 75000.00,
        "collision_cash_day4": 92500.00,
        "collision_portfolio_name": "Vanguardia Euro Fixed Income",
        "collision_strategy_day1": "income_fixed",
        "collision_strategy_day4": "balanced_60_40",
        "collision_benchmark": "EUR_AGG",
        "collision_trade_side": "SELL",
        "collision_trade_qty": 80.0,
    },
    "org_solstice": {
        "org_code": "SOL-WM-03",
        "prefix": "SOL",
        "firm_name": "Solstice Capital Partners",
        "base_currency": "GBP",
        "country_code": "GB",
        "regulatory_region": "UK",
        "cities": ["London", "Edinburgh", "Manchester", "Bristol", "Leeds"],
    },
}
