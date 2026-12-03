"""Modular per-entity synthetic wealth-management data builders.

Builds relationally consistent, tenant-scoped records across all 11 tables and
7 processing dates for a single organisation, including deliberate duplicates,
cross-org business-key collisions, SCD Type 2 history, late-arriving events,
optional NULLs, formatting noise, and isolated malformed test rows.
"""

from __future__ import annotations

import random
from datetime import date, timedelta
from typing import Any

from data_generator.config import (
    COLLISION_ACCOUNT_ID,
    COLLISION_CLIENT_ID,
    COLLISION_ORGS,
    COLLISION_PORTFOLIO_ID,
    COLLISION_TRADE_ID,
    ORG_METADATA,
    PROCESSING_DATES,
    ScaleProfile,
)
from data_generator.schemas import TABLE_ORDER


def _ts(day_str: str, hour: int, minute: int = 0, second: int = 0) -> str:
    return f"{day_str} {hour:02d}:{minute:02d}:{second:02d}"


def _add_days(day_str: str, offset: int) -> str:
    return (date.fromisoformat(day_str) + timedelta(days=offset)).isoformat()


def _init_table_buckets() -> dict[str, dict[str, list[dict[str, Any]]]]:
    return {t: {d: [] for d in PROCESSING_DATES} for t in TABLE_ORDER}


def _build_organisations_and_fee_schedules(
    org_id: str,
    profile: ScaleProfile,
    meta: dict[str, Any],
    data: dict[str, dict[str, list[dict[str, Any]]]],
) -> list[dict[str, Any]]:
    prefix = meta["prefix"]
    currency = meta["base_currency"]

    org_row = {
        "org_code": meta["org_code"],
        "firm_name": meta["firm_name"],
        "base_currency": currency,
        "regulatory_region": meta["regulatory_region"],
        "status": "Active",  # mixed-case normalized in Silver
        "created_at": "2024-01-15 09:00:00",
        "updated_at": _ts(PROCESSING_DATES[0], 6, 0),
    }
    for proc_date in PROCESSING_DATES:
        data["organisations"][proc_date].append(dict(org_row))

    schedule_templates = [
        ("Private Client Standard", 75.0, 2500.0, "quarterly"),
        ("Ultra High Net Worth", 45.0, 10000.0, "quarterly"),
        ("Institutional Mandate", 30.0, 25000.0, "monthly"),
    ]
    fee_schedules: list[dict[str, Any]] = []
    for idx in range(profile.fee_schedules_per_org):
        name, bps, min_fee, freq = schedule_templates[idx % len(schedule_templates)]
        fs = {
            "fee_schedule_id": f"{prefix}-FEE-{idx + 1:02d}",
            "schedule_name": name,
            "annual_fee_bps": bps,
            "min_annual_fee": min_fee,
            "billing_frequency": freq,
            "is_active": 1,
            "updated_at": _ts(PROCESSING_DATES[0], 6, 15),
        }
        fee_schedules.append(fs)

    for day_idx, proc_date in enumerate(PROCESSING_DATES):
        for fs_idx, fs in enumerate(fee_schedules):
            row = dict(fs)
            # SCD2 historical fee reduction on Day 4 for schedule 1
            if fs_idx == 0 and day_idx >= 3:
                row["annual_fee_bps"] = 65.0
                row["updated_at"] = _ts(PROCESSING_DATES[3], 8, 0)
            data["fee_schedules"][proc_date].append(row)

    return fee_schedules


def _build_securities(
    profile: ScaleProfile,
    meta: dict[str, Any],
    rng: random.Random,
    data: dict[str, dict[str, list[dict[str, Any]]]],
) -> tuple[list[dict[str, Any]], dict[tuple[str, str], float]]:
    prefix = meta["prefix"]
    currency = meta["base_currency"]
    country = meta["country_code"]

    catalog = [
        ("EQA", "Synth Global Tech Corp", "Equity", "Technology", 185.50),
        ("EQB", "Synth Clean Energy Ltd", "Equity", "Energy", 94.25),
        ("EQC", "Synth Healthcare Innovations", "Equity", "Healthcare", 142.80),
        ("EQD", "Synth Industrial Robotics", "Equity", "Industrials", 210.40),
        ("BND1", "Synth Sovereign 10Y Bond", "Fixed Income", "Government", 98.75),
        ("BND2", "Synth Investment Grade Corp Bond", "Fixed Income", "Corporate", 101.20),
        ("ETF1", "Synth Core Equity Index ETF", "ETF", "Broad Market", 315.00),
        ("ETF2", "Synth Global Aggregate Bond ETF", "ETF", "Fixed Income", 78.40),
        ("ALT1", "Synth Infrastructure Real Assets", "Alternatives", "Real Assets", 64.90),
        ("ALT2", "Synth Private Credit Trust", "Alternatives", "Private Credit", 51.30),
        ("CSH1", "Synth Treasury Money Market", "Cash", "Money Market", 1.00),
        ("EQE", "Synth Consumer Staples Group", "Equity", "Consumer", 118.60),
    ]

    base_securities: list[dict[str, Any]] = []
    daily_prices: dict[tuple[str, str], float] = {}

    for idx in range(profile.securities_per_org):
        ticker, name, asset_class, sector, start_price = catalog[idx % len(catalog)]
        sec_id = f"{prefix}-SEC-{idx + 1:03d}"
        sec = {
            "security_id": sec_id,
            "ticker": f"{prefix}{ticker}",
            "isin": f"{country}000{idx + 1:07d}9",
            "security_name": name,
            "asset_class": asset_class,
            "sector": sector,
            "currency": currency,
            "reference_price": start_price,
            "is_active": 1,
            "updated_at": _ts(PROCESSING_DATES[0], 7, 0),
        }
        base_securities.append(sec)

        price = start_price
        for day_idx, proc_date in enumerate(PROCESSING_DATES):
            if day_idx > 0 and asset_class != "Cash":
                drift = rng.uniform(-0.018, 0.022)
                price = round(max(5.0, price * (1.0 + drift)), 4)
            daily_prices[(sec_id, proc_date)] = price

            snap = dict(sec)
            snap["reference_price"] = price
            snap["updated_at"] = _ts(proc_date, 16, 30)
            data["securities"][proc_date].append(snap)

    return base_securities, daily_prices


def _build_advisors_and_clients(
    org_id: str,
    profile: ScaleProfile,
    meta: dict[str, Any],
    data: dict[str, dict[str, list[dict[str, Any]]]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    prefix = meta["prefix"]
    country = meta["country_code"]
    cities = meta["cities"]
    has_collision = org_id in COLLISION_ORGS

    levels = ["associate", "senior", "managing_director"]
    advisors: list[dict[str, Any]] = []
    for idx in range(profile.advisors_per_org):
        adv = {
            "advisor_id": f"{prefix}-ADV-{idx + 1:03d}",
            "advisor_name": f"{prefix} Synthetic Advisor {idx + 1}",
            "branch_city": cities[idx % len(cities)],
            "seniority_level": levels[idx % len(levels)],
            "status": "active",
            "hire_date": f"202{idx % 4}-03-15",
            "updated_at": _ts(PROCESSING_DATES[0], 7, 30),
        }
        advisors.append(adv)

    for day_idx, proc_date in enumerate(PROCESSING_DATES):
        for adv_idx, adv in enumerate(advisors):
            row = dict(adv)
            # SCD2 promotion on Day 4 for Advisor 1
            if adv_idx == 0 and day_idx >= 3:
                row["seniority_level"] = "managing_director"
                row["updated_at"] = _ts(PROCESSING_DATES[3], 9, 0)
            data["advisors"][proc_date].append(row)

    segments = ["affluent", "hnw", "uhnw", "institutional"]
    risks = ["conservative", "balanced", "growth", "aggressive"]
    clients: list[dict[str, Any]] = []

    if has_collision:
        coll_client = {
            "client_id": COLLISION_CLIENT_ID,
            "advisor_id": advisors[0]["advisor_id"],
            "client_name": f"  {meta['collision_client_name']}  ",  # raw whitespace noise
            "client_segment": meta["collision_segment"],
            "risk_profile": meta["collision_risk_day1"],
            "country_code": country.lower(),  # lowercase noise
            "kyc_status": "Verified",
            "onboarded_date": "2024-06-01",
            "updated_at": _ts(PROCESSING_DATES[0], 8, 0),
        }
        clients.append(coll_client)

    for idx in range(profile.standard_clients_per_org):
        cli = {
            "client_id": f"{prefix}-CLI-{idx + 1:03d}",
            "advisor_id": advisors[idx % len(advisors)]["advisor_id"],
            "client_name": f"{prefix} Synthetic Household {idx + 1}",
            "client_segment": segments[idx % len(segments)],
            "risk_profile": risks[idx % len(risks)],
            "country_code": country,
            "kyc_status": "verified",
            "onboarded_date": f"2024-{(idx % 9) + 1:02d}-10",
            "updated_at": _ts(PROCESSING_DATES[0], 8, 10),
        }
        clients.append(cli)

    for day_idx, proc_date in enumerate(PROCESSING_DATES):
        for cli in clients:
            row = dict(cli)
            if cli["client_id"] == COLLISION_CLIENT_ID:
                if day_idx >= 3:
                    row["risk_profile"] = meta["collision_risk_day4"]
                    row["updated_at"] = _ts(PROCESSING_DATES[3], 12, 0)
                data["clients"][proc_date].append(row)
                # Same-day exact duplicate on Day 1 to test Silver intra-day dedup
                if day_idx == 0:
                    data["clients"][proc_date].append(dict(row))
            elif cli["client_id"] == f"{prefix}-CLI-001":
                # 3-version SCD2 progression on standard client 1 across Days 1, 3, 6
                if day_idx >= 5:
                    row["client_segment"] = "uhnw"
                    row["updated_at"] = _ts(PROCESSING_DATES[5], 14, 0)
                elif day_idx >= 2:
                    row["client_segment"] = "hnw"
                    row["updated_at"] = _ts(PROCESSING_DATES[2], 11, 30)
                data["clients"][proc_date].append(row)
                if not has_collision and day_idx == 0:
                    data["clients"][proc_date].append(dict(row))
            else:
                data["clients"][proc_date].append(row)

    return advisors, clients


def _build_accounts_and_portfolios(
    org_id: str,
    profile: ScaleProfile,
    meta: dict[str, Any],
    clients: list[dict[str, Any]],
    fee_schedules: list[dict[str, Any]],
    rng: random.Random,
    data: dict[str, dict[str, list[dict[str, Any]]]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    prefix = meta["prefix"]
    currency = meta["base_currency"]
    has_collision = org_id in COLLISION_ORGS

    account_types = ["individual", "joint", "trust", "retirement", "corporate"]
    strategies = ["core_equity", "balanced_60_40", "income_fixed", "global_macro"]
    benchmarks = ["SP500", "MSCI_WORLD", "AGG_BOND", "FTSE100"]

    accounts: list[dict[str, Any]] = []
    portfolios: list[dict[str, Any]] = []
    acct_seq = 1
    port_seq = 1

    for cli in clients:
        if cli["client_id"] == COLLISION_CLIENT_ID and has_collision:
            coll_acct = {
                "account_id": COLLISION_ACCOUNT_ID,
                "client_id": COLLISION_CLIENT_ID,
                "fee_schedule_id": fee_schedules[0]["fee_schedule_id"],
                "account_type": meta["collision_account_type"],
                "status": "Open",  # mixed-case noise
                "currency": f" {currency.lower()} ",  # raw whitespace/lowercase noise
                "cash_balance": meta["collision_cash_day1"],
                "opened_date": "2024-06-05",
                "updated_at": _ts(PROCESSING_DATES[0], 8, 30),
            }
            accounts.append(coll_acct)

            coll_port = {
                "portfolio_id": COLLISION_PORTFOLIO_ID,
                "account_id": COLLISION_ACCOUNT_ID,
                "portfolio_name": meta["collision_portfolio_name"],
                "strategy_type": meta["collision_strategy_day1"],
                "benchmark_code": meta["collision_benchmark"],
                "status": "active",
                "inception_date": "2024-06-10",
                "updated_at": _ts(PROCESSING_DATES[0], 8, 35),
            }
            portfolios.append(coll_port)
            continue

        for a_num in range(profile.accounts_per_client):
            acct_id = f"{prefix}-ACCT-{acct_seq:04d}"
            acct = {
                "account_id": acct_id,
                "client_id": cli["client_id"],
                "fee_schedule_id": fee_schedules[acct_seq % len(fee_schedules)]["fee_schedule_id"],
                "account_type": account_types[(acct_seq + a_num) % len(account_types)],
                "status": "open",
                "currency": currency,
                "cash_balance": round(rng.uniform(15000.0, 180000.0), 2),
                "opened_date": "2024-07-01",
                "updated_at": _ts(PROCESSING_DATES[0], 8, 40),
            }
            accounts.append(acct)

            port_id = f"{prefix}-PORT-{port_seq:04d}"
            port = {
                "portfolio_id": port_id,
                "account_id": acct_id,
                "portfolio_name": f"{prefix} Mandate {port_seq:03d}",
                "strategy_type": strategies[port_seq % len(strategies)],
                "benchmark_code": benchmarks[port_seq % len(benchmarks)],
                "status": "active",
                "inception_date": "2024-07-05",
                "updated_at": _ts(PROCESSING_DATES[0], 8, 45),
            }
            portfolios.append(port)
            acct_seq += 1
            port_seq += 1

    for day_idx, proc_date in enumerate(PROCESSING_DATES):
        for a_idx, acct in enumerate(accounts):
            row = dict(acct)
            if acct["account_id"] == COLLISION_ACCOUNT_ID:
                if day_idx >= 3:
                    row["cash_balance"] = meta["collision_cash_day4"]
                    row["currency"] = currency
                    row["updated_at"] = _ts(PROCESSING_DATES[3], 12, 30)
                data["accounts"][proc_date].append(row)
                if day_idx == 0:
                    data["accounts"][proc_date].append(dict(row))  # exact Day 1 duplicate
            elif a_idx == 1 and day_idx in {2, 3}:
                row["status"] = "restricted"
                row["updated_at"] = _ts(PROCESSING_DATES[2], 15, 0)
                data["accounts"][proc_date].append(row)
            elif a_idx == 1 and day_idx >= 4:
                row["status"] = "open"
                row["updated_at"] = _ts(PROCESSING_DATES[4], 10, 0)
                data["accounts"][proc_date].append(row)
            else:
                data["accounts"][proc_date].append(row)

        for port in portfolios:
            row = dict(port)
            if port["portfolio_id"] == COLLISION_PORTFOLIO_ID and day_idx >= 3:
                row["strategy_type"] = meta["collision_strategy_day4"]
                row["updated_at"] = _ts(PROCESSING_DATES[3], 12, 45)
            data["portfolios"][proc_date].append(row)

    return accounts, portfolios


def _build_holdings_and_statements(
    meta: dict[str, Any],
    accounts: list[dict[str, Any]],
    portfolios: list[dict[str, Any]],
    securities: list[dict[str, Any]],
    daily_prices: dict[tuple[str, str], float],
    rng: random.Random,
    data: dict[str, dict[str, list[dict[str, Any]]]],
) -> None:
    prefix = meta["prefix"]
    currency = meta["base_currency"]
    acct_by_id = {a["account_id"]: a for a in accounts}

    # Assign 3 consistent securities + share quantities per portfolio
    portfolio_positions: dict[str, list[tuple[dict[str, Any], float, float]]] = {}
    for port in portfolios:
        chosen = rng.sample(securities, k=min(3, len(securities)))
        positions: list[tuple[dict[str, Any], float, float]] = []
        for sec in chosen:
            qty = round(rng.uniform(25.0, 450.0), 4)
            cost_price = round(sec["reference_price"] * rng.uniform(0.88, 1.05), 4)
            positions.append((sec, qty, round(qty * cost_price, 2)))
        portfolio_positions[port["portfolio_id"]] = positions

    prev_ending_by_acct: dict[str, float] = {
        a["account_id"]: float(a["cash_balance"]) for a in accounts
    }
    first_holding_saved: dict[str, Any] | None = None
    day2_statement_saved: dict[str, Any] | None = None

    for day_idx, proc_date in enumerate(PROCESSING_DATES):
        acct_mv: dict[str, float] = {a["account_id"]: float(a["cash_balance"]) for a in accounts}

        for port in portfolios:
            port_id = port["portfolio_id"]
            for sec, qty, cost_basis in portfolio_positions[port_id]:
                mkt_price = daily_prices[(sec["security_id"], proc_date)]
                mkt_val = round(qty * mkt_price, 2)
                acct_mv[port["account_id"]] += mkt_val

                holding_row = {
                    "holding_id": f"{prefix}-HLD-{port_id}-{sec['security_id']}-{proc_date}",
                    "portfolio_id": port_id,
                    "security_id": sec["security_id"],
                    "as_of_date": proc_date,
                    "quantity": qty,
                    "cost_basis": cost_basis,
                    "market_price": mkt_price,
                    "market_value": mkt_val,
                    "currency": currency,
                    "updated_at": _ts(proc_date, 17, 0),
                }
                data["holdings"][proc_date].append(holding_row)
                if first_holding_saved is None and day_idx == 0:
                    first_holding_saved = dict(holding_row)

        # Cross-day restated duplicate holding on Day 2 (same holding_id as Day 1, newer updated_at)
        if day_idx == 1 and first_holding_saved is not None:
            restated = dict(first_holding_saved)
            restated["updated_at"] = _ts(proc_date, 9, 15)
            data["holdings"][proc_date].append(restated)

        # Daily statements per account
        for acct in accounts:
            acct_id = acct["account_id"]
            beg_val = round(prev_ending_by_acct[acct_id], 2)
            end_val = round(acct_mv[acct_id], 2)
            net_flows = round(rng.uniform(-1500.0, 4500.0), 2) if day_idx > 0 else 0.0
            accrued_fees = round(end_val * 0.00002, 2)
            stmt = {
                "statement_id": f"{prefix}-STMT-{acct_id}-{proc_date}",
                "account_id": acct_id,
                "statement_date": proc_date,
                "beginning_value": beg_val,
                "net_flows": net_flows,
                "ending_value": end_val,
                "accrued_fees": accrued_fees,
                "currency": acct_by_id[acct_id]["currency"].strip().upper(),
                "updated_at": _ts(proc_date, 18, 0),
            }
            data["statements"][proc_date].append(stmt)
            prev_ending_by_acct[acct_id] = end_val
            if day_idx == 1 and day2_statement_saved is None:
                day2_statement_saved = dict(stmt)

        # Late-arriving statement adjustment on Day 5 referencing Day 2 statement_date
        if day_idx == 4 and day2_statement_saved is not None:
            late_stmt = dict(day2_statement_saved)
            late_stmt["accrued_fees"] = round(float(late_stmt["accrued_fees"]) + 12.50, 2)
            late_stmt["updated_at"] = _ts(proc_date, 11, 30)
            data["statements"][proc_date].append(late_stmt)


def _build_trades_and_transactions(
    org_id: str,
    profile: ScaleProfile,
    meta: dict[str, Any],
    portfolios: list[dict[str, Any]],
    securities: list[dict[str, Any]],
    daily_prices: dict[tuple[str, str], float],
    rng: random.Random,
    data: dict[str, dict[str, list[dict[str, Any]]]],
) -> None:
    prefix = meta["prefix"]
    currency = meta["base_currency"]
    has_collision = org_id in COLLISION_ORGS

    # 1. Seed deliberate collision trade lifecycle in org_meridian & org_vanguardia
    if has_collision:
        sec0 = securities[0]
        price0 = daily_prices[(sec0["security_id"], PROCESSING_DATES[0])]
        qty0 = float(meta["collision_trade_qty"])
        gross0 = round(qty0 * price0, 2)
        coll_trade_base = {
            "trade_id": COLLISION_TRADE_ID,
            "account_id": COLLISION_ACCOUNT_ID,
            "portfolio_id": COLLISION_PORTFOLIO_ID,
            "security_id": sec0["security_id"],
            "trade_date": PROCESSING_DATES[0],
            "settlement_date": _add_days(PROCESSING_DATES[0], 2),
            "side": meta["collision_trade_side"],
            "quantity": qty0,
            "execution_price": price0,
            "gross_amount": gross0,
            "commission": 25.00 if org_id == "org_meridian" else 18.50,
            "currency": currency,
            "status": "executed",
            "updated_at": _ts(PROCESSING_DATES[0], 10, 0),
        }
        data["trades"][PROCESSING_DATES[0]].append(dict(coll_trade_base))
        data["trades"][PROCESSING_DATES[0]].append(dict(coll_trade_base))  # Day 1 exact duplicate

        if org_id == "org_meridian":
            alloc = dict(coll_trade_base)
            alloc["status"] = "allocated"
            alloc["updated_at"] = _ts(PROCESSING_DATES[1], 11, 0)
            data["trades"][PROCESSING_DATES[1]].append(alloc)

        settled = dict(coll_trade_base)
        settled["status"] = "settled"
        settled["updated_at"] = _ts(PROCESSING_DATES[2], 15, 0)
        data["trades"][PROCESSING_DATES[2]].append(settled)

    # 2. Designated malformed test record on Day 1 in transactions (1 per org)
    # Preserved raw in Bronze; filtered out by Silver quality rules.
    data["transactions"][PROCESSING_DATES[0]].append(
        {
            "transaction_id": "",
            "account_id": "",
            "portfolio_id": "",
            "security_id": None,
            "transaction_date": PROCESSING_DATES[0],
            "transaction_type": "unknown",
            "amount": 0.0,
            "currency": currency,
            "status": "pending",
            "updated_at": _ts(PROCESSING_DATES[0], 23, 59),
        }
    )

    trade_seq = 1
    txn_seq = 1
    txn_types = ["deposit", "withdrawal", "dividend", "fee", "buy_settlement", "sell_settlement"]
    day2_txn_for_dup: dict[str, Any] | None = None

    for day_idx, proc_date in enumerate(PROCESSING_DATES):
        # Regular daily trades
        for _ in range(profile.daily_trades_per_org):
            port = rng.choice(portfolios)
            sec = rng.choice(securities)
            px = daily_prices[(sec["security_id"], proc_date)]
            qty = round(rng.uniform(10.0, 200.0), 4)
            side = rng.choice(["BUY", "SELL"])
            gross = round(qty * px, 2)
            # Optional NULL commission on ETF trades -> coalesced to 0.0 in Silver
            commission: float | None = None if sec["asset_class"] == "ETF" else round(max(4.95, gross * 0.0005), 2)

            trade_row = {
                "trade_id": f"{prefix}-TRD-{trade_seq:05d}",
                "account_id": port["account_id"],
                "portfolio_id": port["portfolio_id"],
                "security_id": sec["security_id"],
                "trade_date": proc_date,
                "settlement_date": _add_days(proc_date, 2),
                "side": side,
                "quantity": qty,
                "execution_price": px,
                "gross_amount": gross,
                "commission": commission,
                "currency": currency,
                "status": "executed",
                "updated_at": _ts(proc_date, 13, trade_seq % 55),
            }
            data["trades"][proc_date].append(trade_row)

            # T+2 settlement update for trades within the 7-day window
            if day_idx + 2 < len(PROCESSING_DATES):
                settle_date = PROCESSING_DATES[day_idx + 2]
                trd_settled = dict(trade_row)
                trd_settled["status"] = "settled"
                trd_settled["updated_at"] = _ts(settle_date, 16, 0)
                data["trades"][settle_date].append(trd_settled)

            trade_seq += 1

        # Regular daily transactions
        for _ in range(profile.daily_transactions_per_org):
            port = rng.choice(portfolios)
            t_type = rng.choice(txn_types)
            sec_id: str | None = (
                None
                if t_type in {"deposit", "withdrawal", "fee"}
                else rng.choice(securities)["security_id"]
            )
            raw_amt = round(rng.uniform(250.0, 25000.0), 2)
            if t_type in {"withdrawal", "fee", "buy_settlement"}:
                raw_amt = -abs(raw_amt)

            txn_row = {
                "transaction_id": f"{prefix}-TXN-{txn_seq:05d}",
                "account_id": port["account_id"],
                "portfolio_id": port["portfolio_id"],
                "security_id": sec_id,
                "transaction_date": proc_date,
                "transaction_type": t_type,
                "amount": raw_amt,
                "currency": f" {currency} " if txn_seq % 5 == 0 else currency,
                "status": "settled" if day_idx < len(PROCESSING_DATES) - 1 else "pending",
                "updated_at": _ts(proc_date, 15, txn_seq % 55),
            }
            data["transactions"][proc_date].append(txn_row)
            if day_idx == 1 and day2_txn_for_dup is None:
                day2_txn_for_dup = dict(txn_row)
            txn_seq += 1

        # Cross-day duplicate transaction re-ingested on Day 3
        if day_idx == 2 and day2_txn_for_dup is not None:
            data["transactions"][proc_date].append(dict(day2_txn_for_dup))

        # Late-arriving transaction on Day 5 with transaction_date = Day 2
        if day_idx == 4:
            port = portfolios[0]
            data["transactions"][proc_date].append(
                {
                    "transaction_id": f"{prefix}-TXN-LATE-001",
                    "account_id": port["account_id"],
                    "portfolio_id": port["portfolio_id"],
                    "security_id": securities[0]["security_id"],
                    "transaction_date": PROCESSING_DATES[1],  # 3 days before processing_date!
                    "transaction_type": "dividend",
                    "amount": 1425.75,
                    "currency": currency,
                    "status": "settled",
                    "updated_at": _ts(proc_date, 10, 15),
                }
            )


def build_organisation_dataset(
    org_id: str,
    profile: ScaleProfile,
    rng: random.Random,
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """Generate all 11 wealth-management tables across 7 dates for one organisation."""
    meta = ORG_METADATA[org_id]
    data = _init_table_buckets()

    fee_schedules = _build_organisations_and_fee_schedules(org_id, profile, meta, data)
    securities, daily_prices = _build_securities(profile, meta, rng, data)
    _, clients = _build_advisors_and_clients(org_id, profile, meta, data)
    accounts, portfolios = _build_accounts_and_portfolios(
        org_id, profile, meta, clients, fee_schedules, rng, data
    )
    _build_holdings_and_statements(
        meta, accounts, portfolios, securities, daily_prices, rng, data
    )
    _build_trades_and_transactions(
        org_id, profile, meta, portfolios, securities, daily_prices, rng, data
    )
    return data
