# DATA-1 Gold Layer Design & ClickHouse Engine Decisions

## 1. Gold Layer Objectives

The Gold layer delivers business-ready, multi-tenant wealth-management analytical tables compiled from YAML configurations (`configs/gold/*.yaml`). Every Gold table joins normalized Silver `_current` entities, enforces strict `organisation_id` boundaries, and uses a deliberately selected ClickHouse table engine matched to its query and merge workload.

---

## 2. Analytical Table Catalog (6 Wealth-Management Gold Tables)

### 2.1 `gold_org_aum_summary` — Total Assets Under Management (AUM) by Organisation & Valuation Date
- **Business Questions**: What is each firm's daily total holdings market value, total cost basis, unrealized P&L, share units, and active position count?
- **Silver Sources**: `holdings_current` (`h`) INNER JOIN `portfolios_current` (`p`) INNER JOIN `accounts_current` (`a`) INNER JOIN `organisations_current` (`org`) — all joined on `organisation_id` + entity key.
- **Grain**: `(organisation_id, as_of_date, currency)`
- **Metrics**: `firm_name`, `total_market_value`, `total_cost_basis`, `unrealized_pnl`, `position_count`, `total_units`.
- **ClickHouse Engine**: `SummingMergeTree((total_market_value, total_cost_basis, unrealized_pnl, position_count, total_units))`
  - `PARTITION BY toYYYYMM(as_of_date)`
  - `ORDER BY (organisation_id, as_of_date, currency)`
- **Engine Rationale**: All measures are strictly additive daily rollups. `SummingMergeTree` automatically folds rows sharing the same `(organisation_id, as_of_date, currency)` key during background merges, keeping time-series storage compact and executive AUM dashboards fast.

### 2.2 `gold_org_account_counts` — Account Counts & Cash Balances by Organisation, Type, and Status
- **Business Questions**: How many open/restricted/closed accounts does each organisation operate by account type, what is total cash held, and what is the average advisory fee (bps)?
- **Silver Sources**: `accounts_current` (`a`) INNER JOIN `fee_schedules_current` (`fs`) INNER JOIN `clients_current` (`c`).
- **Grain**: `(organisation_id, account_type, status, currency)`
- **Metrics**: `account_count`, `distinct_clients`, `total_cash_balance`, `avg_fee_bps`, `refreshed_at`.
- **ClickHouse Engine**: `ReplacingMergeTree(refreshed_at)`
  - `ORDER BY (organisation_id, account_type, status, currency)`
- **Engine Rationale**: Represents a mutable current-state operational summary rebuilt on each pipeline run; `ReplacingMergeTree(refreshed_at)` keeps the latest snapshot per `(organisation_id, account_type, status, currency)` without duplicate rows.

### 2.3 `gold_portfolio_valuations` — Latest Portfolio Valuation Scorecard
- **Business Questions**: What is each portfolio's latest valuation, holdings market value, cost basis, unrealized P&L, account cash balance, and client attribution?
- **Silver Sources**: `portfolios_current` (`p`) INNER JOIN `accounts_current` (`a`) INNER JOIN `clients_current` (`c`) INNER JOIN `holdings_current` (`h`, filtered to latest `as_of_date`).
- **Grain**: `(organisation_id, portfolio_id)`
- **Metrics**: `portfolio_name`, `strategy_type`, `account_id`, `client_id`, `client_name`, `currency`, `latest_valuation_date`, `latest_holdings_value`, `latest_cost_basis`, `unrealized_pnl`, `account_cash_balance`, `holding_count`, `refreshed_at`.
- **ClickHouse Engine**: `ReplacingMergeTree(refreshed_at)`
  - `ORDER BY (organisation_id, portfolio_id)`
- **Engine Rationale**: Mutable entity-level 360 snapshot per `(organisation_id, portfolio_id)` updated daily as market prices and positions change; `ReplacingMergeTree` supports fast point lookups by tenant and portfolio while deduplicating older refreshes.

### 2.4 `gold_holdings_by_asset_class` — Asset Allocation & Concentration by Organisation & Asset Class
- **Business Questions**: How are assets distributed across `Equity`, `Fixed Income`, `ETF`, `Alternatives`, and `Cash` per organisation, how many distinct portfolios/clients hold each asset class, and what is the average holding size?
- **Silver Sources**: `holdings_current` (`h`) INNER JOIN `securities_current` (`s`) INNER JOIN `portfolios_current` (`p`) INNER JOIN `accounts_current` (`a`).
- **Grain**: `(organisation_id, as_of_date, asset_class, currency)`
- **Metrics (Binary States + Companion View `gold_holdings_by_asset_class_v`)**:
  - `market_value_state` (`AggregateFunction(sum, Float64)`) → `sumMerge`
  - `cost_basis_state` (`AggregateFunction(sum, Float64)`) → `sumMerge`
  - `distinct_portfolios_state` (`AggregateFunction(uniqExact, String)`) → `uniqExactMerge`
  - `distinct_clients_state` (`AggregateFunction(uniqExact, String)`) → `uniqExactMerge`
  - `avg_position_value_state` (`AggregateFunction(avg, Float64)`) → `avgMerge`
- **ClickHouse Engine**: `AggregatingMergeTree()` + companion `VIEW gold_holdings_by_asset_class_v`
  - `PARTITION BY toYYYYMM(as_of_date)`
  - `ORDER BY (organisation_id, as_of_date, asset_class, currency)`
- **Engine Rationale**: Asset allocation analytics mix additive sums with non-additive exact distinct counts (`uniqExact` portfolios and clients) and averages. `AggregatingMergeTree` stores mergeable binary `AggregateFunction` states queried seamlessly through `gold_holdings_by_asset_class_v`.

### 2.5 `gold_daily_transactions` — Cash Flows, Dividends, Fees, and Trade Settlements by Organisation & Date
- **Business Questions**: What are daily inflows, outflows, dividend income, advisory fee collections, and settled ratio per organisation and transaction type?
- **Silver Sources**: `transactions_current` (`t`) INNER JOIN `portfolios_current` (`p`) INNER JOIN `accounts_current` (`a`).
- **Grain**: `(organisation_id, transaction_date, transaction_type, currency)`
- **Metrics**: `transaction_count`, `settled_count`, `settlement_rate_pct`, `total_amount`.
- **ClickHouse Engine**: `MergeTree()`
  - `PARTITION BY toYYYYMM(transaction_date)`
  - `ORDER BY (organisation_id, transaction_date, transaction_type, currency)`
- **Engine Rationale**: Includes pre-computed non-additive ratio KPIs (`settlement_rate_pct`) refreshed per batch. Plain `MergeTree` offers predictable read semantics with zero merge-time collapsing side effects and optimal date-range pruning by `(organisation_id, transaction_date)`.

### 2.6 `gold_advisor_client_metrics` — Advisor Book of Business (Clients, Accounts, Portfolios, Trade Volume)
- **Business Questions**: How many clients, accounts, and portfolios does each advisor manage, and what is their executed trade volume and commission revenue?
- **Silver Sources**: `advisors_current` (`adv`) LEFT JOIN `clients_current` (`c`) LEFT JOIN `accounts_current` (`a`) LEFT JOIN `portfolios_current` (`p`) LEFT JOIN `trades_current` (`tr`).
- **Grain**: `(organisation_id, advisor_id)`
- **Metrics**: `advisor_name`, `branch_city`, `seniority_level`, `client_count`, `account_count`, `portfolio_count`, `trade_count`, `total_trade_gross_volume`, `total_commissions`, `refreshed_at`.
- **ClickHouse Engine**: `ReplacingMergeTree(refreshed_at)`
  - `ORDER BY (organisation_id, advisor_id)`
- **Engine Rationale**: Mutable advisor scorecard keyed by `(organisation_id, advisor_id)` rebuilt as clients onboard and trades settle.

---

## 3. Engine Selection Summary Matrix

| Gold Table | ClickHouse Engine | Partition Key | Leading Sort Key | Why Selected |
| --- | --- | --- | --- | --- |
| `gold_org_aum_summary` | `SummingMergeTree` | `toYYYYMM(as_of_date)` | `organisation_id` | Strictly additive daily financial totals fold during background merges |
| `gold_org_account_counts` | `ReplacingMergeTree(refreshed_at)` | None | `organisation_id` | Mutable current-state account count & cash snapshot |
| `gold_portfolio_valuations` | `ReplacingMergeTree(refreshed_at)` | None | `organisation_id` | Mutable entity-level portfolio 360 scorecard |
| `gold_holdings_by_asset_class` (+ `_v`) | `AggregatingMergeTree` | `toYYYYMM(as_of_date)` | `organisation_id` | Non-additive `uniqExact` + `avg` states merged via companion view |
| `gold_daily_transactions` | `MergeTree` | `toYYYYMM(transaction_date)` | `organisation_id` | Non-additive percentage ratios (`settlement_rate_pct`) with fast range scans |
| `gold_advisor_client_metrics` | `ReplacingMergeTree(refreshed_at)` | None | `organisation_id` | Mutable advisor book-of-business KPIs |

---

## 4. Tenant Isolation Enforcement & Automated Guard Tests (`src/gold/guards.py`)

Every Gold YAML config and compiled SQL statement MUST pass 5 mandatory guard checks before execution:
1. **SELECT Guard**: `organisation_id` must be projected in `select`.
2. **GROUP BY Guard (Config + SQL AST)**: `organisation_id` (or `<alias>.organisation_id`) must appear in YAML `group_by` **and** in the compiled SQL `GROUP BY` clause parsed via `sqlparse`.
3. **ORDER BY Guard**: `engine.order_by[0]` must be `organisation_id`.
4. **JOIN Tenant Predicate Guard**: Every `JOIN` condition must explicitly equate `organisation_id` between the joined alias and an already-bound upstream alias (e.g., `p.organisation_id = h.organisation_id`), preventing cross-tenant fanout on colliding keys (`PORT-COLL-001`, `ACCT-COLL-001`, `CLIENT-COLL-001`).
5. **Companion View Guard**: Any `read_view` must also project and `GROUP BY organisation_id`.

### Automated Negative Mutation Guard Tests (`tests/unit/test_tenant_guards.py`)
Marked with `@pytest.mark.guard`, automated tests clone each production Gold YAML and deliberately strip `organisation_id` from:
- `group_by`
- `select`
- `engine.order_by`
- a `JOIN` `condition`
- `read_view.group_by`
- raw compiled SQL `GROUP BY`

Every single mutation MUST raise `TenantIsolationViolationError`.
