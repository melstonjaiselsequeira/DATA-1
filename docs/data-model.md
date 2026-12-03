# DATA-1 Wealth-Management Data Model

## 1. Domain Selection & Multi-Tenant Scope

DATA-1 models a multi-tenant **Wealth-Management & Advisory Platform** serving **3 synthetic wealth-management organisations** across **7 daily processing batches** (`2025-01-01` through `2025-01-07`):

| `organisation_id` | Synthetic Firm Name | Base Currency | Jurisdiction | Key Prefix |
| --- | --- | --- | --- | --- |
| `org_meridian` | Meridian Private Wealth | `USD` | `US` | `MER` |
| `org_vanguardia` | Vanguardia Asset Advisory | `EUR` | `DE` | `VAN` |
| `org_solstice` | Solstice Capital Partners | `GBP` | `GB` | `SOL` |

All **11 source tables** (exceeding the minimum of 10) live under `s3://bronze/source/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc`. `organisation_id` and `processing_date` are extracted from partition paths in Bronze and persisted as leading tenant/partition columns in Silver.

---

## 2. Entity-Relationship Diagram (Normalized Silver Layer)

```mermaid
erDiagram
    organisations ||--o{ advisors : "employs (org_id)"
    organisations ||--o{ fee_schedules : "defines (org_id)"
    organisations ||--o{ securities : "lists in catalog (org_id)"
    advisors ||--o{ clients : "advises (org_id, advisor_id)"
    clients ||--o{ accounts : "owns (org_id, client_id)"
    fee_schedules ||--o{ accounts : "prices (org_id, fee_schedule_id)"
    accounts ||--o{ portfolios : "contains (org_id, account_id)"
    accounts ||--o{ statements : "generates (org_id, account_id)"
    portfolios ||--o{ holdings : "holds positions (org_id, portfolio_id)"
    portfolios ||--o{ transactions : "records cash/ledger (org_id, portfolio_id)"
    portfolios ||--o{ trades : "executes orders (org_id, portfolio_id)"
    securities ||--o{ holdings : "valued by (org_id, security_id)"
    securities ||--o{ trades : "traded in (org_id, security_id)"
    securities ||--o{ transactions : "referenced by (org_id, security_id)"
```

---

## 3. Complete 11-Table Specification

### Table 1: `organisations` (Tenant Reference Master — Root)
- **Purpose**: Stores organisation-level metadata, jurisdiction, base currency, and AUM tier for each wealth firm.
- **Business Key (Scoped)**: `(organisation_id, org_code)`
- **Silver Mode**: `scd2_and_current` (tracks `firm_name`, `base_currency`, `regulatory_region`, `status`)
- **Columns**:
  - `org_code` (`String`) — vendor firm code
  - `firm_name` (`String`) — synthetic firm display name
  - `base_currency` (`String`) — `USD`, `EUR`, `GBP`
  - `regulatory_region` (`String`) — `US`, `EU`, `UK`
  - `status` (`String`) — `active`, `onboarding`
  - `created_at` (`String` → `DateTime`), `updated_at` (`String` → `DateTime`)

### Table 2: `fee_schedules` (Advisory Fee Tiers — Root)
- **Purpose**: Defines management fee basis points (bps) and minimum fee thresholds assigned to client accounts.
- **Business Key (Scoped)**: `(organisation_id, fee_schedule_id)`
- **Silver Mode**: `scd2_and_current` (tracks `schedule_name`, `annual_fee_bps`, `min_annual_fee`, `is_active`)
- **Columns**:
  - `fee_schedule_id` (`String`)
  - `schedule_name` (`String`) — e.g. `Private Client Standard`, `Institutional Tier`
  - `annual_fee_bps` (`Float64` → `Decimal64(2)`) — fee in basis points (e.g., `65.00` = 0.65%)
  - `min_annual_fee` (`Float64` → `Decimal64(2)`)
  - `billing_frequency` (`String`) — `quarterly`, `monthly`
  - `is_active` (`Int32` → `UInt8`)
  - `updated_at` (`String` → `DateTime`)

### Table 3: `securities` (Instrument Master — Root)
- **Purpose**: Reference catalog of tradable financial instruments (equities, fixed income, ETFs, cash equivalents) with asset class and daily reference price.
- **Business Key (Scoped)**: `(organisation_id, security_id)`
- **Silver Mode**: `scd2_and_current` (tracks `ticker`, `security_name`, `asset_class`, `sector`, `currency`, `reference_price`, `is_active`)
- **Columns**:
  - `security_id` (`String`), `ticker` (`String`), `isin` (`String`)
  - `security_name` (`String`)
  - `asset_class` (`String`) — `Equity`, `Fixed Income`, `ETF`, `Alternatives`, `Cash`
  - `sector` (`String`), `currency` (`String`)
  - `reference_price` (`Float64` → `Decimal64(4)`)
  - `is_active` (`Int32` → `UInt8`), `updated_at` (`String` → `DateTime`)

### Table 4: `advisors` (Relationship Managers — Child of `organisations`)
- **Purpose**: Wealth advisors responsible for managing client relationships and books of business.
- **Business Key (Scoped)**: `(organisation_id, advisor_id)`
- **Parent Relationship**: `organisations` (implicit via `organisation_id`)
- **Silver Mode**: `scd2_and_current` (tracks `advisor_name`, `branch_city`, `seniority_level`, `status`)
- **Columns**:
  - `advisor_id` (`String`), `advisor_name` (`String`), `branch_city` (`String`)
  - `seniority_level` (`String`) — `associate`, `senior`, `managing_director`
  - `status` (`String`) — `active`, `on_leave`
  - `hire_date` (`String` → `Date`), `updated_at` (`String` → `DateTime`)

### Table 5: `clients` (Wealth Clients — Child of `advisors`)
- **Purpose**: Synthetic individual and institutional wealth clients assigned to an advisor.
- **Business Key (Scoped)**: `(organisation_id, client_id)`
- **Parent Relationship**: `advisors` (`clients.advisor_id → advisors.advisor_id`, tenant-matched)
- **Silver Mode**: `scd2_and_current` (tracks `advisor_id`, `client_name`, `client_segment`, `risk_profile`, `country_code`, `kyc_status`)
- **Deliberate Collision Key**: `CLIENT-COLL-001` exists in both `org_meridian` and `org_vanguardia` with distinct names, segments, advisors, and risk profiles.
- **Columns**:
  - `client_id` (`String`), `advisor_id` (`String`), `client_name` (`String`)
  - `client_segment` (`String`) — `affluent`, `hnw`, `uhnw`, `institutional`
  - `risk_profile` (`String`) — `conservative`, `balanced`, `growth`, `aggressive`
  - `country_code` (`String`), `kyc_status` (`String`) — `verified`, `pending_review`
  - `onboarded_date` (`String` → `Date`), `updated_at` (`String` → `DateTime`)

### Table 6: `accounts` (Custodial Accounts — Child of `clients` & `fee_schedules`)
- **Purpose**: Legal investment accounts (taxable brokerage, IRA/retirement, trust, corporate) owned by clients.
- **Business Key (Scoped)**: `(organisation_id, account_id)`
- **Parent Relationships**: `clients` (`client_id`), `fee_schedules` (`fee_schedule_id`), both tenant-matched
- **Silver Mode**: `scd2_and_current` (tracks `client_id`, `fee_schedule_id`, `account_type`, `status`, `currency`, `cash_balance`)
- **Deliberate Collision Key**: `ACCT-COLL-001` exists in both `org_meridian` and `org_vanguardia`.
- **Columns**:
  - `account_id` (`String`), `client_id` (`String`), `fee_schedule_id` (`String`)
  - `account_type` (`String`) — `individual`, `joint`, `trust`, `retirement`, `corporate`
  - `status` (`String`) — `open`, `restricted`, `closed`
  - `currency` (`String`), `cash_balance` (`Float64` → `Decimal64(2)`)
  - `opened_date` (`String` → `Date`), `updated_at` (`String` → `DateTime`)

### Table 7: `portfolios` (Investment Portfolios — Child of `accounts`)
- **Purpose**: Managed investment sleeves/mandates inside accounts with benchmark and strategy metadata.
- **Business Key (Scoped)**: `(organisation_id, portfolio_id)`
- **Parent Relationship**: `accounts` (`account_id`), tenant-matched
- **Silver Mode**: `scd2_and_current` (tracks `account_id`, `portfolio_name`, `strategy_type`, `benchmark_code`, `status`)
- **Deliberate Collision Key**: `PORT-COLL-001` exists in both `org_meridian` and `org_vanguardia`.
- **Columns**:
  - `portfolio_id` (`String`), `account_id` (`String`), `portfolio_name` (`String`)
  - `strategy_type` (`String`) — `core_equity`, `balanced_60_40`, `income_fixed`, `global_macro`
  - `benchmark_code` (`String`) — e.g. `SP500`, `MSCI_WORLD`, `AGG_BOND`
  - `status` (`String`), `inception_date` (`String` → `Date`), `updated_at` (`String` → `DateTime`)

### Table 8: `holdings` (Daily Position Snapshots — Child of `portfolios` & `securities`)
- **Purpose**: Daily portfolio security positions (quantity, cost basis, market value) by valuation date.
- **Business Key (Scoped)**: `(organisation_id, holding_id)` (where `holding_id` uniquely identifies a `(portfolio_id, security_id, as_of_date)` position snapshot, deduplicated to one logical row per business key, organisation, and processing day)
- **Parent Relationships**: `portfolios` (`portfolio_id`), `securities` (`security_id`), both tenant-matched
- **Silver Mode**: `dedup_current` (retains one deduplicated latest valuation per `(organisation_id, portfolio_id, security_id, as_of_date)`)
- **Columns**:
  - `holding_id` (`String`), `portfolio_id` (`String`), `security_id` (`String`)
  - `as_of_date` (`String` → `Date`)
  - `quantity` (`Float64` → `Decimal64(4)`)
  - `cost_basis` (`Float64` → `Decimal64(2)`)
  - `market_price` (`Float64` → `Decimal64(4)`)
  - `market_value` (`Float64` → `Decimal64(2)`)
  - `currency` (`String`), `updated_at` (`String` → `DateTime`)

### Table 9: `transactions` (Cash & Ledger Activity — Child of `accounts`, `portfolios` & optional `securities`)
- **Purpose**: Deposits, withdrawals, dividends, advisory fee debits, and trade settlements affecting account and portfolio cash/value.
- **Business Key (Scoped)**: `(organisation_id, transaction_id)`
- **Parent Relationships**: `accounts` (`account_id`), `portfolios` (`portfolio_id`), tenant-matched (`security_id` nullable for pure cash deposits/fees)
- **Silver Mode**: `dedup_current` (idempotent deduplication of ledger events; malformed blank `transaction_id` rows filtered out)
- **Columns**:
  - `transaction_id` (`String`), `account_id` (`String`), `portfolio_id` (`String`), `security_id` (`Nullable(String)`)
  - `transaction_date` (`String` → `Date`)
  - `transaction_type` (`String`) — `deposit`, `withdrawal`, `dividend`, `fee`, `buy_settlement`, `sell_settlement`
  - `amount` (`Float64` → `Decimal64(2)`), `currency` (`String`)
  - `status` (`String`) — `settled`, `pending`
  - `updated_at` (`String` → `DateTime`)

### Table 10: `trades` (Trade Executions — Child of `accounts`, `portfolios` & `securities`)
- **Purpose**: Buy/sell security order executions with fill price, commission, and settlement lifecycle (`executed → allocated → settled`).
- **Business Key (Scoped)**: `(organisation_id, trade_id)`
- **Parent Relationships**: `accounts` (`account_id`), `portfolios` (`portfolio_id`), `securities` (`security_id`), all tenant-matched
- **Silver Mode**: `scd2_and_current` (tracks settlement status transition `executed → allocated → settled`)
- **Deliberate Collision Key**: `TRD-COLL-001` exists in both `org_meridian` and `org_vanguardia`.
- **Columns**:
  - `trade_id` (`String`), `account_id` (`String`), `portfolio_id` (`String`), `security_id` (`String`)
  - `trade_date` (`String` → `Date`), `settlement_date` (`String` → `Date`)
  - `side` (`String`) — `BUY`, `SELL`
  - `quantity` (`Float64` → `Decimal64(4)`), `execution_price` (`Float64` → `Decimal64(4)`)
  - `gross_amount` (`Float64` → `Decimal64(2)`), `commission` (`Float64` → `Decimal64(2)`)
  - `currency` (`String`), `status` (`String`), `updated_at` (`String` → `DateTime`)

### Table 11: `statements` (Periodic Account Statements — Child of `accounts`)
- **Purpose**: Account valuation snapshots summarizing beginning value, net flows, ending market value, and accrued fees.
- **Business Key (Scoped)**: `(organisation_id, statement_id)`
- **Parent Relationship**: `accounts` (`account_id`), tenant-matched
- **Silver Mode**: `dedup_current`
- **Columns**:
  - `statement_id` (`String`), `account_id` (`String`), `statement_date` (`String` → `Date`)
  - `beginning_value` (`Float64` → `Decimal64(2)`), `net_flows` (`Float64` → `Decimal64(2)`)
  - `ending_value` (`Float64` → `Decimal64(2)`), `accrued_fees` (`Float64` → `Decimal64(2)`)
  - `currency` (`String`), `updated_at` (`String` → `DateTime`)

---

## 4. Processing Dates & Historical Fields

- Every Bronze view exposes `processing_date` (`Date`, extracted from `processing_date=YYYY-MM-DD` partition path) and `organisation_id` (`String`, extracted from `organisation_id=<org>`).
- Every Silver table retains `organisation_id`, `processing_date`, and `updated_at`.
- Every SCD Type 2 history table (`silver.<table>_history`) appends `record_hash` (`String`), `version_num` (`UInt32`), `valid_from` (`DateTime`), `valid_to` (`DateTime`, open-ended sentinel `2099-12-31 23:59:59`), and `is_current` (`UInt8`).
