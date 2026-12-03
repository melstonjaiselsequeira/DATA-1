# DATA-1 Synthetic Wealth-Management Dataset Description

## 1. Overview & Reproducibility

The DATA-1 synthetic dataset models a multi-tenant **Wealth-Management & Advisory Platform** generated entirely from scratch with **zero real customer or financial PII**. All files are genuine **Apache ORC** binary files created with **PyArrow (`pyarrow.orc`)** using a deterministic fixed random seed (`DATA1_SEED=20250101`).

Running `python -m data_generator generate --profile <small|demo> --seed 20250101` produces identical schemas, row counts, and record values across executions and platforms (Windows `TZDIR` is automatically configured via `tzdata`).

---

## 2. Scale Dimensions & Profiles

| Dimension | `small` Profile (Fast Tests) | `demo` Profile (Full Demonstration) |
| --- | --- | --- |
| **Bronze Tables** | 11 | 11 |
| **Synthetic Organisations** | 3 | 3 |
| **Processing Dates** | 7 (`2025-01-01`..`2025-01-07`) | 7 (`2025-01-01`..`2025-01-07`) |
| **ORC Partition Files** | 231 (all non-empty) | 231 (all non-empty) |
| **Total Rows Generated** | **1,079** | **4,226** |
| **Advisors per Org** | 2 | 5 |
| **Standard Clients per Org** | 4 (+1 collision client in 2 orgs) | 12 (+1 collision client in 2 orgs) |
| **Accounts per Standard Client** | 1 | 2 |
| **Securities per Org** | 6 | 12 |
| **Fee Schedules per Org** | 2 | 3 |
| **Daily Trades per Org** | 2 (+ T+2 settlements & collision) | 6 (+ T+2 settlements & collision) |
| **Daily Transactions per Org** | 3 (+ dupes, late-arrivals, 1 bad row) | 8 (+ dupes, late-arrivals, 1 bad row) |

---

## 3. Synthetic Organisations (3 Tenants)

| `organisation_id` | `org_code` | Synthetic Firm Name | Currency | Jurisdiction | Prefix |
| --- | --- | --- | --- | --- | --- |
| `org_meridian` | `MER-WM-01` | Meridian Private Wealth | `USD` | `US` | `MER` |
| `org_vanguardia` | `VAN-WM-02` | Vanguardia Asset Advisory | `EUR` | `EU` (`DE`) | `VAN` |
| `org_solstice` | `SOL-WM-03` | Solstice Capital Partners | `GBP` | `UK` (`GB`) | `SOL` |

---

## 4. Processing Dates (7 Batches)

`2025-01-01`, `2025-01-02`, `2025-01-03`, `2025-01-04`, `2025-01-05`, `2025-01-06`, `2025-01-07`

- **Day 1 (`2025-01-01`)**: Baseline snapshots, same-day exact duplicates, collision entities, and 1 designated malformed transaction per org.
- **Day 2 (`2025-01-02`)**: Cross-day restated holding duplicate, `org_meridian` collision trade `allocated`, Day 2 transactions/statements.
- **Day 3 (`2025-01-03`)**: Standard client 1 segment upgrade (`affluent → hnw`), account 2 `open → restricted`, T+2 trade settlements, cross-day duplicate transaction.
- **Day 4 (`2025-01-04`)**: SCD Type 2 updates across `clients` (`CLIENT-COLL-001` risk profile), `accounts` (`ACCT-COLL-001` cash), `portfolios` (`PORT-COLL-001` strategy), `advisors` (promotion), and `fee_schedules` (bps reduction).
- **Day 5 (`2025-01-05`)**: Account 2 returns `restricted → open`, no-op re-deliveries of Day 4 states, **late-arriving dividend transaction** (`transaction_date = 2025-01-02`) and **late-arriving statement adjustment** (`statement_date = 2025-01-02`).
- **Day 6 (`2025-01-06`)**: Standard client 1 segment upgrade (`hnw → uhnw`), ongoing daily holdings/prices/trades/statements.
- **Day 7 (`2025-01-07`)**: Final snapshot batch, pending end-of-window trades and transactions.

---

## 5. MinIO Partition Structure

All raw ORC files follow one strict, consistent Hive-style path convention inside bucket `bronze`:

```text
s3://bronze/source/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc
```

Example object keys:
- `source/accounts/organisation_id=org_meridian/processing_date=2025-01-01/data.orc`
- `source/clients/organisation_id=org_vanguardia/processing_date=2025-01-04/data.orc`
- `source/holdings/organisation_id=org_solstice/processing_date=2025-01-07/data.orc`

**Partition Purity**: `organisation_id` and `processing_date` are intentionally omitted from the ORC column payload so ClickHouse Bronze external tables must extract them directly from `_path`.

---

## 6. Table List, Schemas, Relationships & Exact Record Counts

| # | Table | Raw ORC Columns & PyArrow Types | Tenant-Scoped Parent Relationships | Rows (`small`) | Rows (`demo`) |
| --- | --- | --- | --- | ---: | ---: |
| 1 | `organisations` | `org_code: string`, `firm_name: string`, `base_currency: string`, `regulatory_region: string`, `status: string`, `created_at: string`, `updated_at: string` | Root | 21 | 21 |
| 2 | `fee_schedules` | `fee_schedule_id: string`, `schedule_name: string`, `annual_fee_bps: double`, `min_annual_fee: double`, `billing_frequency: string`, `is_active: int32`, `updated_at: string` | Root (per org) | 42 | 63 |
| 3 | `securities` | `security_id: string`, `ticker: string`, `isin: string`, `security_name: string`, `asset_class: string`, `sector: string`, `currency: string`, `reference_price: double`, `is_active: int32`, `updated_at: string` | Root (per org) | 126 | 252 |
| 4 | `advisors` | `advisor_id: string`, `advisor_name: string`, `branch_city: string`, `seniority_level: string`, `status: string`, `hire_date: string`, `updated_at: string` | Belongs to `organisations` | 42 | 105 |
| 5 | `clients` | `client_id: string`, `advisor_id: string`, `client_name: string`, `client_segment: string`, `risk_profile: string`, `country_code: string`, `kyc_status: string`, `onboarded_date: string`, `updated_at: string` | `advisor_id → advisors` | 101 | 269 |
| 6 | `accounts` | `account_id: string`, `client_id: string`, `fee_schedule_id: string`, `account_type: string`, `status: string`, `currency: string`, `cash_balance: double`, `opened_date: string`, `updated_at: string` | `client_id → clients`, `fee_schedule_id → fee_schedules` | 100 | 520 |
| 7 | `portfolios` | `portfolio_id: string`, `account_id: string`, `portfolio_name: string`, `strategy_type: string`, `benchmark_code: string`, `status: string`, `inception_date: string`, `updated_at: string` | `account_id → accounts` | 98 | 518 |
| 8 | `holdings` | `holding_id: string`, `portfolio_id: string`, `security_id: string`, `as_of_date: string`, `quantity: double`, `cost_basis: double`, `market_price: double`, `market_value: double`, `currency: string`, `updated_at: string` | `portfolio_id → portfolios`, `security_id → securities` | 297 | 1,557 |
| 9 | `transactions` | `transaction_id: string`, `account_id: string`, `portfolio_id: string`, `security_id: string`, `transaction_date: string`, `transaction_type: string`, `amount: double`, `currency: string`, `status: string`, `updated_at: string` | `account_id → accounts`, `portfolio_id → portfolios`, nullable `security_id → securities` | 72 | 177 |
| 10 | `trades` | `trade_id: string`, `account_id: string`, `portfolio_id: string`, `security_id: string`, `trade_date: string`, `settlement_date: string`, `side: string`, `quantity: double`, `execution_price: double`, `gross_amount: double`, `commission: double`, `currency: string`, `status: string`, `updated_at: string` | `account_id → accounts`, `portfolio_id → portfolios`, `security_id → securities` | 79 | 223 |
| 11 | `statements` | `statement_id: string`, `account_id: string`, `statement_date: string`, `beginning_value: double`, `net_flows: double`, `ending_value: double`, `accrued_fees: double`, `currency: string`, `updated_at: string` | `account_id → accounts` | 101 | 521 |
| **Total** | **11 Tables** | **All 231 ORC files non-empty** | **13 FK rules × 3 orgs = 39 checks** | **1,079** | **4,226** |

---

## 7. Seeded Edge Cases

1. **Duplicate Business Records**:
   - Same-day exact duplicates on Day 1 (`clients`, `accounts`, `trades`).
   - Cross-day duplicate `transactions` (Day 2 re-ingested on Day 3) and restated `holdings` (Day 1 re-ingested on Day 2 with newer `updated_at`).
   - Repeated daily master snapshots testing Silver no-op hash suppression.
2. **Cross-Organisation Business-Key Collisions**:
   - `CLIENT-COLL-001`, `ACCT-COLL-001`, `PORT-COLL-001`, and `TRD-COLL-001` exist simultaneously in `org_meridian` (`USD`, `US`, `Meridian Sovereign Family Office`, `trust`, `BUY`) and `org_vanguardia` (`EUR`, `DE`, `Vanguardia Alpine Holdings AG`, `corporate`, `SELL`).
3. **Historical Changes (SCD Type 2)**:
   - Attribute changes over time in `clients` (`risk_profile`, `client_segment`), `accounts` (`status`, `cash_balance`), `portfolios` (`strategy_type`), `trades` (`executed → allocated → settled`), `advisors` (`seniority_level`), `fee_schedules` (`annual_fee_bps`), and `securities` (daily `reference_price`).
4. **Data-Quality & Late-Arriving Edge Cases**:
   - **Late-arriving records**: `*-TXN-LATE-001` arrives on `processing_date=2025-01-05` with `transaction_date=2025-01-02`; Day 5 restated statement targets `statement_date=2025-01-02`.
   - **Optional NULLs**: `transactions.security_id` is `NULL` on cash `deposit`/`withdrawal`/`fee` rows; `trades.commission` is `NULL` on ETF trades.
   - **Formatting noise**: Whitespace-padded names/currencies (`"  Meridian Sovereign Family Office  "`, `" usd "`), mixed-case status/country strings.
   - **Designated invalid test records**: 1 malformed `transactions` row per org (3 total) on `2025-01-01` with `transaction_id = ''`, `account_id = ''`, `portfolio_id = ''`, `amount = 0.0` (Bronze preserves raw; Silver filters out).

---

## 8. CLI Commands

```bash
# Generate default (demo) ORC dataset locally and auto-validate
python -m data_generator generate

# Generate smaller fast-test dataset
python -m data_generator generate --profile small --output-dir data/generated_small

# Generate full demonstration dataset explicitly
python -m data_generator generate --profile demo --output-dir data/generated

# Validate an existing local ORC dataset
python -m data_generator validate --input-dir data/generated

# Upload locally generated ORC files to MinIO s3://bronze/source/... and verify remote keys
python -m data_generator upload --input-dir data/generated

# Generate, validate, and upload in one command
python -m data_generator generate-and-upload --profile demo
```

---

## 9. Limitations & Scope Boundaries

- **Single currency per organisation**: Each synthetic firm operates in its base currency (`USD`, `EUR`, `GBP`) without cross-currency FX conversion tables; Gold tables group by `(organisation_id, ..., currency)` to remain currency-safe.
- **Synthetic market price dynamics**: Security price drift is simulated via bounded seeded uniform shocks rather than real market feeds.
- **Batch granularity**: Designed for 7 daily processing batches (`2025-01-01`..`2025-01-07`) rather than intraday tick streaming.
