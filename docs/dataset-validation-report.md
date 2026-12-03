# DATA-1 Independent Synthetic Dataset Validation Report

**Audit Date**: `2026-12-01`  
**Audit Tool**: Standalone independent script [`scripts/independent_dataset_audit.py`](../scripts/independent_dataset_audit.py) (does **not** import or trust `data_generator.validator`)  
**Datasets Audited**:
- Primary (`demo` profile): `data/generated` (`seed=20250101`, 231 ORC files, 4,226 rows)
- Fast Test (`small` profile): `data/generated_small` (`seed=20250101`, 231 ORC files, 1,079 rows)

---

## 1. Executive Summary & Check Matrix

| # | Validation Area | Status (`demo`) | Status (`small`) | Key Finding |
| --- | --- | :---: | :---: | --- |
| 1 | Table Coverage (≥ 10 tables) | **PASS** | **PASS** | All **11** required wealth-management tables present; 0 missing |
| 2 | Organisation Coverage (3 orgs & tenant purity) | **PASS** | **PASS** | Exactly **3** fake organisations; 0 cross-org ID prefix leaks; 0 currency mismatches |
| 3 | Date Coverage (7 dates & temporal bounds) | **PASS** | **PASS** | Exactly **7** processing dates (`2025-01-01`..`2025-01-07`); 0 future timestamps or future event dates |
| 4 | ORC Binary Format & Readability | **PASS** | **PASS** | All **231/231** files verified with binary `b"ORC"` header, `pyarrow.orc.ORCFile`, 0 empty files, 0 schema drifts |
| 5 | Partition Path & Payload Purity | **PASS** | **PASS** | 231/231 paths match `source/<table>/organisation_id=<org>/processing_date=<date>/data.orc`; 0 partition columns leaked into ORC payloads |
| 6 | Relational Integrity & Math Consistency | **PASS** | **PASS** | **39/39** tenant-scoped FK checks passed (0 orphans); 0 portfolio-to-account mismatches; 0 holdings/trade math errors |
| 7 | Duplicate Business Records | **PASS** | **PASS** | 7 same-day exact duplicate records + cross-day duplicate transactions/holdings/master snapshots verified |
| 8 | Cross-Organisation Collision Scenario | **PASS** | **PASS** | Exactly **4** deliberate colliding keys (`CLIENT`, `ACCT`, `PORT`, `TRD-COLL-001`) across `org_meridian` & `org_vanguardia`; 0 unintended collisions |
| 9 | Change History (SCD Type 2) Coverage | **PASS** | **PASS** | Attribute transitions verified across all **7** mutable entities (`clients`, `accounts`, `portfolios`, `trades`, `advisors`, `fee_schedules`, `securities`) |
| 10 | Generator Reproducibility (`seed=20250101`) | **PASS** | **PASS** | **231/231** files matched with **0 content mismatches** and **0 raw byte mismatches** upon fresh regeneration |
| 11 | Data-Quality & Temporal Edge-Case Warnings | **WARNING** | **WARNING** | Expected intentional Bronze edge cases observed (3 blank-key transaction rows + 105 `event_date < processing_date` settlement/restated/late records) |

**Overall Verdict**: **PASS** (0 `FAIL`, 2 documented `WARNING` observations for intentional Bronze edge cases).

---

## 2. Record Counts (`demo` vs. `small`)

### By Table
| Table | Rows (`demo`) | Rows (`small`) | ORC Files | Empty Files |
| --- | ---: | ---: | ---: | ---: |
| `organisations` | 21 | 21 | 21 | 0 |
| `fee_schedules` | 63 | 42 | 21 | 0 |
| `securities` | 252 | 126 | 21 | 0 |
| `advisors` | 105 | 42 | 21 | 0 |
| `clients` | 269 | 101 | 21 | 0 |
| `accounts` | 520 | 100 | 21 | 0 |
| `portfolios` | 518 | 98 | 21 | 0 |
| `holdings` | 1,557 | 297 | 21 | 0 |
| `transactions` | 177 | 72 | 21 | 0 |
| `trades` | 223 | 79 | 21 | 0 |
| `statements` | 521 | 101 | 21 | 0 |
| **Total** | **4,226** | **1,079** | **231** | **0** |

### By Organisation (`demo`)
| `organisation_id` | Expected Currency | Expected Prefix | Total Rows | Prefix Leaks | Currency Mismatches | Status |
| --- | :---: | :---: | ---: | ---: | ---: | :---: |
| `org_meridian` | `USD` | `MER` | 1,427 | 0 | 0 | **PASS** |
| `org_vanguardia` | `EUR` | `VAN` | 1,426 | 0 | 0 | **PASS** |
| `org_solstice` | `GBP` | `SOL` | 1,373 | 0 | 0 | **PASS** |

### By Processing Date (`demo`)
| `processing_date` | Total Rows | Future `updated_at` | Future Event Dates | Status |
| --- | ---: | ---: | ---: | :---: |
| `2025-01-01` | 599 | 0 | 0 | **PASS** |
| `2025-01-02` | 591 | 0 | 0 | **PASS** |
| `2025-01-03` | 610 | 0 | 0 | **PASS** |
| `2025-01-04` | 605 | 0 | 0 | **PASS** |
| `2025-01-05` | 611 | 0 | 0 | **PASS** |
| `2025-01-06` | 605 | 0 | 0 | **PASS** |
| `2025-01-07` | 605 | 0 | 0 | **PASS** |

---

## 3. Independently Observed ORC Schemas

Every one of the 21 partition files per table was verified to share an identical PyArrow ORC schema with **zero** embedded `organisation_id` or `processing_date` columns:

| Table | Verified PyArrow ORC Columns & Types |
| --- | --- |
| `organisations` | `org_code: string`, `firm_name: string`, `base_currency: string`, `regulatory_region: string`, `status: string`, `created_at: string`, `updated_at: string` |
| `fee_schedules` | `fee_schedule_id: string`, `schedule_name: string`, `annual_fee_bps: double`, `min_annual_fee: double`, `billing_frequency: string`, `is_active: int32`, `updated_at: string` |
| `securities` | `security_id: string`, `ticker: string`, `isin: string`, `security_name: string`, `asset_class: string`, `sector: string`, `currency: string`, `reference_price: double`, `is_active: int32`, `updated_at: string` |
| `advisors` | `advisor_id: string`, `advisor_name: string`, `branch_city: string`, `seniority_level: string`, `status: string`, `hire_date: string`, `updated_at: string` |
| `clients` | `client_id: string`, `advisor_id: string`, `client_name: string`, `client_segment: string`, `risk_profile: string`, `country_code: string`, `kyc_status: string`, `onboarded_date: string`, `updated_at: string` |
| `accounts` | `account_id: string`, `client_id: string`, `fee_schedule_id: string`, `account_type: string`, `status: string`, `currency: string`, `cash_balance: double`, `opened_date: string`, `updated_at: string` |
| `portfolios` | `portfolio_id: string`, `account_id: string`, `portfolio_name: string`, `strategy_type: string`, `benchmark_code: string`, `status: string`, `inception_date: string`, `updated_at: string` |
| `holdings` | `holding_id: string`, `portfolio_id: string`, `security_id: string`, `as_of_date: string`, `quantity: double`, `cost_basis: double`, `market_price: double`, `market_value: double`, `currency: string`, `updated_at: string` |
| `transactions` | `transaction_id: string`, `account_id: string`, `portfolio_id: string`, `security_id: string`, `transaction_date: string`, `transaction_type: string`, `amount: double`, `currency: string`, `status: string`, `updated_at: string` |
| `trades` | `trade_id: string`, `account_id: string`, `portfolio_id: string`, `security_id: string`, `trade_date: string`, `settlement_date: string`, `side: string`, `quantity: double`, `execution_price: double`, `gross_amount: double`, `commission: double`, `currency: string`, `status: string`, `updated_at: string` |
| `statements` | `statement_id: string`, `account_id: string`, `statement_date: string`, `beginning_value: double`, `net_flows: double`, `ending_value: double`, `accrued_fees: double`, `currency: string`, `updated_at: string` |

---

## 4. Partition & Relationship Validation

- **Partition Format (`PASS`)**: All 231 files strictly match `source/<table>/organisation_id=<org>/processing_date=<YYYY-MM-DD>/data.orc`.
- **No Non-ORC Files (`PASS`)**: 0 CSV, JSON, or non-ORC files present under `data/generated`.
- **Foreign Keys (`PASS` — 39/39 checks, 0 orphans)**: Verified 13 tenant-scoped FK edges (`clients→advisors`, `accounts→clients`, `accounts→fee_schedules`, `portfolios→accounts`, `holdings→portfolios`, `holdings→securities`, `transactions→accounts`, `transactions→portfolios`, nullable `transactions→securities`, `trades→accounts`, `trades→portfolios`, `trades→securities`, `statements→accounts`) independently per organisation.
- **Cross-Entity Consistency (`PASS`)**: Verified 100% of valid `transactions` and `trades` carry an `account_id` matching the parent `portfolios.account_id` within the same organisation (0 mismatches).
- **Financial Math (`PASS`)**: Verified `abs(round(quantity * market_price, 2) - market_value) <= 0.02` on all 1,557 holdings, `abs(round(quantity * execution_price, 2) - gross_amount) <= 0.02` and `settlement_date >= trade_date` on all 223 trades, and `cash_balance >= 0` on all 520 account snapshots.

---

## 5. Edge-Case Validation

### A. Intentional Duplicates (`PASS`)
- **Same-day exact duplicates (7 keys on `2025-01-01`)**:
  - `accounts`: `ACCT-COLL-001` (`org_meridian`, `org_vanguardia` — count 2 each)
  - `clients`: `CLIENT-COLL-001` (`org_meridian`, `org_vanguardia`), `SOL-CLI-001` (`org_solstice`) — count 2 each
  - `trades`: `TRD-COLL-001` (`org_meridian`, `org_vanguardia` — count 2 each)
- **Cross-day exact duplicate payloads**:
  - `transactions`: 3 keys (1 per org — Day 2 transaction re-ingested verbatim on Day 3)
  - `holdings`: 3 restated keys (1 per org — Day 1 position restated on Day 2 with newer `updated_at`)
  - `statements`: 3 restated keys (1 per org — Day 2 statement restated on Day 5 with updated `accrued_fees`)
  - Daily master snapshots (`clients`: 38 keys, `accounts`: 74 keys) test Silver SCD2 no-op hash suppression.

### B. Cross-Organisation Business-Key Collisions (`PASS`)
Full-dataset scan across all 11 tables confirmed **exactly 4** colliding business keys (zero accidental collisions):

| Table | Business Key | Organisations | `org_meridian` Snapshot | `org_vanguardia` Snapshot | Expected Silver Behavior |
| --- | --- | --- | --- | --- | --- |
| `clients` | `CLIENT-COLL-001` | `org_meridian`, `org_vanguardia` | `"  Meridian Sovereign Family Office  "`, `uhnw`, `balanced→growth` | `"  Vanguardia Alpine Holdings AG  "`, `institutional`, `conservative→balanced` | Deduplicate by `(organisation_id, client_id)` → 2 distinct current rows & 2 SCD2 history versions per org |
| `accounts` | `ACCT-COLL-001` | `org_meridian`, `org_vanguardia` | `trust`, `USD`, `MER-FEE-01`, `250000→310000` | `corporate`, `EUR`, `VAN-FEE-01`, `75000→92500` | Deduplicate by `(organisation_id, account_id)` → 2 distinct current accounts |
| `portfolios` | `PORT-COLL-001` | `org_meridian`, `org_vanguardia` | `"Meridian Core US Equity"`, `SP500`, `core_equity→global_macro` | `"Vanguardia Euro Fixed Income"`, `EUR_AGG`, `income_fixed→balanced_60_40` | Deduplicate by `(organisation_id, portfolio_id)` → 2 distinct portfolios |
| `trades` | `TRD-COLL-001` | `org_meridian`, `org_vanguardia` | `BUY`, `MER-SEC-001`, `executed→allocated→settled` | `SELL`, `VAN-SEC-001`, `executed→settled` | Deduplicate by `(organisation_id, trade_id)` → 2 distinct trade timelines |

### C. Historical Changes (`PASS`)
Confirmed attribute state transitions across processing dates in all 7 mutable tables (`demo` profile):
- `fee_schedules`: 3 schedules (`annual_fee_bps`: `75.0 → 65.0` on `2025-01-04`)
- `securities`: 33 non-cash securities (daily `reference_price` updates across all 7 dates)
- `advisors`: 3 advisors (`seniority_level`: `associate → managing_director` on `2025-01-04`)
- `clients`: 5 clients (`CLIENT-COLL-001` `risk_profile` on `2025-01-04`; `*-CLI-001` `client_segment` `affluent → hnw` on `2025-01-03` → `uhnw` on `2025-01-06`)
- `accounts`: 5 accounts (`ACCT-COLL-001` `cash_balance` on `2025-01-04`; 3 accounts `status` `open → restricted` on `2025-01-03` → `open` on `2025-01-05`)
- `portfolios`: 2 portfolios (`PORT-COLL-001` `strategy_type` on `2025-01-04`)
- `trades`: 92 trades (`status` `executed → allocated/settled` across Days 2–7)

### D. Optional NULLs & Malformed Records
- **Optional NULLs**: `transactions.security_id` has `82` NULLs (pure cash `deposit`/`withdrawal`/`fee` events); `trades.commission` has `32` NULLs (zero-commission ETF trades).
- **Malformed Test Rows (`WARNING` — Intentional)**: `3` blank-key rows in `transactions` (1 per org on `2025-01-01`, `transaction_id=''`) retained raw in Bronze for Silver filter verification.

---

## 6. Reproducibility Verification (`PASS`)

Regenerated both `demo` and `small` profiles independently into clean temporary directories with `--seed 20250101`:
- **`demo`**: `231 / 231` ORC files matched with **0 canonical content mismatches** and **0 raw byte-for-byte mismatches**.
- **`small`**: `231 / 231` ORC files matched with **0 canonical content mismatches** and **0 raw byte-for-byte mismatches**.

---

## 7. Failures & Warnings

### Failures (`FAIL`)
- **None (`0` failures)**. No generator bug or mandatory compliance violation was found.

### Warnings (`WARNING`)
1. **Intentional Malformed Bronze Rows (`WARNING`)**: 3 blank-key rows (`transaction_id = ""`, `account_id = ""`, `portfolio_id = ""`) exist in `source/transactions/.../processing_date=2025-01-01/data.orc` (1 per org). **Action**: Preserve untouched in Bronze; exclude in Silver via `filters: ["transaction_id != ''", "account_id != ''"]`.
2. **Intentional Temporal Offset Records (`WARNING`)**: 105 rows across `trades` (T+2 settlements), `holdings` (3 restated Day-1 positions on Day 2), `statements` (3 restated Day-2 statements on Day 5), and `transactions` (3 late-arriving Day-2 dividends on Day 5 + 3 Day-2 duplicates on Day 3) have `event_date < processing_date`. **Action**: Expected behavior supporting late-arriving and restatement handling in Silver.
