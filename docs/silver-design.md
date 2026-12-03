# DATA-1 Silver Layer Design

## 1. Silver Design Goals

The Silver layer transforms raw, immutable Bronze ORC views into clean, strongly typed, relationally normalized, deduplicated, and tenant-isolated ClickHouse tables driven exclusively by YAML configurations (`configs/silver/*.yaml`).

---

## 2. Organisation-Aware Business Keys & Deduplication Strategy

### Core Principle
No business key is globally unique across tenants. Every Silver deduplication window, primary/sorting key, and foreign-key join **MUST** include `organisation_id` as the leading key:

$$\text{Scoped Key} = (\texttt{organisation\_id},\; \text{business\_key}_1, \dots, \text{business\_key}_k)$$

### Two Deduplication Granularities
1. **Entity / Master & Lifecycle Tables (`scd2_and_current`)** — `organisations`, `advisors`, `clients`, `accounts`, `portfolios`, `securities`, `fee_schedules`, `trades`:
   - **Stage A (Snapshot Dedup)**: Collapses duplicate vendor records arriving for the same `(organisation_id, <business_key>, processing_date)` or `(organisation_id, <business_key>, updated_at)` keeping one logical row per business key, organisation, and processing day:
     ```sql
     row_number() OVER (
         PARTITION BY organisation_id, <business_key>, processing_date
         ORDER BY updated_at DESC
     ) = 1
     ```
   - **Stage B (Change Detection & SCD Type 2)**: Orders daily snapshots chronologically per `(organisation_id, <business_key>)` and suppresses consecutive identical payloads using a SHA-256 `record_hash` over `tracked_attributes` (`lagInFrame(record_hash, 1, '') != record_hash`).
2. **Daily Position Snapshots & Ledger Events (`dedup_current`)** — `holdings`, `transactions`, `statements`:
   - For `holdings`, the business key `(organisation_id, portfolio_id, security_id, as_of_date)` guarantees **exactly one logical position row per portfolio, security, organisation, and valuation day**, retaining the latest `updated_at` / `processing_date`.
   - For `transactions` and `statements`, `row_number() OVER (PARTITION BY organisation_id, <business_key> ORDER BY updated_at DESC, processing_date DESC) = 1` produces an idempotent deduplicated ledger.

---

## 3. Change History (SCD Type 2) & Current Record State Strategy

Mutable entities produce two synchronized tables in `silver`:

| Table Pattern | ClickHouse Engine | `ORDER BY` | Purpose |
| --- | --- | --- | --- |
| `silver.<table>_history` | `MergeTree()` | `(organisation_id, <business_key>, version_num)` | Complete audit timeline with `record_hash`, `version_num`, `valid_from`, `valid_to` (`2099-12-31 23:59:59` when active), `is_current` (`1`/`0`). |
| `silver.<table>_current` | `ReplacingMergeTree(updated_at)` | `(organisation_id, <business_key>)` | Active latest state (`WHERE is_current = 1`) optimized for Gold analytical joins and point lookups. |

### Why `2099-12-31 23:59:59` for Open-Ended `valid_to`?
ClickHouse 32-bit `DateTime` supports up to `2106-02-07 06:28:15`. Using `toDateTime('2099-12-31 23:59:59')` stays cleanly within standard `DateTime` without overflow or Nullable comparison overhead.

---

## 4. Parent-Child Joins & Referential Integrity

The Silver config loader (`src/config_engine/loader.py`) topologically sorts all 11 YAML configs from declared `parent_relationships` so parents always materialize before children:

1. **Tier 0 (Roots)**: `organisations`, `fee_schedules`, `securities`, `advisors`
2. **Tier 1**: `clients` (`advisor_id → advisors`)
3. **Tier 2**: `accounts` (`client_id → clients`, `fee_schedule_id → fee_schedules`)
4. **Tier 3**: `portfolios` (`account_id → accounts`), `statements` (`account_id → accounts`)
5. **Tier 4**: `holdings` (`portfolio_id → portfolios`, `security_id → securities`), `transactions` (`portfolio_id → portfolios`), `trades` (`portfolio_id → portfolios`, `security_id → securities`)

After loading each child table, the Silver engine executes a **tenant-scoped anti-join check**:
```sql
SELECT count()
FROM silver.<child>_current AS c
LEFT ANTI JOIN silver.<parent>_current AS p
  ON c.organisation_id = p.organisation_id
 AND c.<local_key> = p.<parent_key>
```
Any non-zero orphan count fails the Silver task when `strict_fk=True`, proving both relational integrity and tenant boundary alignment.

---

## 5. Data Type Normalization & Invalid Data Handling

| Raw Vendor Issue (Preserved in Bronze) | Silver YAML Transformation | Result in Silver |
| --- | --- | --- |
| Leading/trailing spaces (`"  Meridian Client  "`, `" usd "`) | `trim(...)`, `upper(trim(...))` | Clean normalized strings & ISO codes (`USD`, `EUR`, `GBP`) |
| Mixed-case enums (`"Active"`, `"HNW"`, `"buy"`) | `lower(trim(...))` or `upper(trim(...))` | Canonical controlled vocabulary |
| String dates/timestamps (`"2025-01-01 09:00:00"`) | `toDate(...)`, `parseDateTimeBestEffort(...)` | Native ClickHouse `Date` / `DateTime` |
| IEEE `Float64` currency values | `toDecimal64(ifNull(val, 0), 2)` / `Decimal64(4)` | Exact fixed-point financial precision |
| Optional NULL fields (`commission`, `security_id` on cash deposit) | `ifNull(commission, 0)` / `nullIf(trim(ifNull(security_id, '')), '')` | Explicit numeric zeros or clean `Nullable(String)` |
| Malformed blank business-key rows (`transaction_id = ''`, negative `quantity` on holdings) | `filters: ["transaction_id != ''", "portfolio_id != ''"]` | Preserved raw in Bronze; excluded from Silver & Gold |

---

## 6. Deliberate Cross-Organisation Business-Key Collision Scenario

To prove multi-tenant isolation beyond theoretical design, the synthetic generator deterministically seeds **identical business keys** in both `org_meridian` and `org_vanguardia`:

| Entity | Colliding Key | `org_meridian` Record | `org_vanguardia` Record |
| --- | --- | --- | --- |
| `clients` | `CLIENT-COLL-001` | `"Meridian Sovereign Family Office"`, segment `uhnw`, risk `growth` (Day 1: `balanced` → Day 4: `growth` → Day 5 no-op duplicate), `US` | `"Vanguardia Alpine Holdings AG"`, segment `institutional`, risk `conservative` (Day 1: `conservative` → Day 4: `balanced` → Day 5 no-op duplicate), `DE` |
| `accounts` | `ACCT-COLL-001` | `trust`, `USD`, cash `250000.00` | `corporate`, `EUR`, cash `75000.00` |
| `portfolios` | `PORT-COLL-001` | `"Meridian Core US Equity"`, benchmark `SP500` | `"Vanguardia Euro Fixed Income"`, benchmark `EUR_AGG` |
| `trades` | `TRD-COLL-001` | `BUY`, `USD`, transitions `executed → allocated → settled` | `SELL`, `EUR`, transitions `executed → settled` |

### Proof Criteria (Automated in `tests/integration/test_tenant_isolation.py`)
1. `SELECT count() FROM silver.clients_current WHERE client_id = 'CLIENT-COLL-001'` **equals 2** (`org_meridian` and `org_vanguardia`), never 1.
2. Each organisation has **exactly 2** SCD2 history versions in `silver.clients_history` (Day 1 and Day 4; Day 5 identical re-delivery does **not** create a 3rd version).
3. `org_meridian`'s `ACCT-COLL-001` joins **only** to `org_meridian`'s `CLIENT-COLL-001` and `PORT-COLL-001`; zero cross-tenant attribute bleed occurs in Silver or Gold.
