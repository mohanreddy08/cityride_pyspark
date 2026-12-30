# Official NYC TLC Findings & Recommendations — Yellow Taxi January 2025

> **Source Dataset:** Official NYC TLC Yellow Taxi Trip Records (`data/raw/yellow_tripdata_2025-01.parquet`) + Official Taxi Zone Lookup (`data/raw/taxi_zone_lookup.csv`, `265` zones).
> **Scope / Filter Rule:** Filtered to `tpep_pickup_datetime` month `== '2025-01'`, reproducible random sample `fraction=0.05`, `seed=42` (`3,475,226` total file rows → `173,505` sampled rows).
> **Isolation:** All outputs are stored exclusively under `*/official/` folders and summarised in [output/reports/official/final_run_summary.json](file:///d:/cityride_pyspark/output/reports/official/final_run_summary.json). Synthetic outputs remain completely separate.

## 1. Schema Verification (2025-01 Official Parquet)
- `20` columns including `cbd_congestion_fee: double` (introduced Jan 2025) and `Airport_fee: double`.
- Timestamps stored as `timestamp_ntz`; `passenger_count`, `RatecodeID`, and `payment_type` stored as `long` (`bigint`).
- Optional column check: `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee` all present (`airport_fee` lowercase absent).
- Zone lookup verified: `265` rows, unique non-null `LocationID`, `0` unmatched pickup/drop-off rows.

## 2. Actual Run Counts & Reconciliation
Runtime (`local[2]`, 4 shuffle partitions): **`189.55s`**

| Metric | Count | Share / Note |
|---|---:|---|
| Full source file rows (`yellow_tripdata_2025-01.parquet`) | `3,475,226` | Before filtering/sampling |
| `input_rows` (filtered `2025-01`, 5% sample `seed=42`) | `173,505` | `100.00%` of sampled batch |
| `duplicate_rows_removed` (exact full-row) | `0` | `0.00%` |
| `deduplicated_rows` | `173,505` | `input - duplicates` |
| `rejected_rows` (distinct rows failing ≥1 rule) | `32,863` | `18.94%` (`6,636` multi-reason rows) |
| `accepted_rows` | `140,642` | `81.06%` |
| Unmatched pickup / drop-off rows | `0 / 0` | All IDs matched lookup (`Unknown`/`N/A` are valid TLC lookup rows) |
| DataFrame analytics checks passed | `true` | All 6 summaries reconcile to `140,642` |
| SQL vs. DataFrame API exact match | `true` | `231` zones, `24` hours, `7,815` routes, `4` payment types (`exceptAll = 0`) |
| Window rank restart check | `true` | Ranks restart at `1` across all 8 borough categories |
| CSV vs. Parquet (same 500 cleaned rows) | `67,335` B vs. `25,829` B | **`2.61×`** smaller in Parquet |

### Rejection Reasons (Non-Exclusive; `6,636` Multi-Reason Rows)
- `invalid_passenger_count` *(project rule: integer in `[1, 6]`)*: **`28,200`**
- `invalid_fare_amount` (`< 0` or null): **`7,216`**
- `invalid_trip_distance` (`<= 0` or null): **`4,483`**
- `dropoff_not_after_pickup`: **`90`**

> **Important analytical observation:** Notice `payment_type = 0` (`Flex Fare trip`) does not appear in the accepted `payment_type_summary`, because real TLC records with `payment_type = 0` commonly have `NULL` `passenger_count` and were quarantined under the project's `[1, 6]` passenger rule. Always inspect quarantine alongside accepted summaries when analyzing real TLC data.

## 3. Three Evidence-Based Findings

### Finding 1 — Manhattan Dominates Trip Volume (`89.89%`), While Queens Carries Airport-Driven Long-Haul Fares
- **Manhattan** accounts for **`126,423` accepted trips (`89.89%`)** with short, frequent rides (avg **`2.21` mi**, **`13.07` min**, **`$22.84`**).
- **Queens** accounts for **`12,275` trips (`8.73%`)**, led by **JFK Airport (`6,757` trips, #3 overall pickup zone)**, with dramatically longer trips and higher fares: avg **`12.74` mi**, **`33.92` min**, and **`$73.39`** total amount (`3.21×` Manhattan's average total amount).
- Top pickup corridors cluster tightly inside Manhattan's Upper East Side and Midtown (`Upper East Side South → Upper East Side North`: **`1,177` trips**; reverse: **`963` trips**; `Upper East Side North → Upper East Side North`: **`811` trips**).

### Finding 2 — Commute Demand Peaks at 17:00–18:59 on Mid-to-Late Weekdays
- **Hourly peak:** Hour **`17` (`10,346` trips)** and Hour **`18` (`10,346` trips)** tied for the highest volume — **`20,692` trips (`14.71%`)** in just 2 hours, compared to an overnight trough at Hour **`4` (`631` trips)**.
- **Weekday peak:** **Thursday (`25,235`)**, **Friday (`23,791`)**, and **Wednesday (`23,403`)** led daily demand, while **Monday (`15,075`)** and **Sunday (`15,395`)** were lowest in this January 2025 sample.

### Finding 3 — Credit Card Dominates Accepted Trips (`85.12%`), and Real-World Data Quality Requires Explicit Rule Transparency
- Among accepted trips, **Credit card (`1`)** represents **`119,718` trips (`85.12%`)**, **Cash (`2`)** represents **`18,474` (`13.14%`)**, **Dispute (`4`)** represents **`1,846` (`1.31%`)**, and **No charge (`3`)** represents **`604` (`0.43%`)**.
- Unlike the synthetic clean CSV (`0%` rejected), the real TLC sample had **`32,863` quarantined rows (`18.94%`)**, dominated by `invalid_passenger_count` (`28,200` occurrences — largely `NULL` or `0` passenger counts), plus `7,216` negative/invalid fares and `4,483` zero/negative distances.

## 4. Two Recommendations
1. **Treat `passenger_count` as an optional analysis filter rather than a hard drop rule for revenue/demand reporting.**
   Because `28,200` real 2025-01 trips (`16.25%` of the sample) failed the `[1, 6]` passenger rule, maintain two reporting views: (a) a strict validated dataset (`accepted_rows = 140,642`) for passenger-dependent metrics, and (b) a Flex-Fare-inclusive demand view using valid timestamps, positive distance, and non-negative fares.
2. **Differentiate urban core staging (Manhattan) from airport queue management (Queens / JFK).**
   Because Manhattan rides average `2.21` mi (`13.07` min) and peak sharply at `17:00–18:59` Thu–Fri, while Queens trips average `12.74` mi (`33.92` min, `$73.39`), operational teams should manage them with distinct fleet-turnaround and staging KPIs.

## 5. Limitations
1. **Sampled, not full month:** Results reflect a reproducible **5% random sample (`seed=42`)** of January 2025 (`173,505` of `3,475,226` rows), not the full monthly census.
2. **Single-month snapshot:** January 2025 reflects winter weather and the first month of NYC's CBD congestion fee; seasonality cannot be inferred from one month.
3. **Configurable passenger rule excludes Flex Fare rows:** Under `[1, 6]`, `NULL`/`0` `passenger_count` records (including many `payment_type=0` trips) were quarantined.
4. **Windows Hadoop binaries absent:** Streaming PyArrow/CSV fallbacks and explicit `.parquet` file reads were used transparently due to unset `HADOOP_HOME`/`winutils.exe`.
5. **Reference PDF not stored locally:** Payment code descriptions should be double-checked against NYC TLC's official January 2025 Yellow Trips Data Dictionary PDF.
