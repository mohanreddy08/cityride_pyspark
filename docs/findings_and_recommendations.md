# Findings and Recommendations — CITYRIDE

> **Important Scope Label:** **Synthetic-data demonstration only (not official NYC TLC data).**
> No official NYC TLC Yellow Taxi Parquet file has been processed yet. All counts and metrics below are computed verbatim from the actual Spark pipeline outputs saved in [final_run_summary_synthetic_clean.json](file:///d:/cityride_pyspark/output/reports/final_run_summary_synthetic_clean.json) and [final_run_summary_synthetic_quality.json](file:///d:/cityride_pyspark/output/reports/final_run_summary_synthetic_quality.json).

## 1. Run Summary & Reconciliation

| Metric | `synthetic_clean` | `synthetic_quality` |
|---|---:|---:|
| Input file | `data/raw/synthetic_yellow_tripdata_clean.csv` | `data/raw/synthetic_yellow_tripdata_raw_with_quality_issues.csv` |
| Zone lookup | `data/raw/taxi_zone_lookup_synthetic.csv` | `data/raw/taxi_zone_lookup_synthetic.csv` |
| Pipeline duration | `106.03s` | `111.78s` |
| `input_rows` | `10,000` | `10,300` |
| `duplicate_rows_removed` | `0` | `150` |
| `deduplicated_rows` | `10,000` | `10,150` |
| `rejected_rows` (distinct) | `0` | `150` |
| `accepted_rows` | `10,000` | `10,000` |
| `multi_reason_rows` | `0` | `0` |
| Unmatched pickup / drop-off rows | `0 / 0` | `0 / 0` |
| DataFrame analytics checks passed | `true` | `true` |
| SQL vs. DataFrame exact match (4 queries) | `true` | `true` |
| Window rankings restart at 1 per borough | `true` | `true` |
| Bounded CSV vs. Parquet (500 rows) | `66,563` B vs. `29,529` B (`2.25×`) | `66,563` B vs. `29,529` B (`2.25×`) |

Both runs produced identical accepted trip datasets (`10,000` rows), confirming that cleaning removed all injected duplicates and invalid records cleanly without losing valid trips.

### Rejection Reason Breakdown (`synthetic_quality`)
- `dropoff_not_after_pickup`: `25`
- `invalid_fare_amount`: `25`
- `invalid_passenger_count` *(configured project rule `[1, 6]`)*: `25`
- `invalid_trip_distance`: `25`
- `missing_or_invalid_pickup_timestamp`: `25`
- `missing_or_invalid_do_location_id`: `13`
- `missing_or_invalid_pu_location_id`: `12`

## 2. Three Evidence-Based Findings

### Finding 1 — Demand Is Concentrated in Manhattan and the Evening Commute Window
- **Borough concentration:** Manhattan alone generates **`4,117` trips (`41.17%`)**, followed by Brooklyn (`2,421`, `24.21%`) and Queens (`2,002`, `20.02%`). Together, those three boroughs account for **`8,540` trips (`85.40%`)**, while Bronx (`991`, `9.91%`) and Staten Island (`469`, `4.69%`) account for the remaining `14.60%`.
- **Zone concentration:** `Synthetic Manhattan Zone 01` (`1,308` trips) and `Synthetic Manhattan Zone 02` (`1,003` trips) are the top two pickup zones and form the two busiest directional corridors (`Zone 01 → Zone 02`: `154` trips; `Zone 02 → Zone 01`: `140` trips).
- **Time-of-day peak:** Demand peaks sharply in the evening window from **hour `17` (`841` trips)** through **hour `18` (`820`)** and **hour `19` (`741`)**—representing **`2,402` trips (`24.02%`)** in just 3 hours (and `3,126` trips / `31.26%` across hours `16–19`). Overnight trough occurs at hour `4` (`66` trips).
- **Weekday pattern:** Monday (`1,609`), Saturday (`1,600`), and Sunday (`1,565`) show the highest total daily demand, whereas Tuesday (`1,240`) and Friday (`1,268`) are lowest in this synthetic sample.

### Finding 2 — Distance & Duration Are Consistent Across Boroughs, While Average Total Fare and Payment Codes Are Skewed
- Average trip distance stays tight across all five boroughs (`3.48`–`3.50`), and average trip duration ranges narrowly from `22.67` min (Staten Island) to `23.64` min (Queens).
- Despite nearly identical distance and duration, **Manhattan records the highest average total amount (`$23.95`)**—`$2.37` higher than Bronx (`$21.58`) and `$1.87` higher than Queens (`$22.08`), consistent with congestion/CBD surcharge patterns present in the schema.
- **Payment concentration:** `Code 1` accounts for **`7,171` trips (`71.71%`)** and `Code 2` accounts for **`2,297` trips (`22.97%`)**; together they represent **`94.68%`** of accepted trips. *(Labels are intentionally kept as `Code <n>` in synthetic mode pending the matching dictionary.)*

### Finding 3 — Automated Quality Controls Removed 300 Problematic Rows (2.91%) with Full Reconciliation
- Out of `10,300` raw rows in `synthetic_quality`, **`150` exact duplicate rows (`1.46%`)** and **`150` invalid rows (`1.46%`)** were separated into `data/processed/duplicates/` and `data/processed/quarantine/`, leaving exactly **`10,000` accepted rows** (`checks_passed = true`).
- Because NYC TLC trip extracts lack a universal trip primary key, exact full-row deduplication proved effective at removing redundant records while keeping every rejected record traceable with its `rejection_reasons` array.

## 3. Two Actionable Recommendations

1. **Prioritize fleet staging and curb management around peak corridors and evening hours (`16:00–19:59`).**
   Focus operational monitoring on the top-ranked pickup zones in Manhattan (`Zone 01`, `Zone 02`), Brooklyn (`Zone 01`), and Queens (`Zone 01`), plus cross-borough corridors linking Manhattan `Zone 01` with Queens `Zone 01` (`105` trips) and Brooklyn `Zone 01` (`100` trips), where demand is highest. Re-run this exact allocation analysis on official NYC TLC data before making real policy decisions.
2. **Institutionalize automated quarantine gates and official dictionary onboarding before publishing analytics.**
   Keep the non-destructive quarantine + reconciliation pipeline mandatory on every monthly batch so invalid timestamps, negative fares, bad distances, and exact duplicates never silently distort city transport KPIs. Before running in `official` mode, attach the matching monthly TLC data dictionary so `payment_type` codes and optional surcharge columns (`Airport_fee`, `cbd_congestion_fee`) are interpreted accurately.

## 4. Limitations & Honest Caveats
1. **Synthetic data only:** Findings reflect synthetic CSV records and fictional zone names/IDs; they **must not** be presented as real NYC taxi behaviour.
2. **Missing reference docs:** `docs/synthetic_data_dictionary.csv` and `docs/quality_issue_injections.csv` were not present in the workspace, so payment codes in synthetic mode are shown as `Code <n>` and injection-reference comparison is marked `file_not_present`.
3. **No official TLC Parquet run yet:** Official mode (`CITYRIDE_SOURCE_MODE=official`) is implemented and tested with a Parquet fixture, but no official monthly TLC file is stored in `data/raw/` yet.
4. **Windows Hadoop binaries absent:** Native Spark Parquet/CSV writes fail without `HADOOP_HOME`/`winutils.exe`, and Spark directory listing fails without `hadoop.dll` (`NativeIO$Windows.access0`). The pipeline logs explicit warnings and uses streaming PyArrow/Python CSV fallbacks (`df.toLocalIterator()`, never full `.collect()`/`.toPandas()`) plus explicit `.parquet` file reads.
5. **Environment mismatches:** Python `3.13.12` (proposed `3.12`) and `JAVA_HOME` pointing to JDK `17.0.19` while `java` on `PATH` is JDK `21.0.11`. Both executed Spark `4.3.0` cleanly.
6. **No Spark UI screenshot captured:** Screenshots were not generated; see [README.md](file:///d:/cityride_pyspark/README.md) for instructions to inspect the live Spark UI (`http://localhost:4040` or `4041`) during execution.
