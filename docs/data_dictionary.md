# Data Dictionary — CITYRIDE (Starter)

> **Status:** Starter dictionary documenting the exact column headers observed in the included synthetic CSV files during Phase 1 inspection. No row counts, summary statistics, or quality findings have been fabricated or assumed.
>
> **Note:** The companion files `docs/synthetic_data_dictionary.csv` and `docs/quality_issue_injections.csv` referenced in the project brief are not currently present in the workspace. When official NYC TLC Yellow Taxi data is added later, attach/reference the matching official TLC data dictionary for the chosen month/year.

## 1. Trip Records (Synthetic CSV Header Observed)

Observed in:
- `data/raw/synthetic_yellow_tripdata_clean.csv`
- `data/raw/synthetic_yellow_tripdata_raw_with_quality_issues.csv`

| Column Name | Role / Description (to be verified against source spec) | Presence / Notes |
|---|---|---|
| `VendorID` | Taxi technology vendor identifier | Observed in synthetic CSV header |
| `tpep_pickup_datetime` | Trip pickup timestamp | Observed in synthetic CSV header |
| `tpep_dropoff_datetime` | Trip drop-off timestamp | Observed in synthetic CSV header |
| `passenger_count` | Number of passengers reported for the trip | Observed in synthetic CSV header |
| `trip_distance` | Elapsed trip distance | Observed in synthetic CSV header |
| `RatecodeID` | Final rate code in effect at end of trip | Observed in synthetic CSV header |
| `store_and_fwd_flag` | Flag indicating whether trip record was held in vehicle memory | Observed in synthetic CSV header |
| `PULocationID` | Pickup taxi zone ID (joins to lookup `LocationID`) | Observed in synthetic CSV header |
| `DOLocationID` | Drop-off taxi zone ID (joins to lookup `LocationID`) | Observed in synthetic CSV header |
| `payment_type` | Numeric code describing how the passenger paid | Observed in synthetic CSV header |
| `fare_amount` | Time-and-distance fare calculated by the meter | Observed in synthetic CSV header |
| `extra` | Miscellaneous extras and surcharges | Observed in synthetic CSV header |
| `mta_tax` | MTA tax amount | Observed in synthetic CSV header |
| `tip_amount` | Tip amount | Observed in synthetic CSV header |
| `tolls_amount` | Total tolls paid during the trip | Observed in synthetic CSV header |
| `improvement_surcharge` | Improvement surcharge assessed on trips | Observed in synthetic CSV header |
| `total_amount` | Total amount charged to passengers | Observed in synthetic CSV header |
| `congestion_surcharge` | Congestion surcharge amount | Observed in synthetic CSV header; handle safely as optional across TLC eras |
| `Airport_fee` | Airport pickup fee | Observed in synthetic CSV header; casing/presence may vary across TLC files |
| `cbd_congestion_fee` | Central Business District congestion fee | Observed in synthetic CSV header; optional across older TLC files |

Data types, nullability, and valid ranges will be confirmed via PySpark schema inspection and profiling in a later phase.

## 2. Taxi Zone Lookup (`data/raw/taxi_zone_lookup_synthetic.csv`)

Synthetic lookup file with fictional zone names/IDs (not official NYC TLC names/IDs).

| Column Name | Description | Notes |
|---|---|---|
| `LocationID` | Unique taxi zone identifier | Join key for `PULocationID` and `DOLocationID` (uniqueness to be verified before joining) |
| `Borough` | Borough name | Synthetic values in synthetic mode |
| `Zone` | Zone name | Synthetic values in synthetic mode |
| `service_zone` | Service zone classification | Observed in synthetic lookup header |

## 3. Derived & Enriched Columns (Phases 4–5)

### Derived during cleaning (`src/transformations.py`)
| Column Name | Type | Description |
|---|---|---|
| `pickup_date` | `date` | Calendar date extracted from `tpep_pickup_datetime` |
| `pickup_hour` | `int` | Hour of day (`0`–`23`) extracted from `tpep_pickup_datetime` |
| `pickup_day_of_week` | `string` | Full weekday name (`Monday`–`Sunday`) from `tpep_pickup_datetime` |
| `trip_duration_minutes` | `double` | `(unix_timestamp(dropoff) - unix_timestamp(pickup)) / 60`, rounded to 2 decimals |

### Quarantine column (`src/cleaning.py`)
| Column Name | Type | Description |
|---|---|---|
| `rejection_reasons` | `array<string>` | All validation rule labels failed by a quarantined record |

### Enriched zone columns (`src/enrichment.py`)
| Column Name | Source | Notes |
|---|---|---|
| `pickup_borough` | Pickup lookup `Borough` | `NULL` if `PULocationID` has no match in lookup |
| `pickup_zone` | Pickup lookup `Zone` | `NULL` if `PULocationID` has no match in lookup |
| `pickup_service_zone` | Pickup lookup `service_zone` | Added only when `service_zone` exists in lookup CSV |
| `dropoff_borough` | Drop-off lookup `Borough` | `NULL` if `DOLocationID` has no match in lookup |
| `dropoff_zone` | Drop-off lookup `Zone` | `NULL` if `DOLocationID` has no match in lookup |
| `dropoff_service_zone` | Drop-off lookup `service_zone` | Added only when `service_zone` exists in lookup CSV |

## 4. Official NYC TLC Mode (Ready — Awaiting Dataset Placement)

Official source page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
(Both monthly Yellow Taxi Trip Records `.parquet` and Taxi Zone Lookup `.csv` are linked from that page.)

### Current Status
- No official monthly Yellow Taxi `.parquet` file or official `taxi_zone_lookup.csv` has been placed under `data/raw/` yet.
- Pipeline support for `official` mode is implemented and isolated under dedicated `*/official/` output folders so synthetic and official results are never mixed.

### Schema Differences Handled Automatically
| Field / Aspect | Pre-2025 TLC Yellow Taxi | 2025+ TLC Yellow Taxi | How CITYRIDE Handles It |
|---|---|---|---|
| `cbd_congestion_fee` | Absent | Present (introduced Jan 2025) | Optional column; detected via `inspect_optional_columns()` |
| `Airport_fee` / `airport_fee` | Lowercase `airport_fee` in some years | Mixed/capitalized `Airport_fee` | Both casings checked safely without failing |
| `passenger_count` | Often `double` (e.g. `1.0`) | Often `double` or `bigint` | Cast safely to exact whole integer; fractional/null quarantined under project rule `[1, 6]` |
| `tpep_*_datetime` | `timestamp` / `timestamp_ntz` | `timestamp_ntz` | Preserved directly or cast safely via `try_to_timestamp` |
| `payment_type` = `0` | Absent in older docs | `Flex Fare trip` (verify against matching monthly TLC dictionary) | Mapped in `official` mode; confirm against the exact month's dictionary |
| Out-of-month timestamps | Occasionally present | Occasionally present | Optional `--filter-year-month YYYY-MM` CLI flag |

### Placeholders to Fill Once Official Files Are Placed
- **Selected month/year:** _TBD (auto-inferred from `yellow_tripdata_YYYY-MM.parquet`)_
- **Trip Parquet filename:** _TBD_
- **Official TLC dictionary file/URL for selected month:** _TBD_
- **Filter/sample rules used (if any):** _TBD (recorded automatically in `output/reports/official/final_run_summary.json`)_
