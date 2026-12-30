# Business Questions — CITYRIDE

Each analytical question maps to a planned curated output folder and PySpark technique. No results or findings are recorded here yet; actual values will be computed once the pipeline runs on real input files.

| # | Business Question | Curated Output | Primary PySpark Approach | Actual Result Summary (`synthetic_quality`, 10,000 accepted trips) |
|---|---|---|---|---|
| 1 | Which pickup boroughs and zones generate the most trips? | `data/curated/pickup_zone_demand/` | DataFrame `groupBy` + `count` + ordering (and Spark SQL view) | Manhattan leads (`4,117` trips, `41.17%`); top zone: `Synthetic Manhattan Zone 01` (`1,308` trips). |
| 2 | Which pickup hours and weekdays have the highest demand? | `data/curated/hourly_demand/`, `data/curated/weekday_demand/` | Derived timestamp columns (`hour`, weekday) + `groupBy` aggregations | Peak hours: `17` (`841`), `18` (`820`), `19` (`741`). Peak weekdays: Monday (`1,609`), Saturday (`1,600`), Sunday (`1,565`). |
| 3 | What are the most frequent pickup-to-drop-off zone pairs? | `data/curated/popular_routes/` | DataFrame `groupBy` on pickup & drop-off zone identifiers/names | Top route: `Manhattan Zone 01 → Manhattan Zone 02` (`154` trips), followed by `Zone 02 → Zone 01` (`140` trips). |
| 4 | What are average trip distance, duration and total fare by pickup borough? | `data/curated/borough_metrics/` | DataFrame aggregation (`avg`, `count`) and Spark SQL equivalent | Avg distance `3.48–3.50`, duration `22.67–23.64` min; highest avg total amount in Manhattan (`$23.95`), lowest in Bronx (`$21.58`). |
| 5 | How do payment types differ by trip count and percentage? | `data/curated/payment_type_summary/` | Aggregation + percentage share calculation (DataFrame & SQL subquery) | `Code 1`: `7,171` (`71.71%`); `Code 2`: `2,297` (`22.97%`); remaining codes `3–6`: `532` (`5.32%`). |
| 6 | Which pickup zones rank highest within each borough by trip volume? | `data/curated/zone_rankings/` | Window function (`partitionBy` pickup borough, `orderBy` trip volume desc) | Ranks restart at `1` in all 5 boroughs; Zone `01` ranks `#1` in every borough (`1,308` Manhattan, `789` Brooklyn, `640` Queens, `320` Bronx, `163` Staten Island). |
| 7 | What data-quality issues occur in the source records? | `data/processed/quarantine/`, `data/processed/duplicates/` | Explicit validation rules, exact deduplication, rejection-reason summary | `150` exact duplicates + `150` rejected rows (`25` each for pickup timestamp, drop-off ≤ pickup, distance, passenger count, fare; `13` DO ID, `12` PU ID). |

## Status
- Complete on **synthetic data only** (not official NYC TLC data). See [findings_and_recommendations.md](findings_and_recommendations.md) for evidence, recommendations, and limitations.
