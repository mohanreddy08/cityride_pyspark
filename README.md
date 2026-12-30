# CITYRIDE — Urban Taxi Trip Analytics with PySpark

A local, reproducible batch data engineering pipeline built with Python, PySpark, Spark SQL, DataFrames, window functions, and RDD fundamentals.

> **Current status:** All 10 phases complete (synthetic-data demonstration only; official NYC TLC Parquet run pending user dataset placement).

## Problem Statement

A city transport team needs reliable visibility into urban taxi demand, popular pickup-to-drop-off routes, trip distance and duration, fare patterns, payment behaviour, and source data quality. CITYRIDE ingests immutable taxi trip data, validates and cleans records (preserving exact duplicates and rejected rows with reasons), enriches trips with zone descriptions via safe left joins, answers seven business questions using DataFrames, Spark SQL, and window functions, and publishes curated Parquet, CSV, JSON, and report outputs.

## Scope & Design Constraints
- Local-laptop PySpark batch pipeline (`local[2]` default, configurable). No web app, REST API, database, cloud services, Kafka, HDFS, or multi-node cluster.
- Raw files in `data/raw/` are never modified or overwritten.
- Project-relative paths via `pathlib` (no hard-coded user paths).
- Bounded previews (`.show(20, truncate=False)`) and Spark aggregations—never `.collect()` or `.toPandas()` on full trip datasets.
- Optional TLC columns handled safely across years/schemas.

## Prerequisites & Detected Environment

| Component | Proposed Baseline | Detected on Machine | Notes |
|---|---|---|---|
| OS | Windows | `Windows-11-10.0.26300-SP0` | Local execution |
| Python | 3.12 | `3.13.12` | Works cleanly with PySpark `4.3.0` |
| Java (`java -version`) | JDK 21 | `21.0.11` LTS | Matches baseline on `PATH` |
| `JAVA_HOME` | JDK 21 | `C:\Program Files\Java\jdk-17.0.19` | Mismatch vs `PATH` JDK 21; Spark `4.3.0` runs cleanly on JDK 17 |
| PySpark / Py4J | `4.3.0` | `4.3.0` / `0.10.9.9` | Installed in `.venv` |
| `pytest` | Test runner | `9.1.1` | Installed in `.venv` |
| `pyarrow` | Optional Parquet fixture/fallback | `27.0.0` (in `.venv`) | Used for streaming Parquet fallback on Windows without `winutils.exe` |

## Clean Setup & Full Run (Windows PowerShell)

Run all commands from the project root:

```powershell
# 1. Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# If PowerShell blocks script activation (current session only):
# Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

# 2. Install dependencies
python -m pip install --upgrade pip
pip install -r requirements.txt
pip install pyarrow   # Required on Windows for streaming Parquet fallback without winutils.exe

# 3. Verify environment and Spark startup
python -m src.spark_session

# 4. Run the full end-to-end pipeline (single SparkSession)
python -m src.main --mode synthetic_clean --sample-rows 500
python -m src.main --mode synthetic_quality --sample-rows 500

# 5. Run the complete automated test suite
python -m pytest -v tests/
```

## Source Mode Selection

Switch datasets with `--mode` or environment variables—no code changes required:

| Mode | Trip Input (`data/raw/`) | Format | Zone Lookup (`data/raw/`) |
|---|---|---|---|
| `synthetic_clean` | `synthetic_yellow_tripdata_clean.csv` | CSV | `taxi_zone_lookup_synthetic.csv` |
| `synthetic_quality` | `synthetic_yellow_tripdata_raw_with_quality_issues.csv` | CSV | `taxi_zone_lookup_synthetic.csv` |
| `official` | `CITYRIDE_OFFICIAL_TRIP_FILE` (default `yellow_tripdata_2025-01.parquet`) | Parquet | `CITYRIDE_OFFICIAL_ZONE_FILE` (default `taxi_zone_lookup.csv`) |

Optional environment overrides: `CITYRIDE_SOURCE_MODE`, `CITYRIDE_SPARK_MASTER`, `CITYRIDE_SHUFFLE_PARTITIONS`, `CITYRIDE_PREVIEW_LIMIT`, `CITYRIDE_SPARK_UI_PORT`, `CITYRIDE_MIN_PASSENGERS`, `CITYRIDE_MAX_PASSENGERS`, `CITYRIDE_OFFICIAL_TRIP_FILE`, `CITYRIDE_OFFICIAL_ZONE_FILE`.

### Official NYC TLC Dataset Placement & Runbook
Official source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

1. Download **one month** of Yellow Taxi Trip Records (e.g., `yellow_tripdata_2025-01.parquet`) and the official **Taxi Zone Lookup** (`taxi_zone_lookup.csv`) into `data/raw/`. Keep the synthetic CSVs unchanged.
2. Save or review the matching TLC data dictionary for that exact month/year under `docs/` (for example to verify `cbd_congestion_fee`, `Airport_fee`/`airport_fee`, and `payment_type` codes such as `0 = Flex Fare trip`).
3. Uncomment the large-file rules in [.gitignore](.gitignore) if committing to Git.
4. **Inspect the actual Parquet schema first** (no cleaning or writing):
   ```powershell
   python -m src.ingestion --mode official --trip-file yellow_tripdata_2025-01.parquet --zone-file taxi_zone_lookup.csv
   ```
5. **Run the pipeline in isolated `official/` folders** (synthetic outputs are never mixed or overwritten). If a full month is too large for your laptop, pass reproducible sampling/filtering flags:
   ```powershell
   # Reproducible 5% sample of January 2025 (with stray out-of-month timestamps filtered out)
   python -m src.main --mode official `
     --trip-file yellow_tripdata_2025-01.parquet `
     --zone-file taxi_zone_lookup.csv `
     --filter-year-month 2025-01 `
     --sample-fraction 0.05 `
     --sample-seed 42 `
     --sample-rows 500
   ```
   All official outputs go exclusively under `data/processed/official/`, `data/curated/official/`, `output/csv/official/`, `output/json/official/`, and `output/reports/official/`. The report records the source filename, inferred `year_month`, pre/post filter row counts, sample fraction, seed, and schema details.

## Running Individual Stages (Debugging / Viva)

```powershell
python -m src.spark_session
python -m src.profiling --mode synthetic_quality
python -m src.cleaning --mode synthetic_quality
python -m src.enrichment --mode synthetic_quality
python -m src.dataframe_analytics --mode synthetic_quality
python -m src.spark_sql_analytics --mode synthetic_quality
python -m src.window_analytics --mode synthetic_quality --top-n 3
python -m src.export --mode synthetic_quality --sample-rows 500
```

## Local Data-Lake Outputs & Overwrite Behaviour

| Layer | Folder | Contents / Rerun Behaviour |
|---|---|---|
| Bronze (immutable) | `data/raw/` | Source trip files & lookup CSVs — **never overwritten** |
| Silver | `data/processed/` | `cleaned_trips/`, `duplicates/`, `quarantine/`, `enriched_trips/` (Parquet; overwritten on rerun) |
| Gold | `data/curated/` | `pickup_zone_demand/`, `hourly_demand/`, `weekday_demand/`, `popular_routes/`, `borough_metrics/`, `payment_type_summary/`, `zone_rankings/`, `sql_results/` (Parquet; overwritten on rerun) |
| Inspection CSV | `output/csv/` | `cleaned_trips_sample.csv` (bounded 500 rows), `borough_metrics.csv` |
| Inspection JSON | `output/json/` | `borough_metrics.json`, `zone_rankings_top3.json` |
| Reports | `output/reports/` | Per-phase JSON reports + `final_run_summary.json` & `final_run_summary_<mode>.json` |

## Spark UI Observation Instructions

No Spark UI screenshots have been captured in this repository. To inspect the Spark UI live:
1. Run `python -m src.main --mode synthetic_quality` and read the logged `Spark UI URL` (usually `http://127.0.0.1:4040`, or `4041` if port `4040` is in use).
2. Open that URL in your browser **while the job is running** (the UI stops automatically once `spark.stop()` executes).
3. Key tabs to inspect: **Jobs** (triggered actions), **Stages** (shuffle boundaries), **Tasks** (execution across `local[2]` threads), **Storage** (cached datasets, if any), and **Environment** (`CityRideAnalytics`, `local[2]`, `spark.sql.shuffle.partitions=4`).

## Troubleshooting (Windows)

- **`Python worker failed to connect back` / Microsoft Store stub:** Handled automatically inside `src/spark_session.py` by setting `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` process-locally to `sys.executable`.
- **`JAVA_HOME` mismatch:** To align for one PowerShell session only without changing system settings:
  ```powershell
  $env:JAVA_HOME = "C:\Program Files\Java\jdk-21.0.11"
  ```
- **`HADOOP_HOME` / `winutils.exe` / `NativeIO$Windows.access0` warnings:** Without Windows Hadoop native binaries, Spark's local writers fail and directory listing fails on Windows. CITYRIDE logs clear warnings and falls back to streaming PyArrow Parquet / Python CSV writers (`df.toLocalIterator()`, never full `.collect()`/`.toPandas()`) and explicit `.parquet` file reads.
- **`ERROR: The process "<pid>" not found.` during shutdown:** Harmless Windows `taskkill` message printed by PySpark 4.3.0 after a JVM/worker has already exited. Verify exit status with `echo $LASTEXITCODE`.
- **`ModuleNotFoundError: No module named 'src'` with bare `pytest`:** Always run `python -m pytest -v tests/`.

## Documentation
- [docs/problem_statement.md](docs/problem_statement.md)
- [docs/solution_architecture.md](docs/solution_architecture.md)
- [docs/business_questions.md](docs/business_questions.md)
- [docs/data_dictionary.md](docs/data_dictionary.md)
- [docs/spark_sql_queries.sql](docs/spark_sql_queries.sql)
- [docs/findings_and_recommendations.md](docs/findings_and_recommendations.md)

## Phase Completion Summary
Phases 1–10 are implemented and verified on the synthetic datasets (`synthetic_clean` and `synthetic_quality`). Remaining optional user task: place one official monthly NYC TLC Yellow Taxi Parquet file + official lookup CSV + matching dictionary in `data/raw/` and run `python -m src.main --mode official`.
