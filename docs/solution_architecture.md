# Solution Architecture — CITYRIDE

## Local-Mode Spark Execution Model
CITYRIDE runs Apache Spark in local mode (default `local[2]`, configurable in `src/config.py`) on a single Windows laptop:

- **Driver:** Coordinates the `SparkSession` (`CityRideAnalytics`), parses DataFrame/SQL logic, builds the DAG and physical execution plan, schedules stages/tasks, and receives only bounded outputs (`.show()`, small aggregated results). Full trip DataFrames are never collected to the driver with `.collect()` or `.toPandas()`.
- **Cluster Manager (Conceptual):** In a distributed deployment, a cluster manager (Standalone, YARN, or Kubernetes) allocates executor resources. In `local[2]` mode, Spark uses its built-in local backend within the single JVM process.
- **Executor:** Executes tasks in parallel across 2 worker threads inside the local JVM, reading input partitions, applying Spark SQL transformations, performing shuffles, and writing outputs.
- **Spark UI:** While the `SparkSession` is running, Spark exposes its monitoring UI locally (typically `http://localhost:4040`, or the port printed in startup logs if 4040 is occupied).

```mermaid
flowchart TD
    subgraph LocalJVM["Single Windows Laptop — Spark local[2]"]
        Driver["Driver Process (Python + SparkSession: CityRideAnalytics)"]
        Scheduler["Local Scheduler (replaces external Cluster Manager)"]
        Exec["Local Executor (2 worker threads)"]
        UI["Spark UI (http://localhost:4040 while active)"]
        Driver --> Scheduler --> Exec
        Driver --- UI
    end
```

## Medallion-Style Local Data Lake Flow

```mermaid
flowchart LR
    Raw["data/raw/<br/>Immutable CSV / Parquet<br/>+ Zone Lookup CSV"] --> Ingest["src/ingestion.py<br/>+ src/profiling.py"]
    Ingest --> Clean["src/cleaning.py<br/>+ src/transformations.py"]
    Clean --> Cleaned["data/processed/cleaned_trips/"]
    Clean --> Dupes["data/processed/duplicates/"]
    Clean --> Quar["data/processed/quarantine/"]
    Cleaned --> Enrich["src/enrichment.py<br/>(Validated Left Joins)"]
    Raw --> Enrich
    Enrich --> Enriched["data/processed/enriched_trips/"]
    Enriched --> DF["src/dataframe_analytics.py"]
    Enriched --> SQL["src/spark_sql_analytics.py"]
    Enriched --> Win["src/window_analytics.py"]
    DF --> Curated["data/curated/ (7 datasets)"]
    SQL --> Curated
    Win --> Curated
    Curated --> Export["src/export.py<br/>output/csv, json, reports"]
```

## End-to-End Orchestration (`src/main.py`)
`python -m src.main --mode <synthetic_clean|synthetic_quality|official>` runs every stage inside a **single `SparkSession`** (always stopped in a `finally` block):
1. Environment check & `SparkSession` startup (`src/spark_session.py`).
2. Ingestion (`src/ingestion.py`).
3. Profiling & 5-row RDD fundamentals demo (`src/profiling.py`).
4. Parsing, exact deduplication, quarantine, derived columns & reconciliation (`src/transformations.py`, `src/cleaning.py`).
5. Lookup uniqueness validation & dual left-join enrichment (`src/enrichment.py`).
6. Six curated DataFrame API summaries (`src/dataframe_analytics.py`).
7. Temporary view `cityride_trips`, four SQL queries from `docs/spark_sql_queries.sql`, and distributed `exceptAll()` value comparison (`src/spark_sql_analytics.py`).
8. Window function zone rankings (`rank`, `dense_rank`, `row_number`), borough rank-restart check, and tie demo (`src/window_analytics.py`).
9. Bounded CSV/JSON exports, CSV-vs-Parquet sample size check, and Parquet read-back verification (`src/export.py`).
10. Output presence validation & `output/reports/final_run_summary.json`.

Every module remains independently executable via `python -m src.<module>` for debugging and viva walkthroughs.

## Spark UI Observation Guide
No Spark UI screenshots are included in this repository. To inspect the live UI yourself while running the pipeline:
1. Run `python -m src.main --mode synthetic_quality` and note the URL logged near startup (typically `http://127.0.0.1:4040`, or `4041` if port `4040` is already occupied).
2. Open that URL in a browser **before the script finishes** (the UI shuts down when `spark.stop()` runs).
3. Useful tabs to review for a viva:
   - **Jobs:** One entry per Spark action (`count`, `show`, `exceptAll`, Parquet writes).
   - **Stages:** Shuffle boundaries separating map-side and reduce-side work.
   - **Tasks:** Task execution across the 2 local threads (`local[2]`).
   - **Storage:** Cached/persisted RDDs or DataFrames (empty if nothing is explicitly cached).
   - **Environment:** Active Spark properties (`spark.app.name=CityRideAnalytics`, `spark.master=local[2]`, `spark.sql.shuffle.partitions=4`).
All source modes will be selected through configuration without modifying pipeline logic:
- `synthetic_clean` — CSV trip input (`data/raw/synthetic_yellow_tripdata_clean.csv`) + synthetic zone lookup CSV.
- `synthetic_quality` — CSV trip input (`data/raw/synthetic_yellow_tripdata_raw_with_quality_issues.csv`) + synthetic zone lookup CSV.
- `official` — Official NYC TLC Yellow Taxi monthly Parquet + official Taxi Zone Lookup CSV.

## Schema & Join Safety Principles
- Inspect actual source schema at runtime and handle optional TLC columns gracefully.
- Confirm lookup key uniqueness (`LocationID`) before enriching trips.
- Use left joins for both pickup and drop-off zone enrichment so unmatched IDs can be measured rather than dropped silently, and verify post-join row counts match pre-join row counts.
- Use a single `SparkSession` per run and stop it cleanly in a `finally` block.
- Never overwrite files in `data/raw/`.

## Source-to-Output Lineage & Deduplication Strategy
- **Source files:** Recorded per run in `output/reports/*.json` from `src/config.py`. Files in `data/raw/` are immutable and never overwritten.
- **Duplicate key and tie-breaking strategy:** NYC TLC Yellow Taxi files do not expose a universal unique trip primary key. `src/cleaning.py` therefore performs **exact full-row deduplication** across all ingested source columns via `row_number()` over `Window.partitionBy(*source_columns)`. The first occurrence (`row_number == 1`) continues to validation; excess duplicates (`row_number > 1`) are preserved in `data/processed/duplicates/`.
- **Join safety (Phase 5):** `src/enrichment.py` verifies `LocationID` is non-null and unique before creating two separate lookup aliases (pickup and drop-off). Both joins are **left joins** (`PULocationID` → pickup `LocationID`, `DOLocationID` → drop-off `LocationID`), unmatched IDs are preserved with `NULL` descriptive fields and explicitly counted, and `input_rows == enriched_rows` is enforced.
- **Overwrite behaviour for generated outputs:** Each run of `src/cleaning.py` overwrites `data/processed/{cleaned_trips,quarantine,duplicates}/` and each run of `src/enrichment.py` overwrites `data/processed/enriched_trips/`. Summary JSON files under `output/reports/` include `source_mode` in their filenames.
- **Windows Parquet note:** Native Spark Parquet writes require `HADOOP_HOME`/`winutils.exe`, and Spark directory reads require `hadoop.dll` (`NativeIO$Windows.access0`). When those binaries are absent on Windows, `write_parquet_dataset()` logs a warning and falls back to streaming PyArrow (`df.toLocalIterator()` in bounded 5,000-row batches), and `read_parquet_safe()` reads explicit `.parquet` file paths inside the folder.

## `groupBy` Aggregations vs. Window Functions
- **`groupBy` aggregation** collapses all rows sharing the same grouping key into **one output row per group** (for example, `borough_metrics` turns 10,000 trip rows into 5 borough summary rows).
- **Window function** (`over(Window.partitionBy(...).orderBy(...))`) computes a value across a partition **without collapsing rows**. Every zone row remains visible alongside its within-borough rank.
- **Tie handling (`rank` vs. `dense_rank` vs. `row_number`):** Suppose two zones tie at 100 trips and a third has 80 trips:
  - `row_number()` assigns unique sequential numbers (`1, 2, 3`) using a deterministic tie-breaker (`pickup_zone ASC`).
  - `rank()` assigns the same rank to ties and leaves a gap (`1, 1, 3`).
  - `dense_rank()` assigns the same rank to ties with no gap (`1, 1, 2`).

## Source Selection Modes
All source modes are selected via `--mode` or `CITYRIDE_SOURCE_MODE` without modifying pipeline logic:
