"""CSV, JSON, and Parquet exports plus data-lake read-back verification.

Guarantees:
- Never modifies or overwrites files in ``data/raw/``.
- Uses ``coalesce(1)`` or single-file fallbacks **only** for small, bounded
  demonstration exports (never for full large datasets).
- Compares CSV vs. Parquet byte sizes on the exact same bounded sample and
  explicitly notes that ratios depend on compression and data shape.
- Verifies Parquet outputs by reading them back into Spark and checking schema
  and row counts.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import shutil
import tempfile
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.cleaning import _is_windows_hadoop_error, write_parquet_dataset
from src.config import (
    PipelineConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.enrichment import read_parquet_safe
from src.spark_session import configure_logging, spark_session

LOGGER = logging.getLogger("cityride.export")


def _to_json_safe(value: Any) -> Any:
    """Convert Spark row values (dates, timestamps, decimals) for JSON/CSV."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _dir_size_bytes(path: Path) -> tuple[int, int]:
    """Return ``(file_count, total_bytes)`` under ``path``."""
    if not path.exists():
        return 0, 0
    if path.is_file():
        return 1, path.stat().st_size
    files = [p for p in path.rglob("*") if p.is_file()]
    return len(files), sum(p.stat().st_size for p in files)


def write_bounded_csv(
    df: DataFrame, output_path: Path, max_rows: int = 500
) -> tuple[str, int, int]:
    """Export at most ``max_rows`` to CSV.

    ``coalesce(1)`` is permitted here solely because the export is strictly
    bounded to a small inspection sample. Falls back to streaming Python
    ``csv.writer`` on Windows when ``HADOOP_HOME`` / ``winutils.exe`` is unset.
    Returns ``(writer_used, rows_written, size_bytes)``.
    """
    bounded_df = df.limit(max_rows)
    rows_written = int(bounded_df.count())
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # First try native Spark single-file CSV output into a sibling temp folder.
    try:
        tmp_dir = output_path.parent / f"._{output_path.stem}_spark_csv"
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)
        bounded_df.coalesce(1).write.mode("overwrite").option(
            "header", "true"
        ).csv(str(tmp_dir))
        part_files = sorted(tmp_dir.glob("part-*.csv"))
        if not part_files:
            raise RuntimeError("Spark CSV writer did not produce a part-*.csv file.")
        shutil.copy2(part_files[0], output_path)
        shutil.rmtree(tmp_dir)
        writer_used = "spark_coalesce_1"
        LOGGER.info(
            "Wrote bounded CSV (%d rows) via Spark to %s",
            rows_written,
            format_relative_path(output_path),
        )
    except Exception as exc:
        if not _is_windows_hadoop_error(exc):
            raise
        LOGGER.warning(
            "Native Spark CSV write failed on Windows (HADOOP_HOME/winutils.exe "
            "unset). Falling back to streaming Python CSV writer for %s.",
            format_relative_path(output_path),
        )
        col_names = list(bounded_df.columns)
        with output_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(col_names)
            for row in bounded_df.toLocalIterator():
                writer.writerow([_to_json_safe(row[c]) for c in col_names])
        writer_used = "python_csv_streaming_fallback"
        LOGGER.info(
            "Wrote bounded CSV (%d rows) via fallback to %s",
            rows_written,
            format_relative_path(output_path),
        )

    return writer_used, rows_written, output_path.stat().st_size


def write_bounded_json(
    df: DataFrame, output_path: Path, max_rows: int = 200
) -> tuple[str, int, int]:
    """Export a small bounded structured result as pretty JSON."""
    bounded_df = df.limit(max_rows)
    col_names = list(bounded_df.columns)
    records = [
        {c: _to_json_safe(row[c]) for c in col_names}
        for row in bounded_df.toLocalIterator()
    ]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as handle:
        json.dump(records, handle, indent=2)
    LOGGER.info(
        "Wrote bounded JSON (%d rows) to %s",
        len(records),
        format_relative_path(output_path),
    )
    return "python_json_bounded", len(records), output_path.stat().st_size


def compare_sample_csv_vs_parquet(
    df: DataFrame, sample_rows: int, csv_output_path: Path
) -> dict[str, Any]:
    """Write the exact same bounded sample to CSV and Parquet and compare sizes."""
    sample_df = df.limit(sample_rows)
    csv_writer, written_rows, csv_bytes = write_bounded_csv(
        sample_df, csv_output_path, max_rows=sample_rows
    )

    with tempfile.TemporaryDirectory(prefix="cityride_sample_pq_") as tmp_dir:
        pq_dir = Path(tmp_dir) / "sample_parquet"
        pq_writer = write_parquet_dataset(sample_df, pq_dir)
        _, parquet_bytes = _dir_size_bytes(pq_dir)

    ratio = round(csv_bytes / parquet_bytes, 2) if parquet_bytes > 0 else None
    return {
        "sample_rows": written_rows,
        "csv_path": format_relative_path(csv_output_path),
        "csv_writer": csv_writer,
        "csv_bytes": csv_bytes,
        "parquet_writer": pq_writer,
        "parquet_bytes": parquet_bytes,
        "csv_to_parquet_size_ratio": ratio,
        "note": (
            "Measured on the exact same bounded sample. Relative CSV vs. Parquet "
            "size depends strongly on compression codec, row count (Parquet "
            "stores schema/footer metadata overhead on tiny samples), column "
            "data types, and string repetition."
        ),
    }


def verify_parquet_readback(
    spark: SparkSession, label: str, path: Path
) -> dict[str, Any]:
    """Read a Parquet output back into Spark and capture schema and row count."""
    df = read_parquet_safe(spark, path)
    row_count = int(df.count())
    schema_fields = [
        {"name": f.name, "data_type": f.dataType.simpleString()}
        for f in df.schema.fields
    ]
    LOGGER.info(
        "Parquet read-back OK [%s]: path=%s, rows=%d, cols=%d",
        label,
        format_relative_path(path),
        row_count,
        len(schema_fields),
    )
    return {
        "label": label,
        "path": format_relative_path(path),
        "row_count": row_count,
        "column_count": len(schema_fields),
        "schema_fields": schema_fields,
    }


def collect_data_lake_inventory(config: PipelineConfig) -> dict[str, Any]:
    """Measure file counts and total byte sizes across local data-lake layers."""
    layers: dict[str, Path] = {
        "data/raw": config.data_raw_dir,
        "data/processed/cleaned_trips": config.processed_paths["cleaned_trips"],
        "data/processed/duplicates": config.processed_paths["duplicates"],
        "data/processed/quarantine": config.processed_paths["quarantine"],
        "data/processed/enriched_trips": config.processed_paths["enriched_trips"],
        "data/curated/pickup_zone_demand": config.curated_paths["pickup_zone_demand"],
        "data/curated/hourly_demand": config.curated_paths["hourly_demand"],
        "data/curated/weekday_demand": config.curated_paths["weekday_demand"],
        "data/curated/popular_routes": config.curated_paths["popular_routes"],
        "data/curated/borough_metrics": config.curated_paths["borough_metrics"],
        "data/curated/payment_type_summary": config.curated_paths["payment_type_summary"],
        "data/curated/zone_rankings": config.curated_paths["zone_rankings"],
        "data/curated/sql_results": config.data_curated_dir / "sql_results",
        "output/csv": config.output_csv_dir,
        "output/json": config.output_json_dir,
        "output/reports": config.output_reports_dir,
    }
    inventory: dict[str, dict[str, Any]] = {}
    for label, path in layers.items():
        file_count, total_bytes = _dir_size_bytes(path)
        inventory[label] = {
            "exists": path.exists(),
            "file_count": file_count,
            "total_bytes": total_bytes,
        }
    return inventory


def run_exports(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    sample_rows: int = 500,
    show_output: bool = True,
) -> tuple[dict[str, Any], Path]:
    """Export bounded CSV/JSON samples, compare sizes, and verify Parquet read-back."""
    configure_logging()
    cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else cfg.source_mode

    cleaned_dir = cfg.processed_paths["cleaned_trips"]
    enriched_dir = cfg.processed_paths["enriched_trips"]
    borough_dir = cfg.curated_paths["borough_metrics"]
    rankings_dir = cfg.curated_paths["zone_rankings"]

    sample_csv_path = cfg.output_csv_dir / "cleaned_trips_sample.csv"
    borough_csv_path = cfg.output_csv_dir / "borough_metrics.csv"
    borough_json_path = cfg.output_json_dir / "borough_metrics.json"
    rankings_json_path = cfg.output_json_dir / "zone_rankings_top3.json"

    with spark_session(cfg) as spark:
        cleaned_df = read_parquet_safe(spark, cleaned_dir)
        borough_df = read_parquet_safe(spark, borough_dir)
        rankings_df = read_parquet_safe(spark, rankings_dir)

        # 1. Exact same bounded sample written to CSV and temp Parquet for comparison.
        size_comparison = compare_sample_csv_vs_parquet(
            cleaned_df, sample_rows=sample_rows, csv_output_path=sample_csv_path
        )

        # 2. Small curated CSV & JSON inspection exports.
        b_csv_writer, b_csv_rows, b_csv_bytes = write_bounded_csv(
            borough_df, borough_csv_path, max_rows=100
        )
        b_json_writer, b_json_rows, b_json_bytes = write_bounded_json(
            borough_df, borough_json_path, max_rows=100
        )
        top3_df = rankings_df.filter(F.col("row_number") <= 3).orderBy(
            "pickup_borough", "row_number"
        )
        r_json_writer, r_json_rows, r_json_bytes = write_bounded_json(
            top3_df, rankings_json_path, max_rows=100
        )

        # 3. Parquet read-back verification into Spark.
        readback_checks = [
            verify_parquet_readback(spark, "cleaned_trips", cleaned_dir),
            verify_parquet_readback(spark, "enriched_trips", enriched_dir),
            verify_parquet_readback(spark, "borough_metrics", borough_dir),
            verify_parquet_readback(spark, "zone_rankings", rankings_dir),
        ]

        if show_output:
            print("\n=== CSV vs Parquet Sample Size Comparison ===")
            print(json.dumps(size_comparison, indent=2))
            print("\n=== Parquet Read-Back Verification ===")
            for chk in readback_checks:
                print(
                    f"  {chk['label']}: {chk['row_count']:,} rows, "
                    f"{chk['column_count']} cols ({chk['path']})"
                )
            print("\n=== Bounded Preview: borough_metrics read back from Parquet ===")
            borough_df.show(cfg.preview_limit, truncate=False)

    inventory = collect_data_lake_inventory(cfg)
    summary: dict[str, Any] = {
        "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "source_mode": selected_mode,
        "exports": {
            "cleaned_trips_sample_csv": {
                "path": format_relative_path(sample_csv_path, cfg.project_root),
                "rows": size_comparison["sample_rows"],
                "bytes": size_comparison["csv_bytes"],
                "writer": size_comparison["csv_writer"],
            },
            "borough_metrics_csv": {
                "path": format_relative_path(borough_csv_path, cfg.project_root),
                "rows": b_csv_rows,
                "bytes": b_csv_bytes,
                "writer": b_csv_writer,
            },
            "borough_metrics_json": {
                "path": format_relative_path(borough_json_path, cfg.project_root),
                "rows": b_json_rows,
                "bytes": b_json_bytes,
                "writer": b_json_writer,
            },
            "zone_rankings_top3_json": {
                "path": format_relative_path(rankings_json_path, cfg.project_root),
                "rows": r_json_rows,
                "bytes": r_json_bytes,
                "writer": r_json_writer,
            },
        },
        "csv_vs_parquet_sample_comparison": size_comparison,
        "parquet_readback_verification": readback_checks,
        "data_lake_inventory": inventory,
        "raw_files_modified": False,
    }

    cfg.output_reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = cfg.output_reports_dir / f"export_summary_{selected_mode}.json"
    with report_path.open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    LOGGER.info("Wrote export summary to %s", format_relative_path(report_path))
    return summary, report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run CITYRIDE Phase 9 CSV/JSON/Parquet exports and read-back checks."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Override CITYRIDE_SOURCE_MODE for the export summary report.",
    )
    parser.add_argument(
        "--sample-rows",
        type=int,
        default=500,
        help="Bounded row count for the CSV inspection sample and size comparison.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_exports(mode=args.mode, sample_rows=args.sample_rows)
