"""Single end-to-end orchestrator for CITYRIDE — Urban Taxi Trip Analytics.

Pipeline order:
    1. Environment validation & single ``SparkSession`` startup (stopped safely
       in a ``finally`` block even if any stage raises an exception).
    2. Raw ingestion (immutable ``data/raw/``).
    3. Schema & data profiling + 5-row RDD fundamentals demo.
    4. Timestamp parsing, exact deduplication, validation, quarantine, and
       derived trip features.
    5. Pickup/drop-off taxi zone lookup validation & left-join enrichment.
    6. DataFrame API curated analytics (6 summaries).
    7. Spark SQL temporary view (``cityride_trips``) + value-equivalence check.
    8. Window function within-borough zone rankings + tie-handling demo.
    9. Bounded CSV/JSON exports, CSV-vs-Parquet size check, & Parquet read-back.
   10. Final reconciliation/output validation & ``output/reports/final_run_summary.json``.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import re
import time
from typing import Any

from pyspark.sql import DataFrame, functions as F

from src.cleaning import (
    clean_trips,
    load_quality_injections_reference,
    write_parquet_dataset,
    write_quality_summary,
)
from src.config import (
    PipelineConfig,
    SourceConfig,
    VALID_SOURCE_MODES,
    format_relative_path,
    load_config,
)
from src.dataframe_analytics import (
    compute_all_dataframe_analytics,
    write_analytics_summary,
)
from src.enrichment import (
    enrich_trips,
    write_enrichment_summary,
)
from src.export import (
    collect_data_lake_inventory,
    compare_sample_csv_vs_parquet,
    verify_parquet_readback,
    write_bounded_csv,
    write_bounded_json,
)
from src.ingestion import load_inputs
from src.profiling import build_profiling_report, write_profiling_report
from src.spark_session import (
    check_environment,
    configure_logging,
    log_environment_report,
    spark_session,
)
from src.spark_sql_analytics import execute_spark_sql_analytics, write_sql_summary
from src.window_analytics import (
    compute_zone_rankings,
    run_tie_ranking_demo,
    write_window_summary,
)

LOGGER = logging.getLogger("cityride.main")


def _rows_to_dicts(df: DataFrame, limit: int = 24) -> list[dict[str, Any]]:
    """Collect a tiny bounded analytical summary (at most ``limit`` rows)."""
    cols = list(df.columns)
    result = []
    for row in df.limit(limit).collect():
        item: dict[str, Any] = {}
        for c in cols:
            val = row[c]
            if val is None or isinstance(val, (bool, int, float, str)):
                item[c] = val
            elif hasattr(val, "isoformat"):
                item[c] = val.isoformat()
            else:
                item[c] = str(val)
        result.append(item)
    return result


def validate_outputs_present(
    config: PipelineConfig,
    required_files: list[Path],
) -> dict[str, Any]:
    """Verify every required processed/curated folder and export file has data."""
    required_dirs = [
        *config.processed_paths.values(),
        *config.curated_paths.values(),
        config.data_curated_dir / "sql_results",
    ]
    dir_checks: dict[str, dict[str, Any]] = {}
    all_ok = True

    for directory in required_dirs:
        rel = format_relative_path(directory, config.project_root)
        parquet_files = (
            [p for p in directory.rglob("*.parquet") if p.is_file()]
            if directory.exists()
            else []
        )
        ok = directory.exists() and len(parquet_files) > 0
        if not ok:
            all_ok = False
        dir_checks[rel] = {
            "exists": directory.exists(),
            "parquet_file_count": len(parquet_files),
            "valid": ok,
        }

    file_checks: dict[str, dict[str, Any]] = {}
    for file_path in required_files:
        rel = format_relative_path(file_path, config.project_root)
        exists = file_path.exists() and file_path.is_file()
        size = file_path.stat().st_size if exists else 0
        ok = exists and size > 0
        if not ok:
            all_ok = False
        file_checks[rel] = {"exists": exists, "bytes": size, "valid": ok}

    return {
        "directories": dir_checks,
        "files": file_checks,
        "all_outputs_valid": all_ok,
    }


_TLC_YEAR_MONTH_RE = re.compile(r"(\d{4}-\d{2})")


def _infer_year_month(trip_path: Path) -> str | None:
    """Extract ``YYYY-MM`` from a filename like ``yellow_tripdata_2025-01.parquet``."""
    match = _TLC_YEAR_MONTH_RE.search(trip_path.name)
    return match.group(1) if match else None


def _apply_reproducible_input_controls(
    raw_df: DataFrame,
    filter_year_month: str | None = None,
    sample_fraction: float | None = None,
    sample_seed: int = 42,
    max_input_rows: int | None = None,
) -> tuple[DataFrame, dict[str, Any]]:
    """Apply optional documented filtering/sampling before the main pipeline."""
    pre_count = int(raw_df.count())
    df = raw_df
    rules_applied: list[str] = []

    if filter_year_month:
        if not re.fullmatch(r"\d{4}-\d{2}", filter_year_month):
            raise ValueError(
                f"filter_year_month must match YYYY-MM, got {filter_year_month!r}."
            )
        if "tpep_pickup_datetime" in df.columns:
            df = df.filter(
                F.date_format(F.col("tpep_pickup_datetime"), "yyyy-MM")
                == F.lit(filter_year_month)
            )
            rules_applied.append(f"tpep_pickup_datetime month == '{filter_year_month}'")
        else:
            rules_applied.append(
                f"filter_year_month '{filter_year_month}' skipped (column absent)"
            )

    if sample_fraction is not None:
        if not (0.0 < sample_fraction <= 1.0):
            raise ValueError(
                f"sample_fraction must be in (0.0, 1.0], got {sample_fraction}."
            )
        if sample_fraction < 1.0:
            df = df.sample(
                withReplacement=False, fraction=sample_fraction, seed=sample_seed
            )
            rules_applied.append(
                f"sample(withReplacement=False, fraction={sample_fraction}, seed={sample_seed})"
            )

    if max_input_rows is not None:
        if max_input_rows < 1:
            raise ValueError(
                f"max_input_rows must be >= 1, got {max_input_rows}."
            )
        df = df.limit(max_input_rows)
        rules_applied.append(f"limit({max_input_rows})")

    post_count = int(df.count()) if rules_applied else pre_count
    return df, {
        "filtering_or_sampling_applied": bool(rules_applied),
        "pre_filter_row_count": pre_count,
        "post_filter_row_count": post_count,
        "filter_year_month": filter_year_month,
        "sample_fraction": sample_fraction,
        "sample_seed": sample_seed if sample_fraction is not None else None,
        "max_input_rows": max_input_rows,
        "rules_applied": rules_applied,
    }


def run_pipeline(
    mode: str | None = None,
    config: PipelineConfig | None = None,
    sample_rows: int = 500,
    show_output: bool = True,
    trip_file: str | None = None,
    zone_file: str | None = None,
    filter_year_month: str | None = None,
    sample_fraction: float | None = None,
    sample_seed: int = 42,
    max_input_rows: int | None = None,
    dataset_label: str | None = None,
) -> tuple[dict[str, Any], Path]:
    """Execute the full CITYRIDE batch pipeline inside a single SparkSession."""
    start_time = time.perf_counter()
    configure_logging()
    base_cfg = config if config is not None else load_config()
    selected_mode = mode if mode is not None else base_cfg.source_mode
    cfg = base_cfg.with_mode_isolation(
        selected_mode,
        official_trip_filename=trip_file,
        official_zone_lookup_filename=zone_file,
    )
    source: SourceConfig = cfg.get_source_config(selected_mode)
    run_ts = datetime.now(timezone.utc).isoformat()
    inferred_month = _infer_year_month(source.trip_path) if source.mode == "official" else None

    LOGGER.info(
        "=== CITYRIDE pipeline starting: mode=%r master=%r shuffle_partitions=%d ===",
        source.mode,
        cfg.spark_master,
        cfg.shuffle_partitions,
    )

    env_report = check_environment()
    log_environment_report(env_report)

    # Single SparkSession guaranteed to stop in finally block on success or error.
    with spark_session(cfg) as spark:
        # 1. Ingestion
        raw_trips_df, zones_df, source = load_inputs(spark, cfg, mode=selected_mode)

        # Optional reproducible filtering/sampling for large official monthly files
        raw_trips_df, input_sampling = _apply_reproducible_input_controls(
            raw_trips_df,
            filter_year_month=filter_year_month,
            sample_fraction=sample_fraction,
            sample_seed=sample_seed,
            max_input_rows=max_input_rows,
        )
        if input_sampling["filtering_or_sampling_applied"]:
            LOGGER.info(
                "Applied input filter/sample rules: %s (%d -> %d rows)",
                "; ".join(input_sampling["rules_applied"]),
                input_sampling["pre_filter_row_count"],
                input_sampling["post_filter_row_count"],
            )

        # 2. Profiling + small RDD fundamentals exercise
        profiling_report = build_profiling_report(
            spark=spark,
            trips_df=raw_trips_df,
            zones_df=zones_df,
            source=source,
            config=cfg,
            show_output=show_output,
        )
        write_profiling_report(profiling_report, cfg.output_reports_dir, source.mode)

        # 3. Cleaning, exact deduplication, quarantine, derived features
        accepted_df, quarantine_df, duplicates_df, cleaning_metrics = clean_trips(
            raw_trips_df, cfg
        )
        cleaned_dir = cfg.processed_paths["cleaned_trips"]
        quarantine_dir = cfg.processed_paths["quarantine"]
        duplicates_dir = cfg.processed_paths["duplicates"]
        w_clean = write_parquet_dataset(accepted_df, cleaned_dir)
        w_quar = write_parquet_dataset(quarantine_df, quarantine_dir)
        w_dups = write_parquet_dataset(duplicates_df, duplicates_dir)

        quality_summary = {
            "run_timestamp_utc": run_ts,
            "source_mode": source.mode,
            "input_path": format_relative_path(source.trip_path, cfg.project_root),
            "input_format": source.trip_format,
            "output_paths": {
                "cleaned_trips": format_relative_path(cleaned_dir, cfg.project_root),
                "quarantine": format_relative_path(quarantine_dir, cfg.project_root),
                "duplicates": format_relative_path(duplicates_dir, cfg.project_root),
            },
            "parquet_writer_used": {
                "cleaned_trips": w_clean,
                "quarantine": w_quar,
                "duplicates": w_dups,
            },
            "quality_issue_injections_reference": load_quality_injections_reference(
                cfg.project_root / "docs"
            ),
            **cleaning_metrics,
        }
        write_quality_summary(quality_summary, cfg.output_reports_dir, source.mode)

        # 4. Zone lookup validation & left-join enrichment
        enriched_df, enrich_metrics = enrich_trips(
            accepted_df, zones_df, preview_limit=cfg.preview_limit
        )
        enriched_dir = cfg.processed_paths["enriched_trips"]
        w_enriched = write_parquet_dataset(enriched_df, enriched_dir)
        enrichment_summary = {
            "run_timestamp_utc": run_ts,
            "source_mode": source.mode,
            "cleaned_trips_input": format_relative_path(cleaned_dir, cfg.project_root),
            "zone_lookup_input": format_relative_path(
                source.zone_lookup_path, cfg.project_root
            ),
            "enriched_trips_output": format_relative_path(
                enriched_dir, cfg.project_root
            ),
            "parquet_writer_used": w_enriched,
            **enrich_metrics,
        }
        write_enrichment_summary(
            enrichment_summary, cfg.output_reports_dir, source.mode
        )

        # 5. DataFrame API curated business analytics (6 summaries)
        curated_dfs, analytics_meta = compute_all_dataframe_analytics(
            enriched_df, source_mode=source.mode
        )
        analytics_writers: dict[str, str] = {}
        analytics_paths: dict[str, str] = {}
        for name, df in curated_dfs.items():
            out_dir = cfg.curated_paths[name]
            analytics_writers[name] = write_parquet_dataset(df, out_dir)
            analytics_paths[name] = format_relative_path(out_dir, cfg.project_root)

        analytics_summary = {
            "run_timestamp_utc": run_ts,
            "source_mode": source.mode,
            "enriched_trips_input": format_relative_path(
                enriched_dir, cfg.project_root
            ),
            "output_paths": analytics_paths,
            "parquet_writers_used": analytics_writers,
            **analytics_meta,
        }
        write_analytics_summary(analytics_summary, cfg.output_reports_dir, source.mode)

        # 6. Spark SQL temporary view + exact value comparison against DataFrame API
        sql_dfs, sql_meta = execute_spark_sql_analytics(
            spark=spark, enriched_df=enriched_df, source_mode=source.mode
        )
        sql_output_root = cfg.data_curated_dir / "sql_results"
        sql_paths: dict[str, str] = {}
        sql_writers: dict[str, str] = {}
        for name, df in sql_dfs.items():
            out_dir = sql_output_root / name
            sql_writers[name] = write_parquet_dataset(df, out_dir)
            sql_paths[name] = format_relative_path(out_dir, cfg.project_root)

        sql_summary = {
            "run_timestamp_utc": run_ts,
            "source_mode": source.mode,
            "enriched_trips_input": format_relative_path(
                enriched_dir, cfg.project_root
            ),
            "output_paths": sql_paths,
            "parquet_writers_used": sql_writers,
            **sql_meta,
        }
        write_sql_summary(sql_summary, cfg.output_reports_dir, source.mode)

        # 7. Window function zone rankings + tie-handling demo
        rankings_df, window_checks = compute_zone_rankings(
            curated_dfs["pickup_zone_demand"]
        )
        tie_demo = run_tie_ranking_demo(spark)
        rankings_dir = cfg.curated_paths["zone_rankings"]
        w_rankings = write_parquet_dataset(rankings_df, rankings_dir)
        window_summary = {
            "run_timestamp_utc": run_ts,
            "source_mode": source.mode,
            "demand_input": format_relative_path(
                cfg.curated_paths["pickup_zone_demand"], cfg.project_root
            ),
            "zone_rankings_output": format_relative_path(
                rankings_dir, cfg.project_root
            ),
            "parquet_writer_used": w_rankings,
            "tie_handling_demo": tie_demo,
            **window_checks,
        }
        write_window_summary(window_summary, cfg.output_reports_dir, source.mode)

        # 8. Bounded CSV/JSON exports, size comparison, and Parquet read-back
        sample_csv_path = cfg.output_csv_dir / "cleaned_trips_sample.csv"
        borough_csv_path = cfg.output_csv_dir / "borough_metrics.csv"
        borough_json_path = cfg.output_json_dir / "borough_metrics.json"
        rankings_json_path = cfg.output_json_dir / "zone_rankings_top3.json"

        size_comparison = compare_sample_csv_vs_parquet(
            accepted_df, sample_rows=sample_rows, csv_output_path=sample_csv_path
        )
        write_bounded_csv(curated_dfs["borough_metrics"], borough_csv_path, max_rows=100)
        write_bounded_json(
            curated_dfs["borough_metrics"], borough_json_path, max_rows=100
        )
        top3_df = rankings_df.filter(F.col("row_number") <= 3).orderBy(
            "pickup_borough", "row_number"
        )
        write_bounded_json(top3_df, rankings_json_path, max_rows=100)

        readback_checks = [
            verify_parquet_readback(spark, "cleaned_trips", cleaned_dir),
            verify_parquet_readback(spark, "enriched_trips", enriched_dir),
            verify_parquet_readback(
                spark, "borough_metrics", cfg.curated_paths["borough_metrics"]
            ),
            verify_parquet_readback(spark, "zone_rankings", rankings_dir),
        ]

        # Capture tiny computed analytical snapshots for final_run_summary.json.
        computed_metrics = {
            "top_pickup_zones_top5": _rows_to_dicts(
                curated_dfs["pickup_zone_demand"], limit=5
            ),
            "hourly_demand_all_24": _rows_to_dicts(
                curated_dfs["hourly_demand"], limit=24
            ),
            "weekday_demand_all_7": _rows_to_dicts(
                curated_dfs["weekday_demand"], limit=7
            ),
            "popular_routes_top5": _rows_to_dicts(
                curated_dfs["popular_routes"], limit=5
            ),
            "borough_metrics_all": _rows_to_dicts(
                curated_dfs["borough_metrics"], limit=20
            ),
            "payment_type_summary_all": _rows_to_dicts(
                curated_dfs["payment_type_summary"], limit=20
            ),
            "top_zone_per_borough": _rows_to_dicts(
                rankings_df.filter(F.col("row_number") == 1).orderBy("pickup_borough"),
                limit=20,
            ),
        }

        if show_output:
            print(f"\n=== Final Pipeline Summary Preview ({source.mode}) ===")
            print(json.dumps(cleaning_metrics["reconciliation"], indent=2))
            curated_dfs["borough_metrics"].show(cfg.preview_limit, truncate=False)
            curated_dfs["payment_type_summary"].show(cfg.preview_limit, truncate=False)

    # 9. Validate generated output folders & files on disk
    output_validation = validate_outputs_present(
        cfg,
        required_files=[
            sample_csv_path,
            borough_csv_path,
            borough_json_path,
            rankings_json_path,
        ],
    )
    if not output_validation["all_outputs_valid"]:
        raise RuntimeError(f"Output validation failed: {output_validation}")

    elapsed_seconds = round(time.perf_counter() - start_time, 2)
    is_official = source.mode == "official"
    if dataset_label:
        report_label = dataset_label
    elif is_official:
        month_tag = inferred_month or "unspecified month"
        sample_tag = (
            f"filtered/sampled ({'; '.join(input_sampling['rules_applied'])})"
            if input_sampling["filtering_or_sampling_applied"]
            else "full file"
        )
        report_label = f"Official NYC TLC Yellow Taxi — {month_tag} — {sample_tag}"
    else:
        report_label = "Synthetic-data demonstration only (not official NYC TLC data)"

    final_summary: dict[str, Any] = {
        "run_timestamp_utc": run_ts,
        "duration_seconds": elapsed_seconds,
        "source_mode": source.mode,
        "is_official_data": is_official,
        "year_month": inferred_month or filter_year_month,
        "report_label": report_label,
        "input_filtering_and_sampling": input_sampling,
        "environment": env_report,
        "input_paths": {
            "trip_path": format_relative_path(source.trip_path, cfg.project_root),
            "trip_format": source.trip_format,
            "zone_lookup_path": format_relative_path(
                source.zone_lookup_path, cfg.project_root
            ),
            "zone_lookup_format": source.zone_lookup_format,
        },
        "reconciliation_definitions": {
            "input_rows": "Total rows read from raw trip source file.",
            "duplicate_rows_removed": "Exact full-row duplicates beyond first occurrence.",
            "deduplicated_rows": "input_rows - duplicate_rows_removed.",
            "rejected_rows": "Distinct deduplicated rows failing >= 1 validation rule.",
            "accepted_rows": "deduplicated_rows - rejected_rows (passed all rules).",
            "multi_reason_rows": "Rejected rows triggering >= 2 rules (counted once in rejected_rows).",
        },
        "reconciliation": cleaning_metrics["reconciliation"],
        "rejection_reason_counts": cleaning_metrics["rejection_reason_counts"],
        "enrichment_row_count_check": enrich_metrics["row_count_check"],
        "unmatched_pickup": enrich_metrics["unmatched_pickup"],
        "unmatched_dropoff": enrich_metrics["unmatched_dropoff"],
        "dataframe_analytics_checks_passed": analytics_meta["all_checks_passed"],
        "omitted_borough_metrics": analytics_meta["omitted_borough_metrics"],
        "sql_vs_dataframe_checks": sql_meta["comparisons"],
        "sql_all_comparisons_matched": sql_meta["all_comparisons_matched"],
        "window_all_boroughs_restart_at_one": window_checks[
            "all_boroughs_restart_at_one"
        ],
        "csv_vs_parquet_sample_comparison": size_comparison,
        "parquet_readback_verification": readback_checks,
        "computed_metrics": computed_metrics,
        "output_locations": {
            "processed": {
                k: format_relative_path(v, cfg.project_root)
                for k, v in cfg.processed_paths.items()
            },
            "curated": {
                k: format_relative_path(v, cfg.project_root)
                for k, v in cfg.curated_paths.items()
            },
            "sql_results": format_relative_path(
                cfg.data_curated_dir / "sql_results", cfg.project_root
            ),
            "csv": format_relative_path(cfg.output_csv_dir, cfg.project_root),
            "json": format_relative_path(cfg.output_json_dir, cfg.project_root),
            "reports": format_relative_path(cfg.output_reports_dir, cfg.project_root),
        },
        "output_validation": output_validation,
        "data_lake_inventory": collect_data_lake_inventory(cfg),
    }

    cfg.output_reports_dir.mkdir(parents=True, exist_ok=True)
    mode_report_path = cfg.output_reports_dir / f"final_run_summary_{source.mode}.json"
    latest_report_path = cfg.output_reports_dir / "final_run_summary.json"
    for target in (mode_report_path, latest_report_path):
        with target.open("w", encoding="utf-8") as handle:
            json.dump(final_summary, handle, indent=2)

    LOGGER.info(
        "=== CITYRIDE pipeline finished in %.2fs: mode=%r -> %s ===",
        elapsed_seconds,
        source.mode,
        format_relative_path(latest_report_path, cfg.project_root),
    )
    return final_summary, latest_report_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the complete CITYRIDE end-to-end PySpark batch pipeline."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Source mode: synthetic_clean, synthetic_quality, or official.",
    )
    parser.add_argument(
        "--sample-rows",
        type=int,
        default=500,
        help="Row limit for the bounded CSV sample and CSV-vs-Parquet size check.",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress bounded preview tables in stdout.",
    )
    parser.add_argument(
        "--trip-file",
        default=None,
        help="Override official trip Parquet filename inside data/raw/.",
    )
    parser.add_argument(
        "--zone-file",
        default=None,
        help="Override official taxi zone lookup CSV filename inside data/raw/.",
    )
    parser.add_argument(
        "--filter-year-month",
        default=None,
        help="Optional YYYY-MM filter on tpep_pickup_datetime before cleaning.",
    )
    parser.add_argument(
        "--sample-fraction",
        type=float,
        default=None,
        help="Optional reproducible fraction in (0.0, 1.0] for large TLC files.",
    )
    parser.add_argument(
        "--sample-seed",
        type=int,
        default=42,
        help="Random seed used with --sample-fraction (default: 42).",
    )
    parser.add_argument(
        "--max-input-rows",
        type=int,
        default=None,
        help="Optional hard cap on input rows after filtering/sampling.",
    )
    parser.add_argument(
        "--label",
        default=None,
        help="Custom dataset label recorded in final_run_summary.json.",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entry point for the full CITYRIDE pipeline."""
    args = _parse_args()
    run_pipeline(
        mode=args.mode,
        sample_rows=args.sample_rows,
        show_output=not args.quiet,
        trip_file=args.trip_file,
        zone_file=args.zone_file,
        filter_year_month=args.filter_year_month,
        sample_fraction=args.sample_fraction,
        sample_seed=args.sample_seed,
        max_input_rows=args.max_input_rows,
        dataset_label=args.label,
    )


if __name__ == "__main__":
    main()
