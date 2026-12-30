"""Phase 2 smoke tests for configuration and local SparkSession startup."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from src.config import PROJECT_ROOT, PipelineConfig, format_relative_path, load_config
from src.spark_session import check_environment, spark_session


def test_config_source_modes_and_relative_paths() -> None:
    """Verify source mode resolution and project-relative path handling."""
    cfg = PipelineConfig()
    assert cfg.app_name == "CityRideAnalytics"
    assert cfg.spark_master == "local[2]"
    assert cfg.shuffle_partitions == 4
    assert cfg.preview_limit == 20

    clean = cfg.get_source_config("synthetic_clean")
    assert clean.trip_format == "csv"
    assert clean.zone_lookup_format == "csv"
    assert format_relative_path(clean.trip_path, PROJECT_ROOT) == (
        "data/raw/synthetic_yellow_tripdata_clean.csv"
    )

    quality = cfg.get_source_config("synthetic_quality")
    assert quality.trip_format == "csv"
    assert format_relative_path(quality.trip_path, PROJECT_ROOT) == (
        "data/raw/synthetic_yellow_tripdata_raw_with_quality_issues.csv"
    )

    official = cfg.get_source_config("official")
    assert official.trip_format == "parquet"
    assert official.zone_lookup_format == "csv"
    assert official.trip_path.parent == PROJECT_ROOT / "data" / "raw"

    with pytest.raises(ValueError, match="Unsupported source_mode"):
        cfg.get_source_config("invalid_mode")


def test_environment_check_reports_expected_keys() -> None:
    """Verify environment probe returns readable diagnostics."""
    report = check_environment()
    for key in (
        "python_version",
        "java_on_path",
        "java_home",
        "pyspark_version",
        "warnings",
    ):
        assert key in report
    assert report["pyspark_version"] == "4.3.0"


def test_spark_smoke_dataframe_filter_and_aggregation() -> None:
    """Start SparkSession locally, run a tiny DataFrame filter/agg, and stop."""
    cfg = load_config()
    with spark_session(cfg) as spark:
        assert spark.sparkContext.appName == "CityRideAnalytics"
        assert spark.sparkContext.master == cfg.spark_master
        assert spark.conf.get("spark.sql.shuffle.partitions") == str(
            cfg.shuffle_partitions
        )
        if cfg.spark_ui_enabled:
            assert spark.sparkContext.uiWebUrl is not None
            print(
                f"\nSpark UI active at: {spark.sparkContext.uiWebUrl} "
                "(only available while the Spark application is running)"
            )

        rows = [
            ("Manhattan", 2.5, 14.0),
            ("Manhattan", 1.2, 9.5),
            ("Queens", 8.4, 34.0),
            ("Brooklyn", 4.1, 19.5),
        ]
        df = spark.createDataFrame(rows, ["borough", "trip_distance", "total_amount"])

        assert df.count() == 4

        summary = (
            df.filter(F.col("trip_distance") > 2.0)
            .groupBy("borough")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            )
            .orderBy("borough")
        )
        results = {
            row["borough"]: (row["trip_count"], row["avg_total_amount"])
            for row in summary.collect()
        }
        assert results == {
            "Brooklyn": (1, 19.5),
            "Manhattan": (1, 14.0),
            "Queens": (1, 34.0),
        }
