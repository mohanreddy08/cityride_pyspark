"""Source data ingestion helpers for CITYRIDE trip records and zone lookup data.

Supports:
- CSV input with header for synthetic modes (``synthetic_clean``, ``synthetic_quality``).
- Parquet input for official NYC TLC Yellow Taxi data (``official``).
- CSV zone lookup input in all modes.

Raw input files in ``data/raw/`` are only read and never modified.
"""

from __future__ import annotations

from collections.abc import Iterable
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.config import (
    PipelineConfig,
    SourceConfig,
    SourceMode,
    format_relative_path,
)

LOGGER = logging.getLogger("cityride.ingestion")

# Columns whose presence can vary across NYC TLC Yellow Taxi years/releases.
OPTIONAL_TLC_COLUMNS: tuple[str, ...] = (
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee",
    "airport_fee",
    "cbd_congestion_fee",
)


def _validate_input_path(path: Path, expected_format: str, label: str) -> None:
    """Validate that an input source exists and matches its configured format."""
    rel_path = format_relative_path(path)
    if not path.exists():
        raise FileNotFoundError(
            f"{label} input not found at '{rel_path}'. "
            "Verify the file is placed under data/raw/ or update the configured "
            "source mode / filename in src/config.py."
        )

    fmt = expected_format.lower()
    if fmt == "csv":
        if not path.is_file():
            raise ValueError(f"{label} CSV path '{rel_path}' must be a file.")
        if path.suffix.lower() != ".csv":
            raise ValueError(
                f"{label} expected a '.csv' file for format='csv', got '{path.name}'."
            )
    elif fmt == "parquet":
        # Official TLC downloads are single .parquet files, though Spark also
        # supports partitioned Parquet directories.
        if path.is_file() and path.suffix.lower() != ".parquet":
            raise ValueError(
                f"{label} expected a '.parquet' file for format='parquet', "
                f"got '{path.name}'."
            )
    else:
        raise ValueError(
            f"Unsupported format {expected_format!r} for {label}. "
            "Supported formats: 'csv', 'parquet'."
        )


def inspect_optional_columns(
    df: DataFrame, candidates: Iterable[str] = OPTIONAL_TLC_COLUMNS
) -> dict[str, bool]:
    """Return a presence map for optional columns without failing if absent."""
    actual_columns = set(df.columns)
    return {col_name: col_name in actual_columns for col_name in candidates}


def load_trip_data(spark: SparkSession, source: SourceConfig) -> DataFrame:
    """Load taxi trip records according to the configured source format.

    For CSV inputs, empty fields are parsed as SQL ``NULL`` so profiling can
    distinguish missing values accurately. ``inferSchema=True`` is used so
    varying column sets across files load without hard-coding one year's schema.
    """
    _validate_input_path(source.trip_path, source.trip_format, label="Trip data")
    rel_path = format_relative_path(source.trip_path)
    LOGGER.info(
        "Loading trip data mode=%r format=%r path=%r",
        source.mode,
        source.trip_format,
        rel_path,
    )

    try:
        if source.trip_format == "csv":
            df = (
                spark.read.option("header", "true")
                .option("inferSchema", "true")
                .option("nullValue", "")
                .option("mode", "PERMISSIVE")
                .csv(str(source.trip_path))
            )
        elif source.trip_format == "parquet":
            df = spark.read.parquet(str(source.trip_path))
        else:
            raise ValueError(f"Unsupported trip format: {source.trip_format!r}")
    except Exception as exc:
        raise RuntimeError(
            f"Failed to read trip data from '{rel_path}' as {source.trip_format}: {exc}"
        ) from exc

    LOGGER.info(
        "Loaded trip schema with %d columns: %s",
        len(df.columns),
        ", ".join(df.columns),
    )
    return df


def load_zone_lookup(spark: SparkSession, source: SourceConfig) -> DataFrame:
    """Load the taxi zone lookup CSV separately from trip records."""
    _validate_input_path(
        source.zone_lookup_path, source.zone_lookup_format, label="Zone lookup"
    )
    rel_path = format_relative_path(source.zone_lookup_path)
    LOGGER.info("Loading zone lookup CSV path=%r", rel_path)

    try:
        lookup_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .option("nullValue", "")
            .option("mode", "PERMISSIVE")
            .csv(str(source.zone_lookup_path))
        )
    except Exception as exc:
        raise RuntimeError(
            f"Failed to read zone lookup CSV from '{rel_path}': {exc}"
        ) from exc

    if "LocationID" not in lookup_df.columns:
        raise ValueError(
            f"Zone lookup '{rel_path}' is missing required column 'LocationID'. "
            f"Found columns: {lookup_df.columns}"
        )

    LOGGER.info(
        "Loaded zone lookup schema with %d columns: %s",
        len(lookup_df.columns),
        ", ".join(lookup_df.columns),
    )
    return lookup_df


def load_inputs(
    spark: SparkSession,
    config: PipelineConfig,
    mode: SourceMode | str | None = None,
) -> tuple[DataFrame, DataFrame, SourceConfig]:
    """Load both trip records and zone lookup using ``PipelineConfig``."""
    source = config.get_source_config(mode)
    trips_df = load_trip_data(spark, source)
    zones_df = load_zone_lookup(spark, source)
    return trips_df, zones_df, source


def _inspect_schema_cli() -> None:
    """Inspect source trip + zone lookup schemas without running full cleaning."""
    import argparse

    from src.config import VALID_SOURCE_MODES, load_config
    from src.spark_session import configure_logging, spark_session

    parser = argparse.ArgumentParser(
        description="Inspect actual trip and zone lookup schemas before running the pipeline."
    )
    parser.add_argument(
        "--mode",
        choices=VALID_SOURCE_MODES,
        default=None,
        help="Source mode to inspect.",
    )
    parser.add_argument(
        "--trip-file",
        default=None,
        help="Override official trip Parquet filename under data/raw/.",
    )
    parser.add_argument(
        "--zone-file",
        default=None,
        help="Override official zone lookup CSV filename under data/raw/.",
    )
    args = parser.parse_args()

    configure_logging()
    base_cfg = load_config()
    selected_mode = args.mode if args.mode is not None else base_cfg.source_mode
    cfg = base_cfg.with_mode_isolation(
        selected_mode,
        official_trip_filename=args.trip_file,
        official_zone_lookup_filename=args.zone_file,
    )

    with spark_session(cfg) as spark:
        trips_df, zones_df, source = load_inputs(spark, cfg, mode=selected_mode)
        print(f"\n=== Source Mode: {source.mode} ===")
        print(f"Trip file : {format_relative_path(source.trip_path, cfg.project_root)}")
        print(f"Zone file : {format_relative_path(source.zone_lookup_path, cfg.project_root)}")
        print("\n=== Trip Schema ===")
        trips_df.printSchema()
        print("Optional TLC columns present:")
        for col_name, present in inspect_optional_columns(trips_df).items():
            print(f"  {col_name}: {present}")
        print("\n=== Zone Lookup Schema ===")
        zones_df.printSchema()


if __name__ == "__main__":
    _inspect_schema_cli()
