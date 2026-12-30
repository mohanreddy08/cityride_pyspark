"""Timestamp parsing, safe numeric casting, and derived feature columns.

Uses Spark SQL built-in functions exclusively (no Python row-by-row loops) and
ANSI-safe ``try_cast`` / ``try_to_timestamp`` expressions so malformed values
become ``NULL`` instead of aborting the batch job under Spark 4.x.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    TimestampNTZType,
    TimestampType,
)

TIMESTAMP_COLUMNS: tuple[str, ...] = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
)

CORE_DOUBLE_COLUMNS: tuple[str, ...] = (
    "trip_distance",
    "fare_amount",
)

CORE_INTEGER_COLUMNS: tuple[str, ...] = (
    "passenger_count",
    "PULocationID",
    "DOLocationID",
)

# Optional fare/surcharge columns whose presence or casing varies across TLC years.
OPTIONAL_FARE_COLUMNS: tuple[str, ...] = (
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "airport_fee",
    "cbd_congestion_fee",
)


def _safe_timestamp_expr(col_name: str, data_type: object) -> Column:
    """Parse a timestamp column safely under Spark 4.x ANSI SQL mode."""
    col_ref = F.col(f"`{col_name}`")
    if isinstance(data_type, TimestampType):
        return col_ref
    if isinstance(data_type, TimestampNTZType):
        return col_ref.cast(TimestampType())

    trimmed = F.trim(col_ref.cast(StringType()))
    cleaned = F.when(trimmed == "", F.lit(None).cast(StringType())).otherwise(trimmed)
    # Try common NYC TLC / synthetic timestamp formats, then generic try_cast.
    return F.coalesce(
        F.try_to_timestamp(cleaned, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(cleaned, F.lit("yyyy-MM-dd'T'HH:mm:ss")),
        F.try_to_timestamp(cleaned, F.lit("yyyy-MM-dd HH:mm:ss.SSS")),
        F.try_to_timestamp(cleaned, F.lit("yyyy-MM-dd'T'HH:mm:ss.SSS")),
        F.expr(f"try_cast(`{col_name}` as timestamp)"),
    )


def _safe_double_expr(col_name: str, data_type: object) -> Column:
    """Convert a column to ``double`` safely, turning invalid/NaN values into NULL."""
    if isinstance(data_type, (DoubleType, FloatType)):
        col_ref = F.col(f"`{col_name}`").cast(DoubleType())
        return F.when(F.isnan(col_ref), F.lit(None).cast(DoubleType())).otherwise(
            col_ref
        )
    if isinstance(data_type, (IntegerType, LongType, ShortType)):
        return F.col(f"`{col_name}`").cast(DoubleType())

    trimmed = F.trim(F.col(f"`{col_name}`").cast(StringType()))
    cleaned = F.when(trimmed == "", F.lit(None).cast(StringType())).otherwise(trimmed)
    as_double = F.expr(f"try_cast(`{col_name}` as double)")
    return F.when(
        cleaned.isNull() | F.isnan(as_double), F.lit(None).cast(DoubleType())
    ).otherwise(as_double)


def parse_timestamps(df: DataFrame) -> DataFrame:
    """Explicitly parse pickup/drop-off timestamp columns if present."""
    field_map = {field.name: field.dataType for field in df.schema.fields}
    result = df
    for col_name in TIMESTAMP_COLUMNS:
        if col_name in field_map:
            result = result.withColumn(
                col_name, _safe_timestamp_expr(col_name, field_map[col_name])
            )
    return result


def cast_numeric_columns(df: DataFrame) -> DataFrame:
    """Safely cast core numeric fields and any present optional fare columns."""
    field_map = {field.name: field.dataType for field in df.schema.fields}
    result = df

    for col_name in CORE_INTEGER_COLUMNS:
        if col_name in field_map:
            dtype = field_map[col_name]
            as_double = _safe_double_expr(col_name, dtype)
            # Guard cast bounds against 32-bit int overflow safely via double range.
            result = result.withColumn(
                col_name,
                F.when(
                    as_double.isNotNull()
                    & (as_double == F.floor(as_double))
                    & (as_double >= -2147483648.0)
                    & (as_double <= 2147483647.0),
                    as_double.cast(IntegerType()),
                ).otherwise(F.lit(None).cast(IntegerType())),
            )

    for col_name in (*CORE_DOUBLE_COLUMNS, *OPTIONAL_FARE_COLUMNS):
        if col_name in field_map:
            result = result.withColumn(
                col_name, _safe_double_expr(col_name, field_map[col_name])
            )

    return result


def derive_trip_features(df: DataFrame) -> DataFrame:
    """Derive calendar attributes and trip duration from parsed timestamps.

    Adds:
    - ``pickup_date`` (DateType)
    - ``pickup_hour`` (0–23 IntegerType)
    - ``pickup_day_of_week`` (full weekday name, e.g. ``Monday``)
    - ``trip_duration_minutes`` (rounded to 2 decimal places)
    """
    result = df
    if "tpep_pickup_datetime" in df.columns:
        result = (
            result.withColumn("pickup_date", F.to_date(F.col("tpep_pickup_datetime")))
            .withColumn("pickup_hour", F.hour(F.col("tpep_pickup_datetime")))
            .withColumn(
                "pickup_day_of_week",
                F.date_format(F.col("tpep_pickup_datetime"), "EEEE"),
            )
        )
    if (
        "tpep_pickup_datetime" in df.columns
        and "tpep_dropoff_datetime" in df.columns
    ):
        duration_secs = F.unix_timestamp(
            F.col("tpep_dropoff_datetime")
        ) - F.unix_timestamp(F.col("tpep_pickup_datetime"))
        result = result.withColumn(
            "trip_duration_minutes",
            F.round(duration_secs / F.lit(60.0), 2),
        )
    return result
