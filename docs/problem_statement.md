# Problem Statement — CITYRIDE

## Background
Urban taxi services generate high-volume trip records containing pickup and drop-off timestamps, locations, distances, fares, and payment methods. Raw operational extracts often suffer from missing values, malformed fields, duplicates, and inconsistent optional columns across reporting periods.

## Business Problem
A city transport team needs to understand:
- Where taxi demand is concentrated across boroughs and zones.
- When demand peaks by hour of day and day of week.
- Which pickup-to-drop-off corridors are travelled most frequently.
- How trip distance, trip duration, and total fare vary across pickup boroughs.
- How riders choose payment types.
- How pickup zones rank within each borough by trip volume.
- What data-quality issues exist in the raw source records and how many records are affected.

## Proposed Solution Scope
CITYRIDE implements a local, reproducible **batch data engineering pipeline** using Python and PySpark (`local[2]` by default) that:
- Reads immutable source files from `data/raw/` (CSV for synthetic data, Parquet for official NYC TLC Yellow Taxi data, and CSV for zone lookups).
- Profiles schemas, row counts, and null distributions safely without collecting full datasets to the driver.
- Separates exact duplicates and quarantines invalid records with explicit rejection reasons.
- Enriches cleaned trips with pickup and drop-off zone descriptions via validated left joins.
- Publishes curated analytical datasets and exported CSV, JSON, and Parquet outputs.

## Out of Scope
- Web applications, dashboards, REST APIs, databases, cloud infrastructure, streaming (Kafka), HDFS, and multi-node Spark clusters.
- Fabrication of metrics, findings, or performance claims. All numbers in final reports will be calculated strictly from processed source files.
