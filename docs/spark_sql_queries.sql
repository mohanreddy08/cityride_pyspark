-- CITYRIDE Spark SQL Analytics Queries (Temporary View: cityride_trips)
-- Reviewed in presentation / viva. No window functions used in Phase 7.

-- @name: sql_top_pickup_zones
SELECT
    COALESCE(NULLIF(TRIM(CAST(pickup_borough AS STRING)), ''), 'Unknown') AS pickup_borough,
    COALESCE(NULLIF(TRIM(CAST(pickup_zone AS STRING)), ''), 'Unknown') AS pickup_zone,
    COUNT(*) AS trip_count
FROM cityride_trips
GROUP BY
    COALESCE(NULLIF(TRIM(CAST(pickup_borough AS STRING)), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(CAST(pickup_zone AS STRING)), ''), 'Unknown')
ORDER BY trip_count DESC, pickup_borough ASC, pickup_zone ASC;

-- @name: sql_hourly_demand
SELECT
    CAST(pickup_hour AS INT) AS pickup_hour,
    COUNT(*) AS trip_count
FROM cityride_trips
GROUP BY CAST(pickup_hour AS INT)
ORDER BY pickup_hour ASC NULLS LAST;

-- @name: sql_popular_routes
SELECT
    COALESCE(NULLIF(TRIM(CAST(pickup_borough AS STRING)), ''), 'Unknown') AS pickup_borough,
    COALESCE(NULLIF(TRIM(CAST(pickup_zone AS STRING)), ''), 'Unknown') AS pickup_zone,
    COALESCE(NULLIF(TRIM(CAST(dropoff_borough AS STRING)), ''), 'Unknown') AS dropoff_borough,
    COALESCE(NULLIF(TRIM(CAST(dropoff_zone AS STRING)), ''), 'Unknown') AS dropoff_zone,
    COUNT(*) AS trip_count
FROM cityride_trips
GROUP BY
    COALESCE(NULLIF(TRIM(CAST(pickup_borough AS STRING)), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(CAST(pickup_zone AS STRING)), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(CAST(dropoff_borough AS STRING)), ''), 'Unknown'),
    COALESCE(NULLIF(TRIM(CAST(dropoff_zone AS STRING)), ''), 'Unknown')
ORDER BY
    trip_count DESC,
    pickup_borough ASC,
    pickup_zone ASC,
    dropoff_borough ASC,
    dropoff_zone ASC;

-- @name: sql_payment_type_summary
SELECT
    payment_type,
    COUNT(*) AS trip_count,
    CASE
        WHEN (SELECT COUNT(*) FROM cityride_trips) > 0
            THEN CAST(
                ROUND(
                    (COUNT(*) * 100.0) / (SELECT COUNT(*) FROM cityride_trips),
                    2
                ) AS DOUBLE
            )
        ELSE CAST(0.0 AS DOUBLE)
    END AS trip_percentage
FROM cityride_trips
GROUP BY payment_type
ORDER BY trip_count DESC, payment_type ASC NULLS LAST;
