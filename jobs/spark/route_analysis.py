
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    broadcast,
    when,
    upper,
    coalesce,
    lit
)

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Route_Analysis")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 2. READ DATA FROM HDFS
# =====================================================

trip_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_tripdata_cleaned_v2"
)

zone_path = (
    "hdfs://namenode:8020/user/hadoop/raw/"
    "taxi_zone_lookup.csv"
)

trips = spark.read.parquet(trip_path)

zones = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(zone_path)
)

print("========== DATASET ==========")
print("Total trips:", trips.count())
print("Total zones:", zones.count())

# =====================================================
# 3. JOIN PICKUP AND DROPOFF ZONES
# =====================================================

pickup_zones = zones.select(
    col("LocationID").alias("PULocationID"),
    col("Borough").alias("pickup_borough"),
    col("Zone").alias("pickup_zone")
)

dropoff_zones = zones.select(
    col("LocationID").alias("DOLocationID"),
    col("Borough").alias("dropoff_borough"),
    col("Zone").alias("dropoff_zone")
)

route_data = (
    trips
    .join(broadcast(pickup_zones), "PULocationID", "left")
    .join(broadcast(dropoff_zones), "DOLocationID", "left")
)

print("\n========== ROUTE DATA ==========")
print("Joined rows:", route_data.count())

# =====================================================
# 4. IDENTIFY AIRPORT LOCATIONS
# =====================================================

pickup_zone_upper = upper(
    coalesce(col("pickup_zone"), lit(""))
)

dropoff_zone_upper = upper(
    coalesce(col("dropoff_zone"), lit(""))
)

# Identify JFK
is_jfk_pickup = pickup_zone_upper == "JFK AIRPORT"
is_jfk_dropoff = dropoff_zone_upper == "JFK AIRPORT"

# Identify EWR using both Borough and Zone name
is_ewr_pickup = (
    (upper(col("pickup_borough")) == "EWR") |
    pickup_zone_upper.isin("EWR", "NEWARK AIRPORT")
)

is_ewr_dropoff = (
    (upper(col("dropoff_borough")) == "EWR") |
    dropoff_zone_upper.isin("EWR", "NEWARK AIRPORT")
)

# Identify LaGuardia
is_lga_pickup = pickup_zone_upper == "LAGUARDIA AIRPORT"
is_lga_dropoff = dropoff_zone_upper == "LAGUARDIA AIRPORT"

# Create airport codes
route_data = (
    route_data
    .withColumn(
        "pickup_airport",
        when(is_jfk_pickup, "JFK")
        .when(is_ewr_pickup, "EWR")
        .when(is_lga_pickup, "LGA")
    )
    .withColumn(
        "dropoff_airport",
        when(is_jfk_dropoff, "JFK")
        .when(is_ewr_dropoff, "EWR")
        .when(is_lga_dropoff, "LGA")
    )
)

# =====================================================
# 5. CLASSIFY ROUTE CATEGORIES
# =====================================================

nyc_boroughs = [
    "Manhattan",
    "Queens",
    "Brooklyn",
    "Bronx",
    "Staten Island"
]

is_nyc_pickup = col("pickup_borough").isin(nyc_boroughs)
is_nyc_dropoff = col("dropoff_borough").isin(nyc_boroughs)

pickup_airport = col("pickup_airport")
dropoff_airport = col("dropoff_airport")

has_airport_pickup = pickup_airport.isNotNull()
has_airport_dropoff = dropoff_airport.isNotNull()

route_data = route_data.withColumn(
    "route_category",

    when(
        has_airport_pickup &
        has_airport_dropoff &
        (pickup_airport != dropoff_airport),
        "Airport-to-Airport"
    )

    .when(
        has_airport_pickup &
        has_airport_dropoff &
        (pickup_airport == dropoff_airport),
        "Same-airport"
    )

    .when(pickup_airport == "JFK", "From JFK")
    .when(dropoff_airport == "JFK", "To JFK")

    .when(pickup_airport == "EWR", "From EWR")
    .when(dropoff_airport == "EWR", "To EWR")

    .when(pickup_airport == "LGA", "From LGA")
    .when(dropoff_airport == "LGA", "To LGA")

    .when(
        is_nyc_pickup & is_nyc_dropoff,
        "Intra-city"
    )

    .otherwise("Other / Unknown")
)

route_data.createOrReplaceTempView("taxi_routes")

print("\n========== ROUTE CATEGORY VALIDATION ==========")

route_data.groupBy("route_category") \
    .count() \
    .orderBy(col("count").desc()) \
    .show(truncate=False)

# =====================================================
# 6. ROUTE AGGREGATION
# =====================================================

route_summary = spark.sql("""
    SELECT
        PULocationID,
        DOLocationID,
        pickup_borough,
        pickup_zone,
        dropoff_borough,
        dropoff_zone,

        COUNT(*) AS total_trips,

        ROUND(SUM(total_amount), 2) AS total_revenue,

        ROUND(AVG(total_amount), 2)
            AS avg_revenue_per_trip,

        ROUND(AVG(tip_amount), 2)
            AS avg_tip,

        ROUND(AVG(trip_distance), 2)
            AS avg_distance,

        ROUND(SUM(trip_distance), 2)
            AS total_distance,

        ROUND(
            SUM(total_amount) /
            NULLIF(SUM(trip_distance), 0),
            2
        ) AS revenue_per_mile

    FROM taxi_routes

    WHERE PULocationID IS NOT NULL
      AND DOLocationID IS NOT NULL

    GROUP BY
        PULocationID,
        DOLocationID,
        pickup_borough,
        pickup_zone,
        dropoff_borough,
        dropoff_zone
""")

route_summary.createOrReplaceTempView("route_summary")

# =====================================================
# 7. ANALYSIS 1: TOP ROUTES BY TRIP VOLUME
# =====================================================

print("\n========== TOP 10 ROUTES BY TRIP VOLUME ==========")

spark.sql("""
    SELECT *
    FROM route_summary
    ORDER BY total_trips DESC
    LIMIT 10
""").show(truncate=False)

# =====================================================
# 8. ANALYSIS 2: TOP ROUTES BY TOTAL REVENUE
# =====================================================

print("\n========== TOP 10 ROUTES BY TOTAL REVENUE ==========")

spark.sql("""
    SELECT *
    FROM route_summary
    ORDER BY total_revenue DESC
    LIMIT 10
""").show(truncate=False)

# =====================================================
# 9. ANALYSIS 3: TOP ROUTES BY REVENUE PER MILE
# =====================================================

print("\n========== TOP 10 ROUTES BY REVENUE PER MILE ==========")

spark.sql("""
    SELECT *
    FROM route_summary

    WHERE revenue_per_mile IS NOT NULL
      AND avg_distance >= 1
      AND total_trips >= 100

    ORDER BY revenue_per_mile DESC
    LIMIT 10
""").show(truncate=False)

# =====================================================
# 10. ANALYSIS 4: TOP ROUTES BY AVERAGE TIP
# =====================================================

print("\n========== TOP 10 ROUTES BY AVERAGE TIP ==========")

spark.sql("""
    SELECT *
    FROM route_summary

    WHERE total_trips >= 100

    ORDER BY avg_tip DESC
    LIMIT 10
""").show(truncate=False)

# =====================================================
# 11. ANALYSIS 5: JFK/EWR VS INTRA-CITY
# =====================================================

print("\n========== JFK/EWR VS INTRA-CITY ANALYSIS ==========")

airport_comparison = spark.sql("""
    SELECT
        CASE
            WHEN pickup_airport IN ('JFK', 'EWR')
              OR dropoff_airport IN ('JFK', 'EWR')
                THEN 'JFK/EWR'

            WHEN pickup_airport = 'LGA'
              OR dropoff_airport = 'LGA'
                THEN 'Other airport-related (LGA)'

            WHEN route_category = 'Intra-city'
                THEN 'Intra-city'

            ELSE 'Other / Unknown'
        END AS comparison_group,

        COUNT(*) AS total_trips,

        ROUND(SUM(total_amount), 2) AS total_revenue,

        ROUND(AVG(total_amount), 2)
            AS avg_revenue_per_trip,

        ROUND(AVG(tip_amount), 2) AS avg_tip,

        ROUND(AVG(trip_distance), 2) AS avg_distance,

        ROUND(
            SUM(total_amount) /
            NULLIF(SUM(trip_distance), 0),
            2
        ) AS revenue_per_mile

    FROM taxi_routes

    GROUP BY comparison_group

    ORDER BY total_trips DESC
""")

airport_comparison.show(truncate=False)

# =====================================================
# 12. ANALYSIS 6: DETAILED AIRPORT ROUTES
# =====================================================

print("\n========== DETAILED JFK/EWR ROUTE ANALYSIS ==========")

airport_routes = spark.sql("""
    SELECT
        route_category,
        pickup_airport,
        dropoff_airport,
        pickup_zone,
        dropoff_zone,

        COUNT(*) AS total_trips,

        ROUND(SUM(total_amount), 2) AS total_revenue,

        ROUND(AVG(total_amount), 2)
            AS avg_revenue_per_trip,

        ROUND(AVG(tip_amount), 2) AS avg_tip,

        ROUND(AVG(trip_distance), 2) AS avg_distance,

        ROUND(
            SUM(total_amount) /
            NULLIF(SUM(trip_distance), 0),
            2
        ) AS revenue_per_mile

    FROM taxi_routes

    WHERE route_category IN (
        'Airport-to-Airport',
        'Same-airport',
        'From JFK',
        'To JFK',
        'From EWR',
        'To EWR'
    )

    GROUP BY
        route_category,
        pickup_airport,
        dropoff_airport,
        pickup_zone,
        dropoff_zone

    ORDER BY total_trips DESC
""")

airport_routes.show(50, truncate=False)

# =====================================================
# 13. ANALYSIS 7: RATECODEID DISTRIBUTION
# =====================================================

print("\n========== RATECODEID DISTRIBUTION ==========")

ratecode_distribution = spark.sql("""
    SELECT
        COALESCE(
            CAST(RatecodeID AS STRING),
            'Unknown'
        ) AS ratecode_id,

        COUNT(*) AS total_trips,

        ROUND(SUM(total_amount), 2) AS total_revenue,

        ROUND(AVG(total_amount), 2)
            AS avg_revenue_per_trip,

        ROUND(AVG(trip_distance), 2) AS avg_distance

    FROM taxi_routes

    GROUP BY RatecodeID

    ORDER BY total_trips DESC
""")

ratecode_distribution.show(truncate=False)

# =====================================================
# 14. ANALYSIS 8: RATECODEID BY ROUTE CATEGORY
# =====================================================

print("\n========== RATECODEID BY ROUTE CATEGORY ==========")

ratecode_by_route = spark.sql("""
    SELECT
        route_category,

        COALESCE(
            CAST(RatecodeID AS STRING),
            'Unknown'
        ) AS ratecode_id,

        COUNT(*) AS total_trips,

        ROUND(SUM(total_amount), 2) AS total_revenue,

        ROUND(AVG(total_amount), 2)
            AS avg_revenue_per_trip

    FROM taxi_routes

    GROUP BY
        route_category,
        RatecodeID

    ORDER BY
        route_category,
        total_trips DESC
""")

ratecode_by_route.show(100, truncate=False)

# =====================================================
# 15. ANALYSIS 9: JFK/EWR VS INTRA-CITY RATECODE
# =====================================================

print("\n========== JFK/EWR VS INTRA-CITY RATECODE ==========")

airport_ratecode = spark.sql("""
    SELECT
        CASE
            WHEN pickup_airport IN ('JFK', 'EWR')
              OR dropoff_airport IN ('JFK', 'EWR')
                THEN 'JFK/EWR'

            WHEN route_category = 'Intra-city'
                THEN 'Intra-city'
        END AS comparison_group,

        COALESCE(
            CAST(RatecodeID AS STRING),
            'Unknown'
        ) AS ratecode_id,

        COUNT(*) AS total_trips,

        ROUND(SUM(total_amount), 2) AS total_revenue,

        ROUND(AVG(total_amount), 2)
            AS avg_revenue_per_trip,

        ROUND(AVG(trip_distance), 2) AS avg_distance

    FROM taxi_routes

    WHERE (
        pickup_airport IN ('JFK', 'EWR')
        OR dropoff_airport IN ('JFK', 'EWR')
        OR route_category = 'Intra-city'
    )

    GROUP BY
        comparison_group,
        RatecodeID

    ORDER BY
        comparison_group,
        total_trips DESC
""")

airport_ratecode.show(100, truncate=False)

# =====================================================
# 16. SAVE ROUTE SUMMARY TO HDFS
# =====================================================

output_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_taxi_route_summary"
)

route_summary.write.mode("overwrite").parquet(output_path)

print("\n========== SAVE OUTPUT ==========")
print("Route summary saved to:", output_path)

print("\n========== PROCESS COMPLETED ==========")

spark.stop()
