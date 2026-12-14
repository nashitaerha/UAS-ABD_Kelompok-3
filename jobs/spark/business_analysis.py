
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    avg,
    sum as spark_sum,
    round as spark_round,
    desc,
    hour,
    dayofweek,
    when,
    to_date
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number


# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Business_Analysis")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# =====================================================
# 2. OUTPUT PATHS
# =====================================================

BASE_OUTPUT = "hdfs://namenode:8020/user/hadoop/processed/"

OUTPUT_PATHS = {
    "borough_demand": BASE_OUTPUT + "visualization_borough_demand",
    "top_zones": BASE_OUTPUT + "yellow_taxi_zone_summary",
    "top_revenue_zones": BASE_OUTPUT + "visualization_top_revenue_zones",
    "hourly_day_demand": BASE_OUTPUT + "visualization_hourly_day_demand",
    "borough_day_demand": BASE_OUTPUT + "visualization_borough_day_demand",
    "average_daily_demand": BASE_OUTPUT + "visualization_average_daily_demand"
}


def save_parquet(dataframe, output_path, description):
    """
    Save an analysis result as Parquet in HDFS.
    """
    (
        dataframe.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"[SAVED] {description}: {output_path}")


try:

    # =====================================================
    # 3. READ DATA FROM HDFS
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
    # 4. JOIN TRIPS WITH PICKUP ZONE
    # =====================================================

    pickup_zones = zones.select(
        col("LocationID").alias("PULocationID"),
        col("Borough").alias("pickup_borough"),
        col("Zone").alias("pickup_zone")
    )

    df = trips.join(
        pickup_zones,
        on="PULocationID",
        how="left"
    )


    # =====================================================
    # 5. CLASSIFY WEEKDAY AND WEEKEND
    # =====================================================

    df = (
        df
        .withColumn(
            "day_type",
            when(
                dayofweek(col("tpep_pickup_datetime")).isin(1, 7),
                "Weekend"
            ).otherwise("Weekday")
        )
        .withColumn(
            "pickup_hour",
            hour(col("tpep_pickup_datetime"))
        )
        .withColumn(
            "pickup_date",
            to_date(col("tpep_pickup_datetime"))
        )
    )

    print("\n========== JOIN VALIDATION ==========")
    print("Joined rows:", df.count())

    df.createOrReplaceTempView("taxi_business")


    # =====================================================
    # 6. ANALYSIS 1: PICKUP DEMAND BY BOROUGH
    # =====================================================

    print("\n========== PICKUP DEMAND BY BOROUGH ==========")

    borough_demand = (
        df.groupBy("pickup_borough")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue")
        )
        .orderBy(desc("total_trips"))
    )

    borough_demand.show(truncate=False)


    # =====================================================
    # 7. ANALYSIS 2: TOP 10 PICKUP ZONES
    # =====================================================

    print("\n========== TOP 10 PICKUP ZONES ==========")

    top_zones = (
        df.groupBy(
            "PULocationID",
            "pickup_borough",
            "pickup_zone"
        )
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue"),
            spark_round(
                avg("total_amount"), 2
            ).alias("avg_revenue"),
            spark_round(
                avg("trip_distance"), 2
            ).alias("avg_distance"),
            spark_round(
                avg("tip_amount"), 2
            ).alias("avg_tip")
        )
        .orderBy(desc("total_trips"))
    )

    top_zones.show(10, truncate=False)


    # =====================================================
    # 8. ANALYSIS 3: TOP 10 ZONES BY REVENUE
    # =====================================================

    print("\n========== TOP 10 ZONES BY REVENUE ==========")

    top_revenue_zones = (
        df.groupBy(
            "PULocationID",
            "pickup_borough",
            "pickup_zone"
        )
        .agg(
            spark_sum("total_amount").alias("total_revenue"),
            count("*").alias("total_trips")
        )
        .orderBy(desc("total_revenue"))
    )

    top_revenue_zones.show(10, truncate=False)


    # =====================================================
    # 9. ANALYSIS 4: HOURLY PICKUP DEMAND BY BOROUGH
    # SPARK SQL
    # =====================================================

    print("\n========== HOURLY PICKUP DEMAND BY BOROUGH ==========")

    hourly_borough = spark.sql("""
        SELECT
            pickup_borough,
            pickup_hour,
            COUNT(*) AS total_trips,
            ROUND(SUM(total_amount), 2) AS total_revenue
        FROM taxi_business
        GROUP BY pickup_borough, pickup_hour
        ORDER BY pickup_borough, pickup_hour
    """)

    hourly_borough.show(100, truncate=False)


    # =====================================================
    # 10. ANALYSIS 5: WEEKDAY VS WEEKEND DEMAND
    # =====================================================

    print("\n========== WEEKDAY VS WEEKEND DEMAND ==========")

    day_type_demand = (
        df.groupBy("day_type")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue"),
            spark_round(
                avg("total_amount"), 2
            ).alias("avg_revenue_per_trip")
        )
        .orderBy(desc("total_trips"))
    )

    day_type_demand.show(truncate=False)


    # =====================================================
    # 11. ANALYSIS 6: WEEKDAY VS WEEKEND BY BOROUGH
    # =====================================================

    print("\n========== WEEKDAY VS WEEKEND BY BOROUGH ==========")

    borough_day_demand = (
        df.groupBy("pickup_borough", "day_type")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue")
        )
        .orderBy("pickup_borough", "day_type")
    )

    borough_day_demand.show(truncate=False)


    # =====================================================
    # 12. ANALYSIS 7: HOURLY DEMAND BY DAY TYPE
    # =====================================================

    print("\n========== HOURLY DEMAND BY WEEKDAY AND WEEKEND ==========")

    hourly_day_demand = (
        df.groupBy("day_type", "pickup_hour")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                avg("total_amount"), 2
            ).alias("avg_revenue_per_trip")
        )
        .orderBy("day_type", "pickup_hour")
    )

    hourly_day_demand.show(48, truncate=False)


    # =====================================================
    # 13. ANALYSIS 8: TOP 10 PICKUP ZONES BY DAY TYPE
    # =====================================================

    print("\n========== TOP PICKUP ZONES BY WEEKDAY AND WEEKEND ==========")

    zone_day_demand = (
        df.groupBy(
            "day_type",
            "PULocationID",
            "pickup_borough",
            "pickup_zone"
        )
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue")
        )
    )

    zone_rank_window = (
        Window
        .partitionBy("day_type")
        .orderBy(desc("total_trips"))
    )

    top_zone_day = (
        zone_day_demand
        .withColumn(
            "rank",
            row_number().over(zone_rank_window)
        )
        .filter(col("rank") <= 10)
        .orderBy("day_type", "rank")
    )

    top_zone_day.show(20, truncate=False)


    # =====================================================
    # 14. ANALYSIS 9: AVERAGE DAILY TRIPS
    # =====================================================

    print("\n========== AVERAGE DAILY TRIPS: WEEKDAY VS WEEKEND ==========")

    daily_demand = (
        df.groupBy("day_type", "pickup_date")
        .agg(
            count("*").alias("daily_trips"),
            spark_sum("total_amount").alias("daily_revenue")
        )
    )

    average_daily_demand = (
        daily_demand
        .groupBy("day_type")
        .agg(
            spark_sum("daily_trips").alias("total_trips"),
            count("pickup_date").alias("number_of_days"),
            spark_round(
                avg("daily_trips"), 2
            ).alias("avg_trips_per_day"),
            spark_round(
                avg("daily_revenue"), 2
            ).alias("avg_revenue_per_day")
        )
        .orderBy(desc("avg_trips_per_day"))
    )

    average_daily_demand.show(truncate=False)


    # =====================================================
    # 15. SAVE ANALYSIS OUTPUTS AS PARQUET
    # =====================================================

    print("\n========== SAVE VISUALIZATION OUTPUTS ==========")

    save_parquet(
        borough_demand,
        OUTPUT_PATHS["borough_demand"],
        "Pickup demand by Borough"
    )

    save_parquet(
        top_zones,
        OUTPUT_PATHS["top_zones"],
        "Top pickup zones"
    )

    save_parquet(
        top_revenue_zones.limit(10),
        OUTPUT_PATHS["top_revenue_zones"],
        "Top 10 zones by revenue"
    )

    save_parquet(
        hourly_day_demand,
        OUTPUT_PATHS["hourly_day_demand"],
        "Hourly demand by weekday and weekend"
    )

    save_parquet(
        borough_day_demand,
        OUTPUT_PATHS["borough_day_demand"],
        "Weekday vs weekend by Borough"
    )

    save_parquet(
        average_daily_demand,
        OUTPUT_PATHS["average_daily_demand"],
        "Average daily demand"
    )


    # =====================================================
    # 16. PROCESS COMPLETED
    # =====================================================

    print("\n========== PROCESS COMPLETED ==========")
    print("All analysis outputs saved successfully.")


finally:
    spark.stop()
