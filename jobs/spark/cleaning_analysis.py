
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ============================================================
# CONFIGURATION
# ============================================================

INPUT_PATH = (
    "hdfs://namenode:8020/user/hadoop/raw/"
    "yellow_tripdata_2024-01.parquet"
)

# New output path: preserve the previous cleaned dataset
OUTPUT_PATH = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_tripdata_cleaned_v2"
)

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Final_Data_Cleaning")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def print_count(label, value):
    print(f"{label}: {value:,}")


try:
    # --------------------------------------------------------
    # 1. LOAD RAW DATA
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("1. LOADING RAW DATA")
    print("=" * 70)

    df = spark.read.parquet(INPUT_PATH)

    initial_count = df.count()
    print_count("Initial records", initial_count)

    # --------------------------------------------------------
    # 2. DATA TYPE AND DURATION CALCULATION
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("2. CALCULATING TRIP DURATION AND SPEED")
    print("=" * 70)

    df = (
        df
        .withColumn(
            "duration_minutes",
            (
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime")
            ) / 60.0
        )
        .withColumn(
            "speed_mph",
            F.when(
                F.col("duration_minutes") > 0,
                F.col("trip_distance")
                / (F.col("duration_minutes") / 60.0)
            )
        )
    )

    # --------------------------------------------------------
    # 3. FILTER INVALID TIMESTAMPS AND DURATION
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("3. FILTERING INVALID TIMESTAMPS AND DURATION")
    print("=" * 70)

    before = df.count()

    df = df.filter(
        F.col("tpep_pickup_datetime").isNotNull()
        & F.col("tpep_dropoff_datetime").isNotNull()
        & F.col("duration_minutes").isNotNull()
        & (F.col("duration_minutes") > 0)
    )

    after = df.count()

    print_count("Removed records", before - after)
    print_count("Remaining records", after)

    # --------------------------------------------------------
    # 4. FILTER INVALID TRIP DISTANCE
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("4. FILTERING INVALID TRIP DISTANCE")
    print("=" * 70)

    before = df.count()

    df = df.filter(
        F.col("trip_distance").isNotNull()
        & (F.col("trip_distance") >= 0)
        & (F.col("trip_distance") <= 1000)
    )

    after = df.count()

    print_count("Removed records", before - after)
    print_count("Remaining records", after)

    # --------------------------------------------------------
    # 5. FILTER UNREALISTIC SPEED
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("5. FILTERING UNREALISTIC SPEED")
    print("=" * 70)

    before = df.count()

    df = df.filter(
        F.col("speed_mph").isNotNull()
        & (F.col("speed_mph") <= 100)
    )

    after = df.count()

    print_count("Removed records", before - after)
    print_count("Remaining records", after)

    # --------------------------------------------------------
    # 6. FILTER OUTSIDE JANUARY 2024
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("6. FILTERING OUTSIDE JANUARY 2024")
    print("=" * 70)

    before = df.count()

    df = df.filter(
        (F.col("tpep_pickup_datetime") >= F.lit("2024-01-01"))
        & (F.col("tpep_pickup_datetime") < F.lit("2024-02-01"))
    )

    after = df.count()

    print_count("Removed records", before - after)
    print_count("Remaining records", after)

    # --------------------------------------------------------
    # 7. ADD ANOMALY FLAGS
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("7. ADDING ANOMALY FLAGS")
    print("=" * 70)

    # Zero-distance trips are retained and flagged.
    df = df.withColumn(
        "zero_distance_anomaly",
        F.when(F.col("trip_distance") == 0, 1).otherwise(0)
    )

    # Negative financial values are retained and flagged.
    df = df.withColumn(
        "negative_financial_anomaly",
        F.when(
            (F.col("fare_amount") < 0)
            | (F.col("total_amount") < 0)
            | (F.col("tip_amount") < 0),
            1
        ).otherwise(0)
    )

    # Long-duration trips are retained and flagged.
    df = df.withColumn(
        "long_duration_anomaly",
        F.when(F.col("duration_minutes") > 180, 1).otherwise(0)
    )

    # Zero passenger count:
    # NULL remains 0 in this flag because it is not confirmed
    # to be a zero-passenger trip.
    df = df.withColumn(
        "zero_passenger_anomaly",
        F.when(F.col("passenger_count") == 0, 1).otherwise(0)
    )

    # Unknown ratecode:
    # NULL is preserved in the original column and not classified
    # as RatecodeID 99.
    df = df.withColumn(
        "unknown_ratecode",
        F.when(F.col("RatecodeID") == 99, 1).otherwise(0)
    )

    # --------------------------------------------------------
    # 8. ROUND CALCULATED VALUES
    # --------------------------------------------------------
    df = (
        df
        .withColumn(
            "duration_minutes",
            F.round("duration_minutes", 2)
        )
        .withColumn(
            "speed_mph",
            F.round("speed_mph", 2)
        )
    )

    # --------------------------------------------------------
    # 9. FINAL DATA QUALITY SUMMARY
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("9. FINAL DATA QUALITY SUMMARY")
    print("=" * 70)

    final_count = df.count()

    print_count("Initial records", initial_count)
    print_count("Final records", final_count)
    print_count("Removed records", initial_count - final_count)

    retention = (
        final_count / initial_count * 100
        if initial_count > 0 else 0
    )

    print(f"Retention rate: {retention:.2f}%")

    anomaly_summary = df.agg(
        F.sum("zero_distance_anomaly").alias("zero_distance"),
        F.sum("negative_financial_anomaly").alias("negative_financial"),
        F.sum("long_duration_anomaly").alias("long_duration"),
        F.sum("zero_passenger_anomaly").alias("zero_passenger"),
        F.sum("unknown_ratecode").alias("unknown_ratecode")
    )

    anomaly_summary.show(truncate=False)

    # --------------------------------------------------------
    # 10. SAVE CLEANED DATA
    # --------------------------------------------------------
    print("\n" + "=" * 70)
    print("10. SAVING CLEANED DATA")
    print("=" * 70)

    df.write.mode("overwrite").parquet(OUTPUT_PATH)

    print("Cleaning completed successfully.")
    print(f"Output path: {OUTPUT_PATH}")

    print("\nFinal schema:")
    df.printSchema()

finally:
    spark.stop()
