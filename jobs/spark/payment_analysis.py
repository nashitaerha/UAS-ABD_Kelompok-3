
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    count,
    sum as spark_sum,
    avg,
    round as spark_round,
    min as spark_min,
    max as spark_max
)

# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Payment_Analysis")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

INPUT_PATH = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_tripdata_cleaned_v2"
)

OUTPUT_BASE = (
    "hdfs://namenode:8020/user/hadoop/processed/"
)

# ============================================================
# 2. LOAD DATA
# ============================================================

try:
    df = spark.read.parquet(INPUT_PATH)

    print("\n========== DATASET ==========")
    print(f"Total trips: {df.count():,}")

    # ========================================================
    # 3. PAYMENT TYPE MAPPING
    # ========================================================

    df = df.withColumn(
        "payment_method",
        when(col("payment_type") == 0, "Flex Fare")
        .when(col("payment_type") == 1, "Credit Card")
        .when(col("payment_type") == 2, "Cash")
        .when(col("payment_type") == 3, "No Charge")
        .when(col("payment_type") == 4, "Dispute")
        .when(col("payment_type") == 5, "Unknown")
        .when(col("payment_type") == 6, "Voided Trip")
        .otherwise("Unmapped")
    )

    # ========================================================
    # 4. PAYMENT SUMMARY
    # ========================================================

    print("\n========== PAYMENT METHOD SUMMARY ==========")

    payment_summary = (
        df.groupBy("payment_type", "payment_method")
        .agg(
            count("*").alias("total_trips"),

            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_amount_sum"),

            spark_round(
                avg("total_amount"), 2
            ).alias("avg_total_amount"),

            spark_round(
                avg("fare_amount"), 2
            ).alias("avg_fare_amount"),

            spark_round(
                avg("tip_amount"), 2
            ).alias("avg_tip_amount"),

            spark_round(
                avg("trip_distance"), 2
            ).alias("avg_trip_distance"),

            spark_round(
                avg("duration_minutes"), 2
            ).alias("avg_duration_minutes"),

            spark_sum(
                when(col("total_amount") > 0, 1).otherwise(0)
            ).alias("positive_amount_trips"),

            spark_sum(
                when(col("total_amount") < 0, 1).otherwise(0)
            ).alias("negative_amount_trips"),

            spark_sum(
                when(col("total_amount") == 0, 1).otherwise(0)
            ).alias("zero_amount_trips")
        )
        .orderBy("payment_type")
    )

    payment_summary.show(truncate=False, n=20)

    # ========================================================
    # 5. PAYMENT DISTRIBUTION
    # ========================================================

    print("\n========== PAYMENT DISTRIBUTION ==========")

    total_trips = df.count()

    payment_distribution = (
        payment_summary
        .withColumn(
            "trip_percentage",
            spark_round(
                col("total_trips") / total_trips * 100, 2
            )
        )
        .select(
            "payment_type",
            "payment_method",
            "total_trips",
            "trip_percentage"
        )
        .orderBy("payment_type")
    )

    payment_distribution.show(truncate=False)

    # ========================================================
    # 6. CREDIT CARD VS CASH
    # ========================================================

    print("\n========== CREDIT CARD VS CASH ==========")

    regular_payment = (
        df.filter(col("payment_type").isin(1, 2))
        .groupBy("payment_method")
        .agg(
            count("*").alias("total_trips"),

            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_amount_sum"),

            spark_round(
                avg("total_amount"), 2
            ).alias("avg_total_amount"),

            spark_round(
                avg("fare_amount"), 2
            ).alias("avg_fare_amount"),

            spark_round(
                avg("tip_amount"), 2
            ).alias("avg_tip_amount"),

            spark_round(
                avg("trip_distance"), 2
            ).alias("avg_trip_distance"),

            spark_round(
                avg("duration_minutes"), 2
            ).alias("avg_duration_minutes")
        )
        .orderBy("payment_method")
    )

    regular_payment.show(truncate=False)

    # ========================================================
    # 7. PAYMENT TYPE FINANCIAL QUALITY
    # ========================================================

    print("\n========== FINANCIAL TRANSACTION PATTERNS ==========")

    financial_quality = (
        df.groupBy("payment_type", "payment_method")
        .agg(
            count("*").alias("total_trips"),

            spark_sum(
                when(col("fare_amount") < 0, 1).otherwise(0)
            ).alias("negative_fare_trips"),

            spark_sum(
                when(col("tip_amount") < 0, 1).otherwise(0)
            ).alias("negative_tip_trips"),

            spark_sum(
                when(col("total_amount") < 0, 1).otherwise(0)
            ).alias("negative_total_amount_trips"),

            spark_round(
                spark_min("total_amount"), 2
            ).alias("minimum_total_amount"),

            spark_round(
                spark_max("total_amount"), 2
            ).alias("maximum_total_amount")
        )
        .orderBy("payment_type")
    )

    financial_quality.show(truncate=False)

    # ========================================================
    # 8. SAVE RESULTS TO HDFS
    # ========================================================

    print("\n========== SAVE OUTPUT ==========")

    outputs = [
        (
            payment_summary,
            OUTPUT_BASE + "yellow_taxi_payment_summary"
        ),
        (
            payment_distribution,
            OUTPUT_BASE + "yellow_taxi_payment_distribution"
        ),
        (
            regular_payment,
            OUTPUT_BASE + "yellow_taxi_regular_payment_comparison"
        ),
        (
            financial_quality,
            OUTPUT_BASE + "yellow_taxi_payment_financial_quality"
        )
    ]

    for result_df, output_path in outputs:
        result_df.write.mode("overwrite").parquet(output_path)
        print(f"Saved: {output_path}")

    print("\n========== PAYMENT ANALYSIS COMPLETED ==========")

finally:
    spark.stop()
