
from pyspark.sql import SparkSession

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("Export_Payment_Visualization")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE_PATH = (
    "hdfs://namenode:8020/user/hadoop/processed/"
)

# =====================================================
# 2. EXPORT CONFIGURATION
# =====================================================

datasets = {
    "payment_summary": "yellow_taxi_payment_summary",
    "payment_distribution": "yellow_taxi_payment_distribution",
    "regular_payment": "yellow_taxi_regular_payment_comparison",
    "financial_quality": "yellow_taxi_payment_financial_quality"
}

# =====================================================
# 3. EXPORT PARQUET TO CSV
# =====================================================

try:
    for csv_name, parquet_name in datasets.items():

        input_path = BASE_PATH + parquet_name
        output_path = BASE_PATH + "csv_" + csv_name

        print(f"\n========== EXPORT {csv_name.upper()} ==========")

        df = spark.read.parquet(input_path)

        print("Total rows:", df.count())
        print("Columns:", df.columns)

        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(output_path)
        )

        print("CSV saved:", output_path)

    print("\n========== EXPORT COMPLETED ==========")

finally:
    spark.stop()
