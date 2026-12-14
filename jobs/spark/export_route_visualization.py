
from pyspark.sql import SparkSession

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("Export_Route_Visualization")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 2. READ ROUTE SUMMARY FROM HDFS
# =====================================================

input_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_taxi_route_summary"
)

route_summary = spark.read.parquet(input_path)

print("========== ROUTE SUMMARY ==========")
print("Total rows:", route_summary.count())
route_summary.printSchema()

# =====================================================
# 3. EXPORT TO CSV
# =====================================================

output_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "csv_route_summary"
)

(
    route_summary
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(output_path)
)

print("\nCSV exported successfully!")
print("Output:", output_path)

spark.stop()
