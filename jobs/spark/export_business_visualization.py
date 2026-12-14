
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Export_Business_Visualization")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BASE = "hdfs://namenode:8020/user/hadoop/processed/"

EXPORTS = {
    "borough_demand": "visualization_borough_demand",
    "top_zones": "yellow_taxi_zone_summary",
    "top_revenue_zones": "visualization_top_revenue_zones",
    "hourly_day_demand": "visualization_hourly_day_demand",
    "borough_day_demand": "visualization_borough_day_demand",
    "average_daily_demand": "visualization_average_daily_demand"
}

try:
    for filename, source in EXPORTS.items():

        input_path = BASE + source
        output_path = BASE + "csv_visualization_" + filename

        print(f"\nExporting: {source}")

        df = spark.read.parquet(input_path)

        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(output_path)
        )

        print("Rows:", df.count())
        print("Saved:", output_path)

    print("\n========== EXPORT COMPLETED ==========")

finally:
    spark.stop()
