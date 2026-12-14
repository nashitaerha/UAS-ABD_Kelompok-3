
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    sum,
    avg,
    round as spark_round
)

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("Export_Cluster_Visualization_V3")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 2. READ CLUSTERING RESULTS
# =====================================================

input_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_taxi_zone_clusters_v3"
)

df = spark.read.parquet(input_path)

print("Total clustered zones:", df.count())

# =====================================================
# 3. CLUSTER SUMMARY
# =====================================================

summary = (
    df.groupBy("cluster")
    .agg(
        count("*").alias("total_zones"),
        sum("total_trips").alias("total_trips"),
        avg("total_trips").alias("avg_trips_per_zone"),
        avg("avg_revenue_per_trip").alias("avg_revenue_per_trip"),
        avg("avg_distance").alias("avg_distance"),
        avg("avg_tip").alias("avg_tip")
    )
    .select(
        "cluster",
        "total_zones",
        "total_trips",
        spark_round("avg_trips_per_zone", 2).alias("avg_trips_per_zone"),
        spark_round("avg_revenue_per_trip", 2).alias("avg_revenue_per_trip"),
        spark_round("avg_distance", 2).alias("avg_distance"),
        spark_round("avg_tip", 2).alias("avg_tip")
    )
    .orderBy("cluster")
)

print("\n========== CLUSTER SUMMARY ==========")
summary.show(truncate=False)

# =====================================================
# 4. EXPORT SUMMARY TO HDFS AS CSV
# =====================================================

summary_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "visualization_cluster_summary_v3"
)

summary.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(summary_path)

# =====================================================
# 5. EXPORT ZONE-LEVEL DATA TO HDFS AS CSV
# =====================================================

zone_data = df.select(
    "LocationID",
    "Borough",
    "Zone",
    "total_trips",
    "total_revenue",
    "avg_revenue_per_trip",
    "avg_distance",
    "avg_tip",
    "cluster"
).orderBy("cluster", "LocationID")

zone_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "visualization_zone_data_v3"
)

zone_data.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(zone_path)

# =====================================================
# 6. COMPLETION
# =====================================================

print("\n========== EXPORT COMPLETED ==========")
print("Summary:", summary_path)
print("Zone data:", zone_path)

spark.stop()
