
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    log1p,
    coalesce,
    lit
)

from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_KMeans_Evaluation")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 2. READ DATA FROM HDFS
# =====================================================

trip_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_tripdata_cleaned"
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

print("========== DATA INFORMATION ==========")
print("Total trips:", trips.count())
print("Total zones:", zones.count())

# =====================================================
# 3. AGGREGATE BY PICKUP ZONE
# =====================================================

zone_agg = (
    trips
    .groupBy("PULocationID")
    .agg(
        count("*").alias("total_trips"),
        sum("total_amount").alias("total_revenue"),
        avg("total_amount").alias("avg_revenue_per_trip"),
        avg("trip_distance").alias("avg_distance"),
        avg("tip_amount").alias("avg_tip")
    )
)

zone_data = (
    zones
    .join(
        zone_agg,
        zones.LocationID == zone_agg.PULocationID,
        "left"
    )
    .select(
        "LocationID",
        "Borough",
        "Zone",
        coalesce(col("total_trips"), lit(0)).alias("total_trips"),
        coalesce(col("total_revenue"), lit(0.0)).alias("total_revenue"),
        coalesce(col("avg_revenue_per_trip"), lit(0.0)).alias("avg_revenue_per_trip"),
        coalesce(col("avg_distance"), lit(0.0)).alias("avg_distance"),
        coalesce(col("avg_tip"), lit(0.0)).alias("avg_tip")
    )
)

# Exclude zones without observed trips
active_zones = zone_data.filter(col("total_trips") > 0)

print("\n========== ZONE FILTERING ==========")
print("Total zones:", zone_data.count())
print("Active zones:", active_zones.count())
print("Zones without trips:", zone_data.filter(col("total_trips") == 0).count())

# =====================================================
# 4. FEATURE TRANSFORMATION
# =====================================================

zone_features = (
    active_zones
    .withColumn("log_total_trips", log1p(col("total_trips")))
    .withColumn("log_total_revenue", log1p(col("total_revenue")))
)

feature_columns = [
    "log_total_trips",
    "log_total_revenue",
    "avg_revenue_per_trip",
    "avg_distance",
    "avg_tip"
]

assembler = VectorAssembler(
    inputCols=feature_columns,
    outputCol="raw_features"
)

assembled_data = assembler.transform(zone_features)

scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="features",
    withStd=True,
    withMean=True
)

scaler_model = scaler.fit(assembled_data)
scaled_data = scaler_model.transform(assembled_data).cache()

# =====================================================
# 5. EVALUATE DIFFERENT K VALUES
# =====================================================

evaluator = ClusteringEvaluator(
    featuresCol="features",
    predictionCol="cluster",
    metricName="silhouette"
)

k_values = [2, 3, 4, 5, 6]

results = []

print("\n========== K-MEANS EVALUATION ==========")

for k in k_values:

    print("\nTesting K =", k)

    kmeans = KMeans(
        k=k,
        seed=42,
        maxIter=50,
        featuresCol="features",
        predictionCol="cluster"
    )

    model = kmeans.fit(scaled_data)
    predictions = model.transform(scaled_data).cache()

    silhouette = evaluator.evaluate(predictions)

    print("Silhouette Score:", round(silhouette, 4))

    print("Cluster Distribution:")
    predictions.groupBy("cluster").count().orderBy("cluster").show()

    results.append((k, silhouette))

    predictions.unpersist()

# =====================================================
# 6. COMPARE RESULTS
# =====================================================

print("\n========== FINAL COMPARISON ==========")
print("{:<10} {:<20}".format("K", "Silhouette Score"))

for k, score in results:
    print("{:<10} {:.4f}".format(k, score))

best_k, best_score = max(results, key=lambda x: x[1])

print("\nBest K based on Silhouette Score:", best_k)
print("Best Silhouette Score:", round(best_score, 4))

# =====================================================
# 7. CLEAN UP
# =====================================================

scaled_data.unpersist()
spark.stop()

print("\n========== EVALUATION COMPLETED ==========")
