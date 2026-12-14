
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    log1p,
    coalesce,
    lit,
    greatest,
    least,
    round as spark_round
)

from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

# =====================================================
# 1. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Zone_KMeans_V3")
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

# =====================================================
# 4. SEPARATE LOW-DEMAND ZONES
# =====================================================

MIN_TRIPS = 100

active_zones = zone_data.filter(
    col("total_trips") >= MIN_TRIPS
)

low_demand_zones = zone_data.filter(
    col("total_trips") < MIN_TRIPS
)

print("\n========== ZONE FILTERING ==========")
print("Total zones:", zone_data.count())
print("Zones included in clustering:", active_zones.count())
print("Low-demand zones:", low_demand_zones.count())
print("Minimum trips threshold:", MIN_TRIPS)

print("\nLOW-DEMAND ZONE SAMPLE:")
low_demand_zones.orderBy("total_trips").show(
    10, truncate=False
)

# =====================================================
# 5. FEATURE TRANSFORMATION
# =====================================================

zone_features = active_zones.withColumn(
    "log_total_trips",
    log1p(col("total_trips"))
)

feature_columns = [
    "log_total_trips",
    "avg_revenue_per_trip",
    "avg_distance",
    "avg_tip"
]

# =====================================================
# 6. OUTLIER CAPPING
# =====================================================

print("\n========== OUTLIER CAPPING ==========")

for feature in feature_columns:

    lower, upper = zone_features.approxQuantile(
        feature,
        [0.01, 0.99],
        0.01
    )

    print(
        "{}: lower = {:.4f}, upper = {:.4f}".format(
            feature, lower, upper
        )
    )

    zone_features = zone_features.withColumn(
        feature,
        greatest(
            lit(lower),
            least(col(feature), lit(upper))
        )
    )

# =====================================================
# 7. ASSEMBLE AND STANDARDIZE FEATURES
# =====================================================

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

print("\nTotal zones for clustering:", scaled_data.count())

# =====================================================
# 8. EVALUATE DIFFERENT K VALUES
# =====================================================

evaluator = ClusteringEvaluator(
    featuresCol="features",
    predictionCol="cluster",
    metricName="silhouette"
)

k_values = [2, 3, 4, 5, 6]

results = []

print("\n========== K-MEANS V3 EVALUATION ==========")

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

    (
        predictions
        .groupBy("cluster")
        .count()
        .orderBy("cluster")
        .show()
    )

    results.append((k, silhouette))

    predictions.unpersist()

# =====================================================
# 9. COMPARE RESULTS
# =====================================================

print("\n========== FINAL COMPARISON V3 ==========")

print("{:<10} {:<20}".format("K", "Silhouette Score"))

for k, score in results:
    print("{:<10} {:.4f}".format(k, score))

best_k, best_score = max(
    results,
    key=lambda x: x[1]
)

print("\nBest K based on Silhouette Score:", best_k)
print("Best Silhouette Score:", round(best_score, 4))

# =====================================================
# 10. TRAIN FINAL MODEL
# =====================================================

print("\n========== FINAL V3 CLUSTERING ==========")

best_kmeans = KMeans(
    k=best_k,
    seed=42,
    maxIter=50,
    featuresCol="features",
    predictionCol="cluster"
)

best_model = best_kmeans.fit(scaled_data)

final_predictions = best_model.transform(scaled_data).cache()

# =====================================================
# 11. CLUSTER BUSINESS PROFILE
# =====================================================

cluster_profile = (
    final_predictions
    .groupBy("cluster")
    .agg(
        count("*").alias("total_zones"),
        sum("total_trips").alias("total_trips"),
        spark_round(avg("total_trips"), 2).alias("avg_trips_per_zone"),
        spark_round(avg("avg_revenue_per_trip"), 2).alias("avg_revenue_per_trip"),
        spark_round(avg("avg_distance"), 2).alias("avg_distance"),
        spark_round(avg("avg_tip"), 2).alias("avg_tip")
    )
    .orderBy("cluster")
)

print("\n========== CLUSTER BUSINESS PROFILE V3 ==========")
cluster_profile.show(truncate=False)

# =====================================================
# 12. SAVE CLUSTERING RESULTS TO HDFS
# =====================================================

cluster_output_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_taxi_zone_clusters_v3"
)

low_demand_output_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_taxi_low_demand_zones_v3"
)

final_output = final_predictions.select(
    "LocationID",
    "Borough",
    "Zone",
    "total_trips",
    "total_revenue",
    "avg_revenue_per_trip",
    "avg_distance",
    "avg_tip",
    "cluster"
)

final_output.write.mode("overwrite").parquet(
    cluster_output_path
)

low_demand_zones.write.mode("overwrite").parquet(
    low_demand_output_path
)

print("\n========== SAVE OUTPUT ==========")
print("Cluster results:", cluster_output_path)
print("Low-demand zones:", low_demand_output_path)

print("\n========== PROCESS COMPLETED ==========")

final_predictions.unpersist()
scaled_data.unpersist()
spark.stop()
