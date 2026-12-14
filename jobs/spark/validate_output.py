
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Validate_Cleaned_Data")
    .master("spark://spark-master:7077")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

output_path = (
    "hdfs://namenode:8020/user/hadoop/processed/"
    "yellow_tripdata_cleaned"
)

df = spark.read.parquet(output_path)

print("========== OUTPUT VALIDATION ==========")
print("Total rows:", df.count())
print("Total columns:", len(df.columns))

print("\nSchema:")
df.printSchema()

spark.stop()
