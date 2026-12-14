
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)

# =====================================================
# 1. KONFIGURASI
# =====================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "taxi_trips"

CASSANDRA_HOST = "cassandra"
CASSANDRA_KEYSPACE = "uas"
CASSANDRA_TABLE = "ringkasan_per_menit_final"

CHECKPOINT_PATH = (
    "hdfs://namenode:8020/user/hadoop/checkpoint/taxi_streaming_final"
)

# =====================================================
# 2. SCHEMA EVENT
# =====================================================

event_schema = StructType([
    StructField("id_transaksi", StringType(), True),
    StructField("waktu", TimestampType(), True),
    StructField("kategori", StringType(), True),
    StructField("nilai", DoubleType(), True)
])

# =====================================================
# 3. SPARK SESSION
# =====================================================

spark = (
    SparkSession.builder
    .appName("NYC_Taxi_Kafka_Cassandra_Streaming_Final")
    .config("spark.cassandra.connection.host", CASSANDRA_HOST)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 4. MEMBACA DATA DARI KAFKA
# =====================================================

print("Membaca event dari Kafka...")

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 10000)
    .load()
)

# =====================================================
# 5. PARSING JSON
# =====================================================

events = (
    raw_stream
    .select(
        F.from_json(
            F.col("value").cast("string"),
            event_schema
        ).alias("event")
    )
    .select("event.*")
    .filter(
        F.col("id_transaksi").isNotNull()
        & F.col("waktu").isNotNull()
        & F.col("kategori").isNotNull()
        & F.col("nilai").isNotNull()
    )
)

# =====================================================
# 6. AGREGASI WINDOW 1 MENIT
# =====================================================

aggregated = (
    events
    .groupBy(
        F.window("waktu", "1 minute"),
        F.col("kategori")
    )
    .agg(
        F.count("*").alias("jumlah"),
        F.sum("nilai").alias("total")
    )
    .select(
        F.col("kategori"),
        F.col("window.start").alias("waktu_mulai"),
        F.col("jumlah"),
        F.col("total")
    )
)

# =====================================================
# 7. MENYIMPAN HASIL KE CASSANDRA
# =====================================================

def save_to_cassandra(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Batch {batch_id}: tidak ada data.")
        return

    (
        batch_df.write
        .format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(
            keyspace=CASSANDRA_KEYSPACE,
            table=CASSANDRA_TABLE
        )
        .save()
    )

    print(
        f"Batch {batch_id} berhasil disimpan "
        "ke Cassandra."
    )


# =====================================================
# 8. MENJALANKAN STREAMING
# =====================================================

query = (
    aggregated.writeStream
    .outputMode("complete")
    .foreachBatch(save_to_cassandra)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

print("Spark Structured Streaming aktif!")
print("Kafka topic:", KAFKA_TOPIC)
print(
    "Cassandra table:",
    CASSANDRA_KEYSPACE + "." + CASSANDRA_TABLE
)

query.awaitTermination()
