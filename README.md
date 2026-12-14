# UAS Analisis Big Data

**Kelas:** 2023C  
**Kelompok:** 3

**Anggota Kelompok:**

| No. | Nama | NIM |
|:---:|---|:---:|
| 1 | Aghnia Alya Amarilla | 23031554102 |
| 2 | Nashita Erha Fitri | 23031554116 |
| 3 | Muhammad Fahmi Syihab | 23031554218 |

**Fleet Allocation & Revenue Intelligence: Pemrosesan dan Analisis Data NYC Yellow Taxi Menggunakan Hadoop, Spark, dan Teknologi Big Data**

## 1. Deskripsi Proyek

Proyek ini merupakan implementasi sistem pemrosesan dan analisis Big Data menggunakan dataset **NYC Yellow Taxi Trip Records periode Januari 2024** yang diterbitkan oleh New York City Taxi and Limousine Commission (NYC TLC).

Proyek mencakup pemrosesan data secara batch menggunakan Hadoop dan Apache Spark, serta simulasi pemrosesan data streaming menggunakan Apache Kafka, Spark Structured Streaming, dan Apache Cassandra.

Analisis dilakukan untuk memahami pola permintaan perjalanan, karakteristik zona dan rute, metode pembayaran, serta pengelompokan zona berdasarkan karakteristik perjalanan.

Infrastruktur proyek dijalankan menggunakan Docker dan Docker Compose untuk mempermudah pengelolaan lingkungan pemrosesan.

## 2. Tujuan Proyek

Tujuan dari proyek ini adalah:

- Mengimplementasikan penyimpanan dan pemrosesan data terdistribusi menggunakan Hadoop HDFS dan YARN.
- Melakukan pemrosesan data menggunakan Hadoop MapReduce.
- Melakukan pembersihan dan analisis data menggunakan Spark DataFrame dan Spark SQL.
- Menganalisis pola perjalanan, permintaan, dan nilai transaksi berdasarkan zona, waktu, metode pembayaran, serta rute perjalanan.
- Melakukan pengelompokan zona perjalanan menggunakan algoritma K-Means dari Spark MLlib.
- Mengimplementasikan simulasi pemrosesan data streaming menggunakan Kafka dan Spark Structured Streaming.
- Menyimpan hasil agregasi streaming ke Apache Cassandra.

## 3. Teknologi yang Digunakan

| Teknologi | Kegunaan |
|---|---|
| Docker dan Docker Compose | Menjalankan lingkungan Big Data |
| Hadoop HDFS | Penyimpanan data terdistribusi |
| Hadoop YARN | Pengelolaan sumber daya komputasi |
| Hadoop MapReduce | Pemrosesan dan agregasi data terdistribusi |
| Apache Spark | Pemrosesan dan analisis data |
| Spark DataFrame | Transformasi dan analisis data |
| Spark SQL | Analisis menggunakan SQL |
| Spark MLlib | Implementasi algoritma K-Means |
| Apache Kafka | Pengiriman dan distribusi event streaming |
| Spark Structured Streaming | Pemrosesan data streaming |
| Apache Cassandra | Penyimpanan hasil agregasi streaming |
| Python | Implementasi proses dan analisis data |

## 4. Dataset

Dataset utama yang digunakan adalah **NYC Yellow Taxi Trip Records Januari 2024** yang diterbitkan oleh New York City Taxi and Limousine Commission (NYC TLC).

Dataset pendukung yang digunakan adalah `taxi_zone_lookup.csv` untuk memperoleh informasi zona dan wilayah administratif perjalanan.

### Karakteristik Dataset

| Informasi | Jumlah |
|---|---:|
| Periode data | Januari 2024 |
| Jumlah baris awal | 2.964.624 |
| Jumlah kolom | 19 |
| Ukuran file Parquet | ±48 MB |
| Jumlah zona pada lookup | 265 |
| Tanggal pengunduhan | 29 November 2026 |

**Sumber dataset:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

## 5. Struktur Repository

```text
UAS-ABD_Kelompok-3/
│
├── config/
│   ├── hadoop.env
│   └── hdfs-site.xml
│
├── data/
│   ├── raw/
│   │   └── taxi_zone_lookup.csv
│   │
│   └── processed/
│       ├── average_daily_demand.csv
│       ├── borough_day_demand.csv
│       ├── borough_demand.csv
│       ├── cluster_summary_v3.csv
│       ├── financial_quality.csv
│       ├── hourly_day_demand.csv
│       ├── payment_distribution.csv
│       ├── payment_summary.csv
│       ├── regular_payment.csv
│       ├── route_summary.csv
│       ├── top_revenue_zones.csv
│       ├── top_zones.csv
│       └── zone_data_v3.csv
│
├── jobs/
│   ├── kafka/
│   │   ├── prepare_events.py
│   │   └── producer.py
│   │
│   ├── mapreduce/
│   │   ├── mapper.py
│   │   ├── reducer.py
│   │   └── prepare_input.py
│   │
│   └── spark/
│       ├── cleaning_analysis.py
│       ├── validate_output.py
│       ├── business_analysis.py
│       ├── route_analysis.py
│       ├── payment_analysis.py
│       ├── evaluate_kmeans.py
│       ├── zone_clustering_v3.py
│       ├── export_business_visualization.py
│       ├── export_cluster_visualization.py
│       ├── export_payment_visualization.py
│       ├── export_route_visualization.py
│       ├── create_visualizations.py
│       ├── create_business_visualizations.py
│       ├── create_hourly_demand_visualization.py
│       ├── create_route_visualizations.py
│       ├── create_payment_visualizations.py
│       └── streaming.py
│
├── output/
│   └── visualizations/
│       ├── 01_cluster_distribution.png
│       ├── 02_average_trips.png
│       ├── 03_average_revenue.png
│       ├── 04_distance_and_tip.png
│       ├── 05_trip_volume_vs_revenue.png
│       ├── 06_borough_demand.png
│       ├── 07_top_pickup_zones.png
│       ├── 08_top_revenue_zones.png
│       ├── 09_hourly_demand_comparison.png
│       ├── 10_borough_weekday_weekend.png
│       ├── 11_average_daily_demand.png
│       ├── 12_top_routes_by_trips.png
│       ├── 13_top_routes_by_revenue.png
│       ├── 14_top_routes_by_revenue_per_mile.png
│       ├── 15_top_routes_by_average_tip.png
│       ├── 16_payment_distribution.png
│       ├── 17_payment_revenue.png
│       └── 18_cash_vs_credit_card.png
│
├── docker-compose.yml
├── docker-compose.streaming.yml
├── requirements.txt
├── .gitignore
└── README.md
```

## 6. Implementasi Pemrosesan Batch

### 6.1 Hadoop HDFS dan YARN

Hadoop digunakan sebagai infrastruktur penyimpanan dan pengelolaan pemrosesan data terdistribusi.

- **HDFS** digunakan untuk menyimpan dataset mentah, data hasil pembersihan, dan hasil analisis dalam format Parquet.
- **YARN** digunakan untuk mengelola sumber daya komputasi pada lingkungan Hadoop.
- **Docker Compose** digunakan untuk menjalankan layanan Hadoop dan Spark.

### 6.2 Hadoop MapReduce

MapReduce digunakan untuk melakukan dua jenis agregasi berdasarkan data perjalanan taksi:

1. Agregasi jumlah perjalanan dan total nilai transaksi berdasarkan lokasi penjemputan (`PULocationID`).
2. Agregasi jumlah perjalanan dan total nilai transaksi berdasarkan kombinasi lokasi penjemputan dan metode pembayaran (`payment_type`).

Proses terdiri dari:

- **Mapper:** Membaca setiap record dan menghasilkan pasangan key-value untuk kedua jenis agregasi.
- **Reducer:** Mengelompokkan key yang sama dan menjumlahkan jumlah perjalanan serta nilai transaksinya.

Hasil pemrosesan mencakup 260 lokasi penjemputan dengan total 2.964.624 perjalanan. Agregasi metode pembayaran menghasilkan 1.105 kombinasi lokasi dan metode pembayaran.

### 6.3 Apache Spark — Data Cleaning

Apache Spark digunakan untuk melakukan pemeriksaan kualitas, pembersihan, dan transformasi data.

Tahapan pembersihan meliputi:

- Pemeriksaan timestamp penjemputan dan pengantaran.
- Pemeriksaan durasi perjalanan.
- Pemeriksaan nilai jarak perjalanan.
- Pemeriksaan kecepatan perjalanan.
- Pembatasan periode data pada Januari 2024.
- Pembuatan penanda anomali untuk beberapa kondisi transaksi.

Data dengan kondisi anomali tertentu tetap dipertahankan menggunakan penanda agar dapat dianalisis lebih lanjut, bukan langsung dihapus seluruhnya.

Hasil pembersihan menghasilkan 2.962.712 baris data dari 2.964.624 baris awal, dengan tingkat retensi sekitar 99,94%.

Hasil data cleaning disimpan dalam format Parquet pada HDFS:

```text
/user/hadoop/processed/yellow_tripdata_cleaned_v2
```

### 6.4 Analisis Bisnis Menggunakan Spark

Analisis bisnis dilakukan menggunakan Spark DataFrame dan Spark SQL untuk memperoleh informasi mengenai karakteristik perjalanan taksi.

Analisis yang dilakukan meliputi:

- Distribusi permintaan perjalanan berdasarkan borough.
- Sepuluh zona dengan jumlah perjalanan tertinggi.
- Sepuluh zona dengan total nilai transaksi tertinggi.
- Pola permintaan perjalanan per jam berdasarkan borough menggunakan Spark SQL.
- Perbandingan perjalanan weekday dan weekend.
- Perbandingan weekday dan weekend berdasarkan borough.
- Pola permintaan per jam berdasarkan jenis hari.
- Sepuluh zona pickup teratas berdasarkan jenis hari.
- Rata-rata jumlah perjalanan dan total nilai transaksi harian berdasarkan jenis hari.

Hasil analisis disimpan dalam format Parquet di HDFS dan sebagian diekspor menjadi CSV untuk kebutuhan visualisasi.

### 6.5 Analisis Rute Perjalanan

Analisis rute dilakukan berdasarkan kombinasi lokasi penjemputan (`PULocationID`) dan lokasi tujuan (`DOLocationID`).

Informasi yang dihitung meliputi:

- Jumlah perjalanan pada setiap rute.
- Total nilai transaksi.
- Rata-rata nilai transaksi per perjalanan.
- Rata-rata tip.
- Rata-rata jarak perjalanan.
- Total jarak perjalanan.
- Nilai transaksi per mil.

Analisis ini digunakan untuk membandingkan karakteristik rute perjalanan, termasuk perjalanan yang berkaitan dengan bandara.

### 6.6 Analisis Metode Pembayaran

Analisis pembayaran dilakukan untuk membandingkan karakteristik transaksi berdasarkan metode pembayaran.

Kategori pembayaran yang digunakan meliputi Flex Fare, Credit Card, Cash, No Charge, Dispute, Unknown, dan Voided Trip.

Analisis mencakup:

- Distribusi jumlah perjalanan berdasarkan metode pembayaran.
- Total nilai transaksi berdasarkan metode pembayaran.
- Rata-rata nilai transaksi per perjalanan.
- Perbandingan transaksi kartu kredit dan tunai.
- Pemeriksaan kualitas nilai transaksi dan tip.

Perlu diperhatikan bahwa nilai `tip_amount` pada transaksi tunai tidak selalu merepresentasikan tip aktual karena tip tunai tidak tercatat secara andal pada data tersebut.

### 6.7 Clustering Zona Menggunakan K-Means

Algoritma K-Means dari Spark MLlib digunakan untuk mengelompokkan zona berdasarkan karakteristik perjalanan.

Implementasi akhir menggunakan:

- Batas minimum 100 perjalanan per zona.
- Total 194 zona yang memenuhi kriteria.
- Jumlah cluster sebanyak 3.
- Silhouette Score sebesar 0,6969.

Hasil pengelompokan menunjukkan tiga karakteristik relatif:

1. Cluster dengan aktivitas perjalanan relatif lebih rendah dibandingkan cluster lainnya.
2. Cluster dengan volume perjalanan relatif tinggi.
3. Cluster dengan karakteristik nilai transaksi dan jarak perjalanan relatif tinggi, termasuk zona bandara.

Karakteristik tersebut merupakan interpretasi berdasarkan profil rata-rata masing-masing cluster, bukan klasifikasi mutlak seluruh zona.

Hasil clustering diekspor untuk menghasilkan visualisasi distribusi cluster, rata-rata perjalanan, rata-rata nilai transaksi, jarak dan tip, serta hubungan volume perjalanan dengan nilai transaksi.

## 7. Implementasi Pemrosesan Streaming

Selain pemrosesan batch, proyek ini mengimplementasikan simulasi pemrosesan data streaming menggunakan Apache Kafka, Spark Structured Streaming, dan Apache Cassandra.

### 7.1 Persiapan Data Streaming

Data perjalanan disiapkan menjadi 100.000 event dalam format JSONL menggunakan `prepare_events.py`.

Data event berasal dari dataset perjalanan taksi yang dipersiapkan dengan mengambil 100.000 record pertama setelah record dengan timestamp penjemputan atau nilai transaksi yang tidak tersedia dikeluarkan.

Setiap event memiliki atribut:

| Atribut | Keterangan |
|---|---|
| `id_transaksi` | Identitas transaksi |
| `waktu` | Waktu penjemputan |
| `kategori` | Borough atau wilayah |
| `nilai` | Total nilai transaksi |

### 7.2 Apache Kafka

Apache Kafka digunakan sebagai message broker untuk menerima dan mendistribusikan event perjalanan.

Konfigurasi yang digunakan:

- Topic: `taxi_trips`
- Jumlah partisi: 3
- Bootstrap server producer: `localhost:29092`
- Bootstrap server Spark: `kafka:9092`

Producer mengirimkan event dari file JSONL ke topic Kafka.

### 7.3 Spark Structured Streaming

Spark Structured Streaming membaca event dari Kafka dan melakukan agregasi berdasarkan kategori serta jendela waktu satu menit.

Agregasi yang dilakukan meliputi:

- Jumlah transaksi.
- Total nilai transaksi.

Hasil agregasi dikirim ke Apache Cassandra menggunakan mekanisme `foreachBatch`.

Checkpoint digunakan untuk menyimpan informasi progres pemrosesan streaming pada HDFS.

### 7.4 Apache Cassandra

Apache Cassandra digunakan untuk menyimpan hasil agregasi streaming.

Konfigurasi penyimpanan:

- Keyspace: `uas`
- Tabel: `ringkasan_per_menit_final`

Sebanyak 100.000 event berhasil diproses melalui pipeline streaming dan hasil agregasinya disimpan ke Cassandra.

## 8. Hasil Implementasi

### 8.1 Hasil Pemrosesan Batch

| Tahapan | Hasil |
|---|---:|
| Data awal | 2.964.624 baris |
| Data setelah pembersihan | 2.962.712 baris |
| Data yang dipertahankan | 99,94% |
| Lokasi hasil MapReduce | 260 lokasi |
| Kombinasi lokasi dan pembayaran | 1.105 kombinasi |
| Zona untuk clustering | 194 zona |
| Jumlah cluster | 3 |
| Silhouette Score | 0,6969 |

### 8.2 Hasil Analisis Bisnis

Beberapa hasil analisis yang diperoleh:

- Manhattan merupakan borough dengan jumlah pickup terbanyak.
- JFK Airport merupakan salah satu zona dengan jumlah perjalanan dan total nilai transaksi tertinggi.
- Pola permintaan perjalanan berbeda antara weekday dan weekend.
- Rute yang melibatkan bandara memiliki karakteristik jarak dan rata-rata nilai transaksi yang berbeda dibandingkan perjalanan intra-city.
- Karakteristik transaksi berbeda berdasarkan metode pembayaran.

Nilai `total_amount` digunakan sebagai total nilai transaksi perjalanan, bukan sebagai keuntungan bersih perusahaan.

### 8.3 Hasil Pemrosesan Streaming

Sebanyak 100.000 event berhasil dikirim melalui Kafka dan diproses menggunakan Spark Structured Streaming. Hasil agregasi berdasarkan kategori dan jendela waktu satu menit kemudian disimpan ke Apache Cassandra.

### 8.4 Visualisasi

Hasil analisis divisualisasikan dalam 18 grafik yang dikelompokkan berdasarkan topik:

- **Clustering (01–05):** distribusi cluster, rata-rata perjalanan, rata-rata nilai transaksi, jarak dan tip, serta hubungan volume perjalanan dengan nilai transaksi.
- **Analisis bisnis (06–11):** permintaan berdasarkan borough, zona pickup teratas, zona berdasarkan nilai transaksi, pola permintaan per jam, dan perbandingan weekday dengan weekend.
- **Analisis rute (12–15):** rute berdasarkan jumlah perjalanan, total nilai transaksi, nilai transaksi per mil, dan rata-rata tip.
- **Analisis pembayaran (16–18):** distribusi pembayaran, total nilai transaksi, dan perbandingan tunai dengan kartu kredit.

Seluruh file visualisasi tersedia pada folder `output/visualizations/`.

## 9. Instalasi dan Dependensi

### 9.1 Persyaratan Sistem

Pastikan perangkat telah memiliki:

- Docker Desktop.
- Docker Compose.
- Python 3.
- Git.

### 9.2 Clone Repository

```bash
git clone https://github.com/nashitaerha/UAS-ABD_Kelompok-3
cd UAS-ABD_Kelompok-3
```

### 9.3 Instal Dependensi Python

```bash
pip install -r requirements.txt
```

### 9.4 Persiapan Dataset

Unduh dataset berikut melalui sumber resmi NYC TLC:

- `yellow_tripdata_2024-01.parquet`
- `taxi_zone_lookup.csv`

Letakkan file pada struktur direktori berikut:

```text
data/
└── raw/
    ├── yellow_tripdata_2024-01.parquet
    └── taxi_zone_lookup.csv
```

## 10. Konfigurasi dan Menjalankan Docker

Proyek memiliki dua konfigurasi Docker Compose:

| File | Layanan |
|---|---|
| `docker-compose.yml` | Hadoop HDFS, YARN, Spark Master, dan Spark Worker |
| `docker-compose.streaming.yml` | Kafka dan Cassandra |

Keduanya dipisahkan agar layanan batch dan streaming dapat dijalankan secara independen.

### 10.1 Menjalankan Infrastruktur Batch

Dari direktori utama repository:

```bash
docker compose up -d
```

Periksa status container:

```bash
docker compose ps
```

Antarmuka layanan yang tersedia:

- Hadoop NameNode: http://localhost:9870
- Hadoop YARN ResourceManager: http://localhost:8088
- Spark Master: http://localhost:8080
- Spark Worker: http://localhost:8081

### 10.2 Menjalankan Infrastruktur Streaming

```bash
docker compose -f docker-compose.streaming.yml up -d
```

Periksa status:

```bash
docker compose -f docker-compose.streaming.yml ps
```

Port yang digunakan:

- Kafka internal: `kafka:9092`
- Kafka dari host: `localhost:29092`
- Cassandra: `localhost:9042`


## 11. Alur Eksekusi Proyek

### 11.1 Persiapan HDFS

Pastikan dataset sudah tersedia di `data/raw/`, kemudian buat direktori HDFS:

```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
```

Masukkan dataset ke HDFS:

```bash
docker compose exec namenode hdfs dfs -put -f /data/raw/yellow_tripdata_2024-01.parquet /user/hadoop/raw/
```

Masukkan file lookup zona:

```bash
docker compose exec namenode hdfs dfs -put -f /data/raw/taxi_zone_lookup.csv /user/hadoop/raw/
```

Periksa file:

```bash
docker compose exec namenode hdfs dfs -ls /user/hadoop/raw
```

### 11.2 Menjalankan Hadoop MapReduce

Pertama, siapkan input MapReduce menggunakan Python dari direktori utama repository:

```bash
python jobs/mapreduce/prepare_input.py
```

Script menghasilkan file `data/raw/pickup_payment.txt`.

Masukkan file tersebut ke HDFS:

```bash
docker compose exec namenode hdfs dfs -put -f /data/raw/pickup_payment.txt /user/hadoop/raw/
```

Jalankan Hadoop Streaming:

```bash
docker compose exec resourcemanager hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar \
  -files /jobs/mapreduce/mapper.py,/jobs/mapreduce/reducer.py \
  -input /user/hadoop/raw/pickup_payment.txt \
  -output /user/hadoop/processed/mapreduce_payment_summary_v2 \
  -mapper "python mapper.py" \
  -reducer "python reducer.py"
```

Hasil MapReduce disimpan di:

```text
/user/hadoop/processed/mapreduce_payment_summary_v2
```

### 11.3 Menjalankan Spark Data Cleaning

Jalankan script pembersihan:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/spark/cleaning_analysis.py
```

Hasil data cleaning disimpan di:

```text
/user/hadoop/processed/yellow_tripdata_cleaned_v2
```

### 11.4 Menjalankan Analisis Spark

**Analisis bisnis:**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/spark/business_analysis.py
```

**Analisis rute:**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/spark/route_analysis.py
```

**Analisis metode pembayaran:**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/spark/payment_analysis.py
```

**Evaluasi K-Means:**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/spark/evaluate_kmeans.py
```

**Clustering zona:**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/spark/zone_clustering_v3.py
```

### 11.5 Menjalankan Pipeline Streaming

**A. Persiapan event**

Jalankan dari direktori utama repository:

```bash
python jobs/kafka/prepare_events.py
```

Script menghasilkan file:

```text
data/processed/taxi_events_100k.jsonl
```

**B. Menyiapkan Kafka dan Cassandra**

Pastikan kedua layanan sudah aktif:

```bash
docker compose -f docker-compose.streaming.yml ps
```

Topic yang digunakan adalah `taxi_trips` dengan tiga partisi.

Jika topic belum tersedia, buat topic menggunakan:

```bash
docker compose -f docker-compose.streaming.yml exec kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic taxi_trips \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1 \
  --if-not-exists
```

**C. Menyiapkan Cassandra**

Masuk ke Cassandra:

```bash
docker compose -f docker-compose.streaming.yml exec cassandra cqlsh
```

Buat keyspace dan tabel apabila belum tersedia:

```sql
CREATE KEYSPACE IF NOT EXISTS uas
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE uas;

CREATE TABLE IF NOT EXISTS ringkasan_per_menit_final (
    kategori text,
    waktu_mulai timestamp,
    jumlah bigint,
    total double,
    PRIMARY KEY ((kategori), waktu_mulai)
);
```

**D. Menjalankan Spark Structured Streaming**

Jalankan Spark Structured Streaming terlebih dahulu dari container Spark Master:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --total-executor-cores 1 \
  /opt/jobs/spark/streaming.py
```

**E. Menjalankan producer Kafka**

Setelah Spark Structured Streaming berjalan, buka terminal baru dan jalankan dari direktori utama repository:

```bash
python jobs/kafka/producer.py
```

Producer mengirimkan 100.000 event ke Kafka melalui `localhost:29092`.

Spark membaca event dari Kafka, melakukan agregasi per kategori dengan jendela waktu satu menit, kemudian menyimpan hasilnya ke Cassandra.

**F. Memeriksa hasil Cassandra**

Masuk ke Cassandra:

```bash
docker compose -f docker-compose.streaming.yml exec cassandra cqlsh
```

Jalankan:

```sql
USE uas;

SELECT * FROM ringkasan_per_menit_final;
```

Tabel yang digunakan adalah `uas.ringkasan_per_menit_final`.

## 12. Penutup

Proyek ini mengimplementasikan rangkaian teknologi Big Data untuk pemrosesan batch dan streaming pada dataset NYC Yellow Taxi Trip Records.

Hadoop digunakan untuk penyimpanan dan pemrosesan terdistribusi, Apache Spark digunakan untuk pembersihan serta analisis data, sedangkan Kafka, Spark Structured Streaming, dan Cassandra digunakan untuk membangun simulasi pipeline streaming.

Melalui implementasi tersebut, proyek menghasilkan informasi mengenai kualitas data, pola permintaan perjalanan, karakteristik rute, metode pembayaran, dan pengelompokan zona perjalanan. Hasil pemrosesan batch disimpan dalam format Parquet di HDFS, sedangkan hasil agregasi streaming disimpan di Cassandra.

---

## Referensi Dataset

New York City Taxi and Limousine Commission. *TLC Trip Record Data*.

https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

**Tanggal pengunduhan dataset:** 29 November 2026.

## Repository

URL GitHub: `https://github.com/nashitaerha/UAS-ABD_Kelompok-3`
