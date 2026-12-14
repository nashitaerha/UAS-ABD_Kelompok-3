
import json
import pandas as pd
from pathlib import Path

# Lokasi file
DATA_PATH = Path("data/raw/yellow_tripdata_2024-01.parquet")
LOOKUP_PATH = Path("data/raw/taxi_zone_lookup.csv")
OUTPUT_PATH = Path("data/processed/taxi_events_100k.jsonl")

TARGET_EVENTS = 100_000

print("Membaca dataset Yellow Taxi...")
df = pd.read_parquet(
    DATA_PATH,
    columns=[
        "tpep_pickup_datetime",
        "PULocationID",
        "total_amount"
    ]
)

print("Membaca taxi zone lookup...")
lookup = pd.read_csv(LOOKUP_PATH)

# Menggabungkan data perjalanan dengan informasi borough
df["PULocationID"] = pd.to_numeric(
    df["PULocationID"], errors="coerce"
)

lookup["LocationID"] = pd.to_numeric(
    lookup["LocationID"], errors="coerce"
)

df = df.merge(
    lookup[["LocationID", "Borough"]],
    left_on="PULocationID",
    right_on="LocationID",
    how="left"
)

# Membersihkan field yang dibutuhkan
df["tpep_pickup_datetime"] = pd.to_datetime(
    df["tpep_pickup_datetime"], errors="coerce"
)

df["total_amount"] = pd.to_numeric(
    df["total_amount"], errors="coerce"
)

df = df.dropna(
    subset=["tpep_pickup_datetime", "total_amount"]
)

df["Borough"] = df["Borough"].fillna("Unknown")

# Ambil 100.000 event
df = df.head(TARGET_EVENTS).copy()

# Membuat folder output jika belum tersedia
OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

print("Membuat file JSON Lines...")

with open(OUTPUT_PATH, "w", encoding="utf-8") as file:
    for index, row in enumerate(df.itertuples(index=False)):
        event = {
            "id_transaksi": f"NYC202401_{index + 1}",
            "waktu": row.tpep_pickup_datetime.isoformat(),
            "kategori": str(row.Borough),
            "nilai": float(row.total_amount)
        }

        file.write(json.dumps(event, allow_nan=False) + "\n")

print("Persiapan selesai!")
print("Total event:", len(df))
print("Output:", OUTPUT_PATH)
print("\nContoh 5 event:")
with open(OUTPUT_PATH, "r", encoding="utf-8") as file:
    for _ in range(5):
        print(file.readline().strip())
