
import pyarrow.parquet as pq

INPUT_FILE = "data/raw/yellow_tripdata_2024-01.parquet"
OUTPUT_FILE = "data/raw/pickup_payment.txt"

parquet_file = pq.ParquetFile(INPUT_FILE)

total_rows = 0

with open(OUTPUT_FILE, "w", encoding="utf-8") as output:
    for batch in parquet_file.iter_batches(
        columns=[
            "PULocationID",
            "payment_type",
            "total_amount"
        ],
        batch_size=100_000
    ):
        locations = batch.column("PULocationID").to_pylist()
        payments = batch.column("payment_type").to_pylist()
        amounts = batch.column("total_amount").to_pylist()

        for location, payment, amount in zip(
            locations, payments, amounts
        ):
            location = (
                str(location) if location is not None else "UNKNOWN"
            )

            payment = (
                str(payment) if payment is not None else "UNKNOWN"
            )

            amount = (
                str(float(amount)) if amount is not None else "0"
            )

            output.write(
                f"{location}\t{payment}\t{amount}\n"
            )

        total_rows += len(locations)

print("Konversi selesai!")
print(f"Total baris: {total_rows:,}")
print(f"File output: {OUTPUT_FILE}")
