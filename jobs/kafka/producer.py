
import json
import time
from kafka import KafkaProducer

INPUT_FILE = "data/processed/taxi_events_100k.jsonl"
KAFKA_SERVER = "localhost:29092"
TOPIC = "taxi_trips"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

total_sent = 0

print("Memulai pengiriman event ke Kafka...")

try:
    with open(INPUT_FILE, "r", encoding="utf-8") as file:
        for line in file:
            event = json.loads(line)

            producer.send(TOPIC, value=event)
            total_sent += 1

            if total_sent % 1000 == 0:
                producer.flush()
                print(f"Event terkirim: {total_sent}")

            # Simulasi aliran event bertahap
            time.sleep(0.001)

    producer.flush()

    print("\nPengiriman selesai!")
    print("Total event terkirim:", total_sent)

except Exception as error:
    print("Terjadi error:", error)

finally:
    producer.close()
