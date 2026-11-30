import json
import pandas as pd
from kafka import KafkaConsumer

BATCH_SIZE = 50
buffer = []

consumer = KafkaConsumer(
    "ventes",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest"
)

print("Consumer démarré...")

for msg in consumer:
    buffer.append(msg.value)

    if len(buffer) >= BATCH_SIZE:
        df = pd.DataFrame(buffer)

        df.to_parquet(
            "data/ventes.parquet",
            engine="pyarrow",
            compression="snappy",
            index=False
        )

        print(f"{len(buffer)} ventes sauvegardées")
        buffer.clear()
