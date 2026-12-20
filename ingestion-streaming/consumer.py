"""
Consommateur Kafka en micro-batches — DataFlow 360.

Lit le topic Kafka `ventes` avec un consumer group persistant, accumule les
événements par lots et les ajoute de manière atomique au Data Lake Parquet
partagé (sans écraser les données existantes).
"""
import json
import os
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PARQUET_PATH = REPO_ROOT / "data" / "ventes.parquet"

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "ventes")
KAFKA_GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "dataflow360-consumer")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "50"))
PARQUET_PATH = Path(os.environ.get("PARQUET_PATH", str(DEFAULT_PARQUET_PATH)))
REQUIRED_COLS = {"vente_id", "produit", "prix", "quantite", "timestamp"}


def deserialize_event(raw: bytes) -> dict | None:
    try:
        event = json.loads(raw.decode("utf-8"))
        if isinstance(event, dict) and REQUIRED_COLS.issubset(event.keys()):
            return event
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass
    return None


def append_to_parquet(events: list[dict], parquet_path: Path = PARQUET_PATH) -> int:
    """Ajoute un lot d'événements au fichier Parquet de façon atomique."""
    if not events:
        return 0

    df_new = pd.DataFrame(events)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)

    if parquet_path.exists():
        try:
            df_old = pd.read_parquet(parquet_path)
            df_combined = pd.concat([df_old, df_new], ignore_index=True)
        except Exception as exc:
            print(f"⚠️ Fichier Parquet existant illisible ({exc}), recréation propre.")
            df_combined = df_new
    else:
        df_combined = df_new

    tmp_path = parquet_path.with_suffix(parquet_path.suffix + ".tmp")
    df_combined.to_parquet(tmp_path, engine="pyarrow", compression="snappy", index=False)
    os.replace(tmp_path, parquet_path)
    return len(df_combined)


def main() -> None:
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=KAFKA_GROUP_ID,
        value_deserializer=deserialize_event,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    buffer: list[dict] = []
    print(
        f"Consumer démarré -> broker={KAFKA_BROKER}, topic={KAFKA_TOPIC}, "
        f"group={KAFKA_GROUP_ID}, sortie={PARQUET_PATH} (Ctrl+C pour arrêter)"
    )

    try:
        for msg in consumer:
            if msg.value is None:
                continue
            buffer.append(msg.value)
            if len(buffer) >= BATCH_SIZE:
                total = append_to_parquet(buffer)
                print(f"✔️ +{len(buffer)} ventes ajoutées (total Data Lake : {total})")
                buffer.clear()
    except KeyboardInterrupt:
        print("\nArrêt demandé. Sauvegarde du buffer restant...")
    finally:
        if buffer:
            total = append_to_parquet(buffer)
            print(f"✔️ Flush final : +{len(buffer)} ventes (total Data Lake : {total})")
            buffer.clear()
        consumer.close()
        print("Consumer arrêté proprement.")


if __name__ == "__main__":
    main()
