"""
Producteur Kafka autonome — DataFlow 360.

Simule des ventes POS au format JSON dans le topic Kafka `ventes`,
avec un catalogue de prix réaliste aligné sur le tableau de bord Streamlit.
"""
import json
import os
import random
import time
from kafka import KafkaProducer

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "ventes")
MIN_DELAY = float(os.environ.get("PRODUCER_MIN_DELAY", "0.05"))
MAX_DELAY = float(os.environ.get("PRODUCER_MAX_DELAY", "0.25"))

PRIX_CATALOGUE = {
    "Téléphone": (85000, 450000),
    "Ordinateur": (250000, 850000),
    "Casque": (15000, 95000),
    "Tablette": (110000, 380000),
}
PRODUITS = list(PRIX_CATALOGUE.keys())


def build_event() -> dict:
    produit = random.choice(PRODUITS)
    p_min, p_max = PRIX_CATALOGUE[produit]
    return {
        "vente_id": random.randint(1000, 9999),
        "produit": produit,
        "prix": round(random.randint(p_min, p_max), -3),
        "quantite": random.randint(1, 5),
        "timestamp": time.time(),
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producer démarré -> broker={KAFKA_BROKER}, topic={KAFKA_TOPIC} (Ctrl+C pour arrêter)")
    sent = 0
    try:
        while True:
            vente = build_event()
            producer.send(KAFKA_TOPIC, vente)
            sent += 1
            print(f"[{sent}] Envoyé : {vente}")
            time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))
    except KeyboardInterrupt:
        print(f"\nArrêt demandé. Flush de {sent} événement(s) envoyés...")
    finally:
        producer.flush()
        producer.close()
        print("Producer arrêté proprement.")


if __name__ == "__main__":
    main()
