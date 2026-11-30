import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

produits = ["Téléphone", "Ordinateur", "Casque", "Tablette"]

print("Producer démarré...")

while True:
    vente = {
        "vente_id": random.randint(1000, 9999),
        "produit": random.choice(produits),
        "prix": random.randint(5000, 500000),
        "quantite": random.randint(1, 5),
        "timestamp": time.time()
    }

    producer.send("ventes", vente)
    print("Envoyé :", vente)

    time.sleep(random.uniform(0.02, 0.1))
