from kafka import KafkaProducer
import random
import json
import time
from datetime import datetime, timezone

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value:
        json.dumps(value).encode("utf-8")
)

zones = ["Nord", "Sud", "Est"]

while True:

    data = {
        "capteur_id": random.randint(1, 10),
        "zone": random.choice(zones),
        "temperature":
            round(random.uniform(20, 42), 2),
        "humidite":
            round(random.uniform(50, 85), 2),
        "timestamp":
            datetime.now(timezone.utc).isoformat()
    }

    erreur = random.random()

    if erreur < 0.02:
        data["temperature"] = None

    elif erreur < 0.04:
        data["temperature"] = -120

    elif erreur < 0.06:
        data["capteur_id"] = None

    elif erreur < 0.08:
        data["zone"] = "INCONNUE"

    producer.send(
        "capteurs-v2",
        value=data
    )

    print(data)

    time.sleep(1)
