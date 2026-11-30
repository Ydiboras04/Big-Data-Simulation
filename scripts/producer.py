from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime, timezone

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

zones = ["Nord", "Sud", "Est"]

while True:
    message = {
        "capteur_id": random.randint(1, 10),
        "zone": random.choice(zones),
        "temperature": round(random.uniform(20, 42), 2),
        "humidite": round(random.uniform(50, 85), 2),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

    producer.send("capteurs", value=message)
    producer.flush()

    print("Envoye :", message)

    time.sleep(1)
