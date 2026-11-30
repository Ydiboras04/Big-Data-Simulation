from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime, timezone

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda key:
        str(key).encode("utf-8"),
    value_serializer=lambda value:
        json.dumps(value).encode("utf-8")
)

zones = ["Nord", "Sud", "Est"]

while True:

    capteur_id = random.randint(1, 10)

    data = {
        "capteur_id": capteur_id,
        "zone": random.choice(zones),
        "temperature":
            round(random.uniform(20, 42), 2),
        "humidite":
            round(random.uniform(50, 85), 2),
        "timestamp":
            datetime.now(timezone.utc).isoformat()
    }

    future = producer.send(
        "capteurs-v2",
        key=capteur_id,
        value=data
    )

    metadata = future.get(timeout=10)

    print(
        "capteur =", capteur_id,
        "partition =", metadata.partition,
        "offset =", metadata.offset
    )

    time.sleep(1)
