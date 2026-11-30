from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "capteurs",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="groupe-python",
    value_deserializer=lambda message:
        json.loads(message.decode("utf-8"))
)

for message in consumer:
    print(
        "partition =", message.partition,
        "offset =", message.offset,
        "data =", message.value
    )
