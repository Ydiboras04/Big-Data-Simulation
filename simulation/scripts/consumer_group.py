from kafka import KafkaConsumer
import json
import sys

nom = sys.argv[1]

# 18.6 : un deuxième argument optionnel permet de choisir le group_id
# sans modifier le code (ex. groupe-A / groupe-B).
# Sans argument, on garde le groupe commun de l'énoncé.
groupe = sys.argv[2] if len(sys.argv) > 2 else "groupe-capteurs"

consumer = KafkaConsumer(
    "capteurs-v2",
    bootstrap_servers="localhost:9092",
    group_id=groupe,
    auto_offset_reset="earliest",
    value_deserializer=lambda message:
        json.loads(message.decode("utf-8"))
)

print("Demarrage de", nom, "dans le groupe", groupe)

for message in consumer:

    print(
        nom,
        "| partition =", message.partition,
        "| offset =", message.offset,
        "| capteur =",
        message.value["capteur_id"]
    )
