"""TP 4 - Travail demandé : consommateur qui classe chaque mesure
NORMAL (<= 35 C), ALERTE (> 35 C) ou CRITIQUE (> 40 C)."""

from kafka import KafkaConsumer
import json

SEUIL_ALERTE = 35
SEUIL_CRITIQUE = 40


def deserialiser(message):
    # Le topic peut contenir des messages saisis à la main au TP 3 :
    # on ne veut pas que le consommateur plante sur un texte non JSON.
    try:
        return json.loads(message.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def classer(temperature):
    # On teste le seuil le plus élevé en premier : une température > 40
    # est aussi > 35, mais doit être classée CRITIQUE et non ALERTE.
    if temperature > SEUIL_CRITIQUE:
        return "CRITIQUE"
    if temperature > SEUIL_ALERTE:
        return "ALERTE"
    return "NORMAL"


consumer = KafkaConsumer(
    "capteurs",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="groupe-alertes",
    value_deserializer=deserialiser
)

for message in consumer:
    data = message.value
    temperature = data.get("temperature") if isinstance(data, dict) else None

    if temperature is None:
        print(f"[IGNORE  ] p={message.partition} off={message.offset} "
              f"message invalide : {data}")
        continue

    etat = classer(temperature)

    print(f"[{etat:<8}] p={message.partition} off={message.offset} "
          f"capteur={data.get('capteur_id')} zone={data.get('zone', '?')} "
          f"T={temperature} C")
