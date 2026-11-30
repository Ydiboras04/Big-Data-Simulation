"""LogWatch - simulateur de logs d'un site web.

Envoie environ 5 requêtes HTTP par seconde dans le topic Kafka "logs-web".

- Clé Kafka = utilisateur : toutes les requêtes d'un même utilisateur vont
  dans la même partition, donc sa navigation reste dans l'ordre.
- Un incident est simulé régulièrement sur /paiement (erreurs 503 et
  réponses lentes) pour déclencher les alertes.
- Environ 4 % des messages sont volontairement incorrects pour tester la
  validation et la Dead Letter Queue.

Lancement (depuis la racine du dépôt) :
    python app/producer_logs.py
"""

import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

TOPIC = "logs-web"
MESSAGES_PAR_SECONDE = 5

# Cycle d'incident : toutes les 90 s, /paiement est en panne pendant 20 s.
CYCLE_INCIDENT = 90
DUREE_INCIDENT = 20

# URL -> temps de réponse habituel (ms)
PAGES = {
    "/": 80,
    "/produits": 150,
    "/panier": 120,
    "/paiement": 300,
    "/connexion": 100,
    "/api/recherche": 250,
}
POIDS_PAGES = [30, 25, 15, 8, 12, 10]

METHODES = {"/panier": ["GET", "POST"], "/paiement": ["POST"], "/connexion": ["GET", "POST"]}

UTILISATEURS = [f"user_{i:03d}" for i in range(1, 51)]

# Codes HTTP en fonctionnement normal et leur fréquence.
CODES = [200, 201, 301, 304, 400, 401, 404, 500, 503]
POIDS_CODES = [78, 3, 3, 4, 2, 2, 5, 2, 1]


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    # Le serializer est aussi appelé avec None : on renvoie alors None
    # (pas de clé, Kafka choisit la partition).
    key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
    # Les messages "corrompus" sont déjà des octets : on les envoie tels quels.
    value_serializer=lambda value: value if isinstance(value, bytes)
    else json.dumps(value).encode("utf-8"),
)


def en_incident():
    return time.time() % CYCLE_INCIDENT < DUREE_INCIDENT


def generer_log():
    url = random.choices(list(PAGES), weights=POIDS_PAGES)[0]
    code = random.choices(CODES, weights=POIDS_CODES)[0]

    # Temps de réponse autour de la valeur habituelle de la page,
    # avec de temps en temps une requête très lente.
    duree = int(random.gauss(PAGES[url], PAGES[url] * 0.3))
    if random.random() < 0.02:
        duree = random.randint(2000, 5000)

    if url == "/paiement" and en_incident():
        code = random.choices([503, 500, 200], weights=[60, 15, 25])[0]
        duree = random.randint(1500, 6000)

    return {
        "url": url,
        "methode": random.choice(METHODES.get(url, ["GET"])),
        "utilisateur": random.choice(UTILISATEURS),
        "code_http": code,
        "duree_ms": max(duree, 5),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def corrompre(log):
    """Introduit une erreur de qualité (environ 4 % des messages)."""
    defaut = random.choice(
        ["url", "utilisateur", "code", "duree", "timestamp", "json"]
    )
    if defaut == "url":
        log["url"] = None
    elif defaut == "utilisateur":
        log["utilisateur"] = None
    elif defaut == "code":
        log["code_http"] = 999
    elif defaut == "duree":
        log["duree_ms"] = -1
    elif defaut == "timestamp":
        log["timestamp"] = "hier vers midi"
    else:
        return b"#### ligne de log corrompue ####", defaut
    return log, defaut


print(f"Envoi vers '{TOPIC}' (Ctrl+C pour arreter)")
envoyes = 0

try:
    while True:
        log = generer_log()
        defaut = None
        if random.random() < 0.04:
            log, defaut = corrompre(log)

        cle = log.get("utilisateur") if isinstance(log, dict) else None
        producer.send(TOPIC, key=cle, value=log)
        envoyes += 1

        if defaut:
            print(f"[{envoyes}] DEFAUT INJECTE ({defaut}) : {log}")
        elif log["code_http"] >= 500 or log["duree_ms"] > 2000:
            print(f"[{envoyes}] {log['code_http']} {log['url']} {log['duree_ms']} ms"
                  + ("  <-- incident /paiement" if en_incident() else ""))

        time.sleep(1 / MESSAGES_PAR_SECONDE)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    print(f"{envoyes} messages envoyes")
