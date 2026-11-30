# Simulation : capteurs IoT avec Kafka, Spark et MongoDB (TP 0 à 14)

Ce dossier contient les TP guidés de la série *Big Data – Kafka, Spark et Python*. Tous les TP
partagent le même cas d'usage : des **capteurs de température** répartis dans trois zones
(Nord, Sud, Est). Chaque capteur envoie régulièrement une mesure, et le système doit la
transporter, la traiter, détecter les anomalies, la stocker et l'afficher.

D'un TP à l'autre, l'architecture se construit pas à pas :

```
TP 0-2    Données ──► Spark ──► Résultat                                   (batch)
TP 3-4    Python ──► Kafka ──► Python                                      (ingestion)
TP 5-7    Python ──► Kafka ──► Spark Structured Streaming ──► alertes      (temps réel)
TP 8      Lambda : Speed Layer + Batch Layer ──► Serving Layer
TP 9-11   partitions, consumer groups, checkpoint, qualité des données (DLQ)
TP 12-13  Kafka ──► Spark ──► MongoDB ──► Dashboard Streamlit
TP 14     Kappa : un seul pipeline streaming, recalcul par rejeu du journal Kafka
```

Le mini-projet final (TP 15) est une application à part, documentée dans [`../app`](../app).

## Format d'une mesure

```json
{
  "capteur_id": 7,
  "zone": "Sud",
  "temperature": 36.42,
  "humidite": 71.3,
  "timestamp": "2026-11-30T09:15:02.183021+00:00"
}
```

Seuils utilisés dans les TP : **> 35 °C = ALERTE**, **> 40 °C = CRITIQUE**.

---

## Installation

### Prérequis

| Outil | Version utilisée |
|---|---|
| Python | 3.10+ (testé avec 3.14) |
| Java | 17 (nécessaire pour Spark) |
| Docker | pour Kafka et MongoDB |

### Environnement Python

```bash
# Depuis la racine du dépôt
python -m venv .venv
source .venv/bin/activate          # Windows : .venv\Scripts\activate
pip install -r simulation/requirements.txt
```

`requirements.txt` : `pyspark==4.2.0`, `kafka-python`, `pandas`, `pymongo`, `streamlit>=1.37`.

### Kafka (à partir du TP 3)

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:4.3.1

# Topics utilisés par les TP
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic capteurs \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic capteurs-v2 \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic capteurs-erreurs \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

| Topic | Partitions | Utilisé par |
|---|---|---|
| `capteurs` | 3 | TP 3 à 8, 12 (messages sans clé) |
| `capteurs-v2` | 3 | TP 9 à 11, 14 (clé = `capteur_id`) |
| `capteurs-erreurs` | 1 | TP 11 (Dead Letter Queue) |

### MongoDB (à partir du TP 12)

```bash
docker run -d --name mongodb -p 27017:27017 mongo:8
```

Après un redémarrage de la machine : `docker start kafka mongodb`.

### Où lancer les commandes

**Toutes les commandes se lancent depuis ce dossier `simulation/`.** Les scripts utilisent des
chemins relatifs (`data/`, `output/`, `checkpoint/`).

```bash
cd simulation
```

Les scripts Spark qui lisent Kafka ont besoin du connecteur :

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 scripts/<script>.py
```

Pour raccourcir les commandes de la suite, définir une fois par terminal :

```bash
KAFKA_PKG="--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"
```

(PowerShell : `$KAFKA_PKG = "--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"`)

---

## Les TP

Pour chaque TP, le premier script est la version de l'énoncé. Les suivants correspondent au
travail demandé ou à des ajouts.

### Niveau 1 : manipuler

**TP 0 : test de l'environnement** · `test_spark.py`
```bash
spark-submit scripts/test_spark.py
```
Vérifie que PySpark et Java fonctionnent.

**TP 1 : WordCount avec les RDD** · `wordcount.py`, `wordcount_top5.py`
```bash
spark-submit scripts/wordcount.py          # compte les mots de data/texte.txt
spark-submit scripts/wordcount_top5.py     # top 5 des mots d'au moins 4 lettres
```
Transformations (`flatMap`, `map`, `reduceByKey`) et actions (`collect`, `takeOrdered`).

**TP 2 : DataFrame batch** · `analyse_batch.py`, `analyse_batch_complet.py`
```bash
spark-submit scripts/analyse_batch_complet.py
```
Analyse de `data/capteurs.csv` : moyennes par zone, zone la plus chaude, alertes. Les alertes
sont écrites en Parquet dans `output/alertes_batch/`.

**TP 3 : Kafka** · commandes dans [`docker_command.txt`](docker_command.txt)

Topic, broker, partitions, producteur et consommateur en ligne de commande.

**TP 4 : producteur et consommateur Python** · `producer.py`, `consumer.py`, `consumer_alertes.py`
```bash
python scripts/producer.py            # terminal 1 : une mesure par seconde dans "capteurs"
python scripts/consumer.py            # terminal 2 : affiche les mesures
python scripts/consumer_alertes.py    # variante : classe NORMAL / ALERTE / CRITIQUE
```

### Niveau 2 : construire un pipeline

**TP 5 : Kafka + Spark Structured Streaming** · `spark_streaming.py`
```bash
spark-submit $KAFKA_PKG scripts/spark_streaming.py     # + producer.py dans un autre terminal
```
Lecture du topic, parsing JSON avec un schéma, affichage par micro-batch.

**TP 6 : alertes temps réel** · `spark_alertes.py`, `spark_etats.py`
```bash
spark-submit $KAFKA_PKG scripts/spark_alertes.py   # seulement les mesures > 35 °C
spark-submit $KAFKA_PKG scripts/spark_etats.py     # colonne etat : NORMAL / ALERTE / CRITIQUE
```

**TP 7 : fenêtres temporelles** · `spark_fenetres.py`
```bash
spark-submit $KAFKA_PKG scripts/spark_fenetres.py
```
Moyenne par zone sur des fenêtres de 10 s (heure de l'événement, watermark de 20 s, mode `update`).

**TP 8 : architecture Lambda** · `speed_layer.py`, `batch_layer.py`, `serving_layer.py`
```bash
spark-submit $KAFKA_PKG scripts/speed_layer.py   # alertes en continu → output/alertes_stream/
spark-submit scripts/batch_layer.py              # moyennes du CSV → output/statistiques_batch/
python scripts/serving_layer.py                  # vue combinée batch + temps réel
```

### Niveau 3 : fiabiliser le système

**TP 9 : clés, partitions et consumer groups** · `producer_key.py`, `consumer_group.py`
```bash
python scripts/producer_key.py                        # clé = capteur_id → topic capteurs-v2
python scripts/consumer_group.py C1                   # plusieurs terminaux, même groupe :
python scripts/consumer_group.py C2                   #   les partitions sont réparties
python scripts/consumer_group.py A groupe-A           # groupes différents :
python scripts/consumer_group.py B groupe-B           #   chacun reçoit tout
```
Un même capteur arrive toujours dans la même partition, donc ses mesures restent dans l'ordre.

**TP 10 : résilience** · `spark_resilience.py`
```bash
spark-submit $KAFKA_PKG scripts/spark_resilience.py   # Ctrl+C, attendre, relancer
```
Grâce au checkpoint (`checkpoint/resilience/`), Spark reprend au dernier offset traité : aucune
mesure perdue ni dupliquée (sortie dans `output/resilience/`).

**TP 11 : qualité des données et Dead Letter Queue** · `producer_quality.py`, `spark_quality.py`
```bash
python scripts/producer_quality.py                  # ~8 % de mesures volontairement fausses
spark-submit $KAFKA_PKG scripts/spark_quality.py    # valides → console, invalides → capteurs-erreurs
```
Lire la DLQ :
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic capteurs-erreurs --bootstrap-server localhost:9092 --from-beginning
```

**TP 12 : Serving Layer MongoDB** · `spark_mongodb.py`
```bash
spark-submit $KAFKA_PKG scripts/spark_mongodb.py    # + producer.py
docker exec -it mongodb mongosh bigdata             # db.mesures / db.capteurs_latest
```
Historique complet dans `mesures`, dernier état de chaque capteur dans `capteurs_latest`.
Le code de l'énoncé a été corrigé : `insert_many` ajoute un `_id` aux documents, ce qui faisait
échouer l'`update_one` suivant.

### Niveau 4 : exploiter et concevoir

**TP 13 : dashboard Streamlit** · `dashboard.py`, `dashboard_complet.py`
```bash
streamlit run scripts/dashboard_complet.py          # http://localhost:8501
```
Lit MongoDB (alimenté par `spark_mongodb.py`) et se rafraîchit toutes les 2 s.

**TP 14 : architecture Kappa** · `kappa_replay.py`, `kappa_statistiques.py`
```bash
spark-submit $KAFKA_PKG scripts/kappa_replay.py        # rejoue tout capteurs-v2 depuis le début
spark-submit $KAFKA_PKG scripts/kappa_statistiques.py  # nouvelle statistique sur les mêmes données
```
Pour rejouer à nouveau, supprimer d'abord le checkpoint : `rm -rf checkpoint/kappa-replay`.

---

## Contenu du dossier

| Élément | Rôle |
|---|---|
| `scripts/` | scripts Python et Spark des TP |
| `data/` | `texte.txt` (TP 1) et `capteurs.csv` (TP 2, TP 8) |
| `docker_command.txt` | commandes Docker pour Kafka et MongoDB |
| `spark_command.txt` | commandes `spark-submit` |
| `requirements.txt` | dépendances Python |
| `output/` | résultats Parquet (générés, non versionnés) |
| `checkpoint/` | checkpoints des requêtes streaming (générés, non versionnés) |

## Dépannage

| Problème | Solution |
|---|---|
| `Failed to find data source: kafka` | ajouter `$KAFKA_PKG` à `spark-submit` |
| Spark ne relit pas les anciens messages malgré `earliest` | le checkpoint existe déjà ; le supprimer pour repartir du début (`rm -rf checkpoint/<nom>`) |
| `Path does not exist: data/...` | lancer la commande depuis `simulation/` |
| Kafka ne répond pas | `docker ps`, `docker logs kafka`, `docker restart kafka` |
| Port déjà utilisé | Kafka 9092, MongoDB 27017, Streamlit 8501 |
| Lignes en trop dans un test | un autre producteur tourne encore dans un terminal |

⚠️ Un dossier écrit par un stream Spark (`output/alertes_stream`, `output/resilience`) ne se
déplace pas avec un simple `mv` : son journal `_spark_metadata` contient les chemins absolus
des fichiers Parquet.
