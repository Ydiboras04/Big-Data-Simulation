# Simulation : TP 0 à TP 14

Scripts des TP guidés Big Data (Kafka, Spark, Python). Les capteurs IoT sont simulés
(température, humidité, zone). Le mini-projet du TP 15 est dans le dossier [`../app`](../app).

**Toutes les commandes se lancent depuis ce dossier**, car les scripts utilisent des chemins
relatifs (`data/`, `output/`, `checkpoint/`) :

```bash
cd simulation
source ../.venv/bin/activate
pip install -r requirements.txt
```

## Contenu

| Élément | Rôle |
|---|---|
| `scripts/` | scripts Python et Spark des TP |
| `data/` | données d'entrée (`texte.txt`, `capteurs.csv`) |
| `docker_command.txt` | commandes Kafka et MongoDB (Docker) |
| `spark_command.txt` | commandes `spark-submit` |
| `requirements.txt` | dépendances Python |
| `output/`, `checkpoint/` | générés à l'exécution (non versionnés) |

## Scripts par TP

Pour chaque TP, le premier script est la version de l'énoncé. Les autres correspondent au
travail demandé ou à des ajouts.

| TP | Thème | Scripts |
|---|---|---|
| 0 | Test de l'environnement | `test_spark.py` |
| 1 | WordCount (RDD) | `wordcount.py`, `wordcount_top5.py` |
| 2 | DataFrame batch | `analyse_batch.py`, `analyse_batch_complet.py` |
| 3 | Kafka (topic, partitions) | commandes dans `docker_command.txt` |
| 4 | Producer / Consumer Python | `producer.py`, `consumer.py`, `consumer_alertes.py` |
| 5 | Kafka + Spark Structured Streaming | `spark_streaming.py` |
| 6 | Alertes temps réel | `spark_alertes.py`, `spark_etats.py` |
| 7 | Fenêtres temporelles | `spark_fenetres.py` |
| 8 | Architecture Lambda | `speed_layer.py`, `batch_layer.py`, `serving_layer.py` |
| 9 | Clés, partitions, consumer groups | `producer_key.py`, `consumer_group.py` |
| 10 | Résilience (offsets, checkpoint) | `spark_resilience.py` |
| 11 | Qualité des données, DLQ | `producer_quality.py`, `spark_quality.py` |
| 12 | Serving Layer MongoDB | `spark_mongodb.py` |
| 13 | Dashboard Streamlit | `dashboard.py`, `dashboard_complet.py` |
| 14 | Architecture Kappa (rejeu) | `kappa_replay.py`, `kappa_statistiques.py` |

## Lancement

```bash
# Scripts batch (TP 0, 1, 2, 8 batch)
spark-submit scripts/wordcount.py

# Scripts streaming qui lisent Kafka (TP 5 à 14)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 scripts/spark_streaming.py

# Producteurs et consommateurs Python
python scripts/producer.py

# Dashboard (TP 13)
streamlit run scripts/dashboard_complet.py
```
