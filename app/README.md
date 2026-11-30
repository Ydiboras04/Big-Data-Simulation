# LogWatch : supervision des logs d'un site web en temps réel

**LogWatch** surveille un site de commerce en ligne à partir de ses logs de requêtes HTTP.
Chaque requête (page visitée, utilisateur, code HTTP, temps de réponse) est envoyée dans
Kafka, analysée à la volée par Spark, enregistrée dans MongoDB et affichée dans un tableau de
bord qui se met à jour toutes les 2 secondes.

Ce que l'application permet de voir :

- **l'état du site en direct** : nombre de requêtes, taux d'erreurs serveur (5xx) et temps de
  réponse moyen sur les 5 dernières minutes ;
- **les incidents** : quand une page dépasse 20 % d'erreurs sur une fenêtre de 30 s, un bandeau
  rouge l'annonce (par exemple « Incident sur /paiement ») ;
- **les requêtes problématiques** : chaque erreur 5xx et chaque réponse de plus de 2 s est
  enregistrée comme alerte ;
- **les pages lentes ou fragiles** : temps de réponse et taux d'erreur par page, et répartition
  des codes HTTP ;
- **les logs inexploitables** : les messages incorrects ne bloquent pas le traitement ; ils sont
  écartés avec leur motif de rejet dans une Dead Letter Queue.

Le trafic est simulé : 6 pages, 50 utilisateurs, environ 5 requêtes par seconde, une panne de
`/paiement` toutes les 90 secondes et environ 4 % de messages volontairement incorrects.

*Réalisé dans le cadre du TP 15 (mini-projet Big Data intégré, scénario C : logs d'un site web).*

## Architecture

```mermaid
flowchart LR
    P["producer_logs.py<br/>simulateur de trafic<br/>~5 requêtes/s"]
    K[("Kafka<br/>logs-web<br/>3 partitions<br/>clé = utilisateur")]
    S["spark_logs.py<br/>Spark Structured Streaming"]
    V{"Validation<br/>motif de rejet"}
    DLQ[("Kafka<br/>logs-web-erreurs<br/>Dead Letter Queue")]
    M[("MongoDB logsweb<br/>logs · alertes<br/>stats_fenetres · rejets")]
    D["dashboard_logs.py<br/>Streamlit"]

    P -- JSON --> K --> S --> V
    V -- valides --> A["Alertes par requête<br/>+ fenêtres de 30 s par URL"] --> M
    V -- invalides --> DLQ
    V -- invalides --> M
    M --> D
```

```
producer_logs.py ──JSON──► Kafka logs-web ──► Spark ──► validation ─┬─ valides ──► alertes + fenêtres 30 s ──► MongoDB ──► Streamlit
  (simulation)              (3 partitions)                          └─ invalides ──► Kafka logs-web-erreurs (DLQ) + MongoDB rejets
```

## Contenu

| Fichier | Rôle |
|---|---|
| `producer_logs.py` | Simule le trafic : 6 pages, 50 utilisateurs, incident périodique sur `/paiement`, ~4 % de messages incorrects |
| `spark_logs.py` | Validation, alertes, agrégation sur fenêtres de 30 s, écriture MongoDB et DLQ (3 requêtes streaming, 3 checkpoints) |
| `dashboard_logs.py` | Tableau de bord Streamlit, rafraîchi toutes les 2 s |
| `commandes_kafka.txt` | Commandes Kafka et MongoDB (création, vérification, réinitialisation) |
| `requirements.txt` | Dépendances Python |
| `RAPPORT.md` | Rapport du projet (TP 15) |
| `captures/` | Captures du tableau de bord pendant le test |

## Installation

Prérequis : Python 3.10+, Java 17, Docker.

```bash
# Depuis la racine du dépôt
python -m venv .venv
source .venv/bin/activate            # Windows : .venv\Scripts\activate
pip install -r app/requirements.txt   # pyspark, kafka-python, pandas, pymongo, streamlit

# Kafka et MongoDB
docker run -d --name kafka -p 9092:9092 apache/kafka:4.3.1
docker run -d --name mongodb -p 27017:27017 mongo:8

# Topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic logs-web \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic logs-web-erreurs \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

## Lancement

Les commandes ci-dessous se lancent depuis la racine du dépôt. Les checkpoints Spark sont
créés dans `app/checkpoint/`, quel que soit le dossier de lancement.

```bash
# Terminal 1 : traitement Spark
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 app/spark_logs.py

# Terminal 2 : simulateur de trafic
python app/producer_logs.py

# Terminal 3 : tableau de bord (http://localhost:8501)
streamlit run app/dashboard_logs.py
```

Toutes les 90 secondes, `/paiement` tombe en panne pendant 20 secondes (erreurs 503, réponses
lentes). Le tableau de bord affiche alors un bandeau rouge « Incident sur /paiement ».

## Format d'un message

```json
{
  "url": "/paiement",
  "methode": "POST",
  "utilisateur": "user_017",
  "code_http": 503,
  "duree_ms": 4210,
  "timestamp": "2026-11-30T12:05:41.183021+00:00"
}
```

## Couverture des contraintes du TP 15

| # | Contrainte | Réalisation |
|---|---|---|
| 1 | Producteur Python | `producer_logs.py` |
| 2 | Au moins un topic Kafka | `logs-web` et `logs-web-erreurs` |
| 3 | Au moins trois partitions | `logs-web` : 3 partitions, clé = utilisateur |
| 4 | Messages JSON | oui |
| 5 | Spark Structured Streaming | `spark_logs.py` |
| 6 | Règle d'alerte | requête 5xx, requête > 2 s, fenêtre avec plus de 20 % d'erreurs 5xx |
| 7 | Agrégation | nombre de requêtes, erreurs, temps moyen et maximum par URL |
| 8 | Fenêtre temporelle | fenêtres de 30 s sur l'heure de l'événement, watermark de 1 min |
| 9 | Données incorrectes | colonne `motif`, DLQ Kafka et collection `rejets` |
| 10 | Checkpoint | `app/checkpoint/{valides,fenetres,invalides}` |
| 11 | Persistance | MongoDB `logsweb` (écriture idempotente) |
| 12 | Tableau de bord | `dashboard_logs.py` |
| 13 | Schéma d'architecture | ci-dessus |

## Dépannage

| Problème | Solution |
|---|---|
| `Failed to find data source: kafka` | ajouter `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0` |
| Le dashboard affiche « Aucune donnee » | vérifier que `spark_logs.py` et le producteur tournent |
| Repartir de zéro | voir « Réinitialisation complète » dans `commandes_kafka.txt` |
| Port déjà utilisé | Kafka 9092, MongoDB 27017, Streamlit 8501 |
