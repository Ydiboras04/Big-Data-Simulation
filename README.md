# Big Data Simulation : Kafka, Spark et Python

Travaux pratiques Big Data autour du **traitement de flux en temps réel** : ingestion avec
Kafka, traitement avec Spark (batch et Structured Streaming), stockage dans MongoDB et
visualisation avec Streamlit.

```
Source simulée ──► Kafka ──► Spark Structured Streaming ──► MongoDB ──► Dashboard Streamlit
```

## Contenu du dépôt

| Dossier | Contenu | Documentation |
|---|---|---|
| [`simulation/`](simulation/) | **TP 0 à 14** : capteurs IoT simulés, du WordCount aux architectures Lambda et Kappa | [simulation/README.md](simulation/README.md) |
| [`app/`](app/) | **TP 15, LogWatch** : application de supervision des logs d'un site web en temps réel (mini-projet) | [app/README.md](app/README.md) · [rapport](app/RAPPORT.md) |

## Technologies

| Outil | Version | Rôle |
|---|---|---|
| Python | 3.10+ | producteurs, scripts, dashboard |
| Apache Spark (PySpark) | 4.2.0 | traitement batch et streaming |
| Apache Kafka | 4.3.1 (Docker, mode KRaft) | ingestion et journal d'événements |
| MongoDB | 8 (Docker) | Serving Layer |
| Streamlit | 1.37+ | tableaux de bord |
| Java | 17 | nécessaire pour Spark |

## Démarrage rapide

```bash
git clone https://github.com/Ydiboras04/Big-Data-Simulation.git
cd Big-Data-Simulation

python -m venv .venv
source .venv/bin/activate              # Windows : .venv\Scripts\activate
pip install -r simulation/requirements.txt

docker run -d --name kafka -p 9092:9092 apache/kafka:4.3.1
docker run -d --name mongodb -p 27017:27017 mongo:8
```

Ensuite, suivre le README du dossier voulu : [simulation](simulation/README.md) pour les TP,
[app](app/README.md) pour l'application LogWatch.

## Releases

Chaque TP a une release GitHub qui pointe vers le commit où il a été réalisé, avec une
description du travail et des résultats obtenus.

> Les releases des TP 0 à 14 datent d'avant la réorganisation en dossiers : dans ces versions,
> les scripts se trouvent dans `scripts/` à la racine.
