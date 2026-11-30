"""LogWatch - traitement Spark Structured Streaming des logs web.

Kafka "logs-web"
   -> parsing JSON + validation (motif de rejet)
   -> 3 requêtes streaming :
      1. valides   -> MongoDB logs (historique) + alertes      (foreachBatch)
      2. fenêtres  -> MongoDB stats_fenetres (30 s par URL)    (foreachBatch)
      3. invalides -> Kafka "logs-web-erreurs" (DLQ) + MongoDB rejets

Lancement (depuis la racine du dépôt) :
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
        app/spark_logs.py
"""

import os
from datetime import datetime, timezone

from pymongo import MongoClient, ReplaceOne, UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    concat_ws,
    count,
    date_format,
    from_json,
    lit,
    max as spark_max,
    round as spark_round,
    struct,
    sum as spark_sum,
    to_json,
    try_to_timestamp,
    when,
    window,
)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

KAFKA = "localhost:9092"
TOPIC_LOGS = "logs-web"
TOPIC_DLQ = "logs-web-erreurs"
MONGO_URI = "mongodb://localhost:27017"
BASE = "logsweb"
# Checkpoint rangé dans le dossier de l'app, quel que soit le dossier
# depuis lequel on lance spark-submit.
CHECKPOINT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "checkpoint")

SEUIL_LENTEUR_MS = 2000      # alerte "réponse lente"
SEUIL_TAUX_ERREUR = 20.0     # alerte de fenêtre : % de réponses 5xx
DUREE_FENETRE = "30 seconds"
RETARD_TOLERE = "1 minute"   # watermark

spark = (
    SparkSession.builder
    .appName("MiniProjetLogsWeb")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("url", StringType(), True),
    StructField("methode", StringType(), True),
    StructField("utilisateur", StringType(), True),
    StructField("code_http", IntegerType(), True),
    StructField("duree_ms", IntegerType(), True),
    StructField("timestamp", StringType(), True),
])

# --------------------------------------------------------------------------
# 1. Ingestion
# --------------------------------------------------------------------------
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC_LOGS)
    .option("startingOffsets", "earliest")
    .load()
)

# On garde la position Kafka (partition, offset) : elle sert d'identifiant
# unique et stable pour chaque message (voir "idempotence" plus bas).
logs = (
    raw.selectExpr(
        "CAST(value AS STRING) AS json",
        "partition",
        "offset",
    )
    .withColumn("d", from_json(col("json"), schema))
    .select("json", "partition", "offset", "d.*")
    # try_to_timestamp : renvoie null si la date est illisible. to_timestamp
    # lèverait une erreur (mode ANSI actif par défaut dans Spark 4) et
    # ferait planter tout le stream pour un seul message incorrect.
    .withColumn("event_time", try_to_timestamp(col("timestamp")))
)

# --------------------------------------------------------------------------
# 2. Validation : UNE seule colonne "motif" (null = message valide).
#    Chaque message reçoit exactement un statut, ce qui évite le piège du
#    TP 11 (avec deux filtres séparés, un null pouvait n'aller nulle part).
# --------------------------------------------------------------------------
motif = (
    when(
        col("url").isNull() & col("utilisateur").isNull()
        & col("code_http").isNull() & col("duree_ms").isNull()
        & col("timestamp").isNull(),
        "JSON_INVALIDE",
    )
    .when(col("url").isNull(), "URL_MANQUANTE")
    .when(col("utilisateur").isNull(), "UTILISATEUR_MANQUANT")
    .when(
        col("code_http").isNull() | ~col("code_http").between(100, 599),
        "CODE_HTTP_INVALIDE",
    )
    .when(
        col("duree_ms").isNull() | ~col("duree_ms").between(0, 60000),
        "DUREE_INVALIDE",
    )
    .when(col("event_time").isNull(), "TIMESTAMP_INVALIDE")
)

logs = logs.withColumn("motif", motif)

valides = (
    logs.filter(col("motif").isNull())
    .withColumn(
        "classe",
        concat_ws("", (col("code_http") / 100).cast("int").cast("string"), lit("xx")),
    )
    # Règles d'alerte par requête (concat_ws ignore les null).
    .withColumn(
        "alerte",
        concat_ws(
            ",",
            when(col("code_http") >= 500, "ERREUR_SERVEUR"),
            when(col("duree_ms") > SEUIL_LENTEUR_MS, "REPONSE_LENTE"),
        ),
    )
)

invalides = logs.filter(col("motif").isNotNull())


# --------------------------------------------------------------------------
# Persistance MongoDB
# --------------------------------------------------------------------------
def mongo():
    return MongoClient(MONGO_URI)[BASE]


def creer_index():
    db = mongo()
    db.logs.create_index("timestamp")
    db.alertes.create_index("timestamp")
    db.rejets.create_index("recu_le")
    db.stats_fenetres.create_index("fenetre_debut")
    db.client.close()


def id_kafka(row):
    # Identifiant déterministe : rejouer un batch réécrit les mêmes
    # documents au lieu de créer des doublons (idempotence).
    return f"{TOPIC_LOGS}-{row['partition']}-{row['offset']}"


CHAMPS_LOG = ["url", "methode", "utilisateur", "code_http", "duree_ms",
              "timestamp", "classe", "alerte", "partition", "offset"]


def sauver_valides(batch_df, batch_id):
    rows = batch_df.select(*CHAMPS_LOG).collect()
    if not rows:
        return

    logs_ops, alertes_ops = [], []
    for row in rows:
        doc = row.asDict()
        doc["_id"] = id_kafka(doc)
        logs_ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if doc["alerte"]:
            alertes_ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))

    db = mongo()
    db.logs.bulk_write(logs_ops, ordered=False)
    if alertes_ops:
        db.alertes.bulk_write(alertes_ops, ordered=False)
    db.client.close()
    print(f"[valides] batch {batch_id} : {len(logs_ops)} logs, "
          f"{len(alertes_ops)} alertes")


def sauver_fenetres(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    ops = []
    for row in rows:
        doc = row.asDict()
        doc["_id"] = f"{doc['fenetre_debut']}|{doc['url']}"
        # Mode update : une fenêtre peut être envoyée plusieurs fois avec des
        # valeurs plus complètes -> upsert sur (début de fenêtre, URL).
        ops.append(UpdateOne({"_id": doc["_id"]}, {"$set": doc}, upsert=True))

    db = mongo()
    db.stats_fenetres.bulk_write(ops, ordered=False)
    db.client.close()
    print(f"[fenetres] batch {batch_id} : {len(ops)} fenetres mises a jour")


def sauver_invalides(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # a) Dead Letter Queue Kafka : le message d'origine + le motif de rejet.
    (
        batch_df.select(
            to_json(struct(
                col("motif"),
                col("json").alias("message_original"),
                col("partition"),
                col("offset"),
            )).alias("value")
        )
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", TOPIC_DLQ)
        .save()
    )

    # b) Copie dans MongoDB pour que le dashboard puisse les afficher
    #    sans lire Kafka.
    rows = batch_df.select("motif", "json", "partition", "offset").collect()
    ops = []
    for row in rows:
        doc = {
            "_id": id_kafka(row),
            "motif": row["motif"],
            "message_original": row["json"],
            "partition": row["partition"],
            "offset": row["offset"],
            "recu_le": datetime.now(timezone.utc).isoformat(),
        }
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))

    db = mongo()
    db.rejets.bulk_write(ops, ordered=False)
    db.client.close()
    print(f"[invalides] batch {batch_id} : {len(ops)} messages vers la DLQ")


# --------------------------------------------------------------------------
# 3. Agrégation sur fenêtre temporelle (event time + watermark)
# --------------------------------------------------------------------------
fenetres = (
    valides
    .withWatermark("event_time", RETARD_TOLERE)
    .groupBy(window(col("event_time"), DUREE_FENETRE), col("url"))
    .agg(
        count("*").alias("requetes"),
        spark_sum(when(col("code_http") >= 500, 1).otherwise(0)).alias("erreurs_5xx"),
        spark_sum(when(col("code_http").between(400, 499), 1).otherwise(0)).alias("erreurs_4xx"),
        spark_round(avg("duree_ms"), 1).alias("duree_moyenne_ms"),
        spark_max("duree_ms").alias("duree_max_ms"),
    )
    .withColumn(
        "taux_erreur",
        spark_round(col("erreurs_5xx") * 100.0 / col("requetes"), 1),
    )
    .withColumn("alerte", col("taux_erreur") >= SEUIL_TAUX_ERREUR)
    .select(
        date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("fenetre_debut"),
        date_format(col("window.end"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("fenetre_fin"),
        "url", "requetes", "erreurs_5xx", "erreurs_4xx",
        "duree_moyenne_ms", "duree_max_ms", "taux_erreur", "alerte",
    )
)

# --------------------------------------------------------------------------
# 4. Démarrage des 3 requêtes (chacune avec son propre checkpoint)
# --------------------------------------------------------------------------
creer_index()

q_valides = (
    valides.writeStream
    .foreachBatch(sauver_valides)
    .option("checkpointLocation", f"{CHECKPOINT}/valides")
    .start()
)

q_fenetres = (
    fenetres.writeStream
    .outputMode("update")
    .foreachBatch(sauver_fenetres)
    .option("checkpointLocation", f"{CHECKPOINT}/fenetres")
    .start()
)

q_invalides = (
    invalides.writeStream
    .foreachBatch(sauver_invalides)
    .option("checkpointLocation", f"{CHECKPOINT}/invalides")
    .start()
)

print("Pipeline demarre : logs-web -> validation -> MongoDB / DLQ")
spark.streams.awaitAnyTermination()
