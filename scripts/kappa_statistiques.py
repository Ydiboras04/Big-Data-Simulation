from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    count,
    avg,
    max as spark_max,
    min as spark_min,
    sum as spark_sum,
    when,
    round as spark_round
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)

# TP 14 - étape 7 : recalculer une statistique DIFFÉRENTE à partir des
# mêmes événements, sans chaîne batch.
#
# En Lambda, un nouveau calcul sur l'historique demande un job batch séparé
# (batch_layer.py au TP 8). En Kappa, on écrit simplement un nouveau
# traitement streaming, on le fait démarrer au début du journal Kafka
# (earliest) avec un checkpoint neuf, et il recalcule tout l'historique
# avant de continuer en temps réel avec le même code.
#
# Nouvelle statistique : par capteur, nombre de mesures, température
# moyenne / min / max et nombre d'alertes (> 35 °C).
# Les règles de qualité du TP 11 sont appliquées après coup : les
# événements invalides déjà présents dans le journal sont écartés.

spark = (
    SparkSession.builder
    .appName("KappaStatistiques")
    .master("local[*]")
    # 200 partitions de shuffle par défaut : beaucoup trop pour 10 capteurs
    # en local, chaque micro-batch serait inutilement lent.
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("capteur_id", IntegerType(), True),
    StructField("zone", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidite", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "capteurs-v2")
    .option("startingOffsets", "earliest")
    .load()
)

data = (
    raw.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("d"))
    .select("d.*")
)

valides = data.filter(
    col("capteur_id").isNotNull()
    & col("temperature").isNotNull()
    & col("temperature").between(-20, 60)
    & col("zone").isin("Nord", "Sud", "Est")
)

stats = (
    valides
    .groupBy("capteur_id")
    .agg(
        count("*").alias("mesures"),
        spark_round(avg("temperature"), 2).alias("temp_moyenne"),
        spark_min("temperature").alias("temp_min"),
        spark_max("temperature").alias("temp_max"),
        spark_sum(
            when(col("temperature") > 35, 1).otherwise(0)
        ).alias("alertes")
    )
    .orderBy("capteur_id")
)

# Mode "complete" : à chaque micro-batch, la table entière des statistiques
# (10 lignes) est réaffichée avec les valeurs mises à jour.
query = (
    stats.writeStream
    .format("console")
    .option("truncate", False)
    .option("checkpointLocation", "checkpoint/kappa-stats")
    .outputMode("complete")
    .start()
)

query.awaitTermination()
