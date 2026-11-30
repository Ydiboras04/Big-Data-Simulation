"""TP 11 - Qualité des données : sépare le flux valide (console)
du flux invalide, envoyé dans le topic Kafka capteurs-erreurs
(Dead Letter Queue)."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_json,
    struct
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)

spark = (
    SparkSession.builder
    .appName("SparkQuality")
    .master("local[*]")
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
    .option("startingOffsets", "latest")
    .load()
)

json_data = raw.selectExpr(
    "CAST(value AS STRING) AS json"
)

data = (
    json_data
    .select(from_json(col("json"), schema).alias("d"))
    .select("d.*")
)

# Règles de qualité : un événement est valide si
#   - il a un identifiant de capteur,
#   - il a une température comprise entre -20 et 60 C,
#   - sa zone fait partie des zones connues.
valides = data.filter(
    col("capteur_id").isNotNull()
    & col("temperature").isNotNull()
    & col("temperature").between(-20, 60)
    & col("zone").isin(
        "Nord",
        "Sud",
        "Est"
    )
)

# Négation des règles : au moins une condition n'est pas respectée.
# Un JSON illisible donne une ligne entièrement null -> capteur_id null
# -> il part aussi dans les invalides.
invalides = data.filter(
    col("capteur_id").isNull()
    | col("temperature").isNull()
    | (~col("temperature").between(-20, 60))
    | (~col("zone").isin(
        "Nord",
        "Sud",
        "Est"
    ))
)

# Le sink Kafka attend une colonne "value" : on réemballe chaque ligne
# invalide en JSON
invalides_kafka = invalides.select(
    to_json(
        struct("*")
    ).alias("value")
)

# Dead Letter Queue : les erreurs sont écrites dans un topic dédié,
# avec leur propre checkpoint
query_erreurs = (
    invalides_kafka.writeStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "localhost:9092"
    )
    .option(
        "topic",
        "capteurs-erreurs"
    )
    .option(
        "checkpointLocation",
        "checkpoint/erreurs"
    )
    .outputMode("append")
    .start()
)

# En parallèle, le flux valide est affiché dans la console
query_valides = (
    valides.writeStream
    .format("console")
    .option(
        "truncate",
        False
    )
    .outputMode("append")
    .start()
)

query_valides.awaitTermination()
