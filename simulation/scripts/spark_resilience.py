"""TP 10 - Tolérance aux pannes : lit capteurs-v2 et écrit en Parquet
avec un checkpoint, pour pouvoir reprendre après une interruption."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json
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
    .appName("SparkResilience")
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

# startingOffsets ("latest" ci-dessus) ne sert qu'au TOUT PREMIER lancement.
# Ensuite, Spark relit checkpoint/resilience et reprend aux offsets Kafka
# déjà enregistrés : les messages produits pendant l'arrêt sont traités.
query = (
    data.writeStream
    .format("parquet")
    .option(
        "path",
        "output/resilience"
    )
    .option(
        "checkpointLocation",
        "checkpoint/resilience"
    )
    .outputMode("append")
    .start()
)

query.awaitTermination()
