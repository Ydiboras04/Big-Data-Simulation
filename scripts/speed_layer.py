"""TP 8 - Speed Layer : lit Kafka en continu, détecte les températures
> 35 C et écrit les alertes en Parquet dans output/alertes_stream."""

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
    .appName("SpeedLayer")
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
    .option("subscribe", "capteurs")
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

alertes = data.filter(
    col("temperature") > 35
)

# Sortie fichier (et non plus console) : chaque micro-batch ajoute des
# fichiers Parquet dans output/alertes_stream.
# Le checkpoint mémorise les offsets Kafka déjà traités : en cas de
# redémarrage, Spark reprend là où il s'était arrêté, sans doublon.
query = (
    alertes.writeStream
    .format("parquet")
    .option(
        "path",
        "output/alertes_stream"
    )
    .option(
        "checkpointLocation",
        "checkpoint/alertes"
    )
    .outputMode("append")
    .start()
)

query.awaitTermination()
