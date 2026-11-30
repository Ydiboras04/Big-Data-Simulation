"""TP 8 - Serving Layer simplifiée : lit les résultats des deux couches
(Parquet) et les présente ensemble, comme le ferait une application."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, max, round as spark_round

spark = (
    SparkSession.builder
    .appName("ServingLayer")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Vue batch : statistiques historiques (précises, mais recalculées rarement)
stats_batch = spark.read.parquet("output/statistiques_batch")

# Vue temps réel : alertes récentes produites par la Speed Layer
alertes_stream = spark.read.parquet("output/alertes_stream")

print("=== Vue batch : temperature moyenne historique par zone ===")
stats_batch.select(
    "zone",
    spark_round("temperature_moyenne", 2).alias("temperature_moyenne")
).orderBy("zone").show()

print("=== Vue temps reel : alertes recentes par zone ===")
alertes_par_zone = (
    alertes_stream
    .groupBy("zone")
    .agg(
        count("*").alias("nb_alertes"),
        max("temperature").alias("temperature_max")
    )
)
alertes_par_zone.orderBy("zone").show()

print("=== Vue combinee (batch + temps reel) ===")
(
    stats_batch
    .join(alertes_par_zone, on="zone", how="full_outer")
    .na.fill({"nb_alertes": 0})
    .orderBy("zone")
    .show()
)

spark.stop()
