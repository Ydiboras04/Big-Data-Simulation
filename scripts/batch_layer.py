"""TP 8 - Batch Layer : recalcule les statistiques à partir de
l'historique complet (data/capteurs.csv) et les écrit en Parquet."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg

spark = (
    SparkSession.builder
    .appName("BatchLayer")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

historique = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/capteurs.csv")
)

stats_batch = (
    historique
    .groupBy("zone")
    .agg(
        avg("temperature")
        .alias("temperature_moyenne")
    )
)

stats_batch.show()

# mode overwrite : chaque exécution du batch remplace entièrement
# la vue précédente (recalcul complet à partir de l'historique)
stats_batch.write.mode("overwrite").parquet(
    "output/statistiques_batch"
)

spark.stop()
