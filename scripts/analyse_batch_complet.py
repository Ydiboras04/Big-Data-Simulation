"""TP 2 - Travail progressif : analyse batch des capteurs avec Spark DataFrame."""

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, round as spark_round

SEUIL_ALERTE = 35

spark = (
    SparkSession.builder
    .appName("AnalyseCapteursComplet")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lecture : le fichier complet est déjà disponible -> traitement batch
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/capteurs.csv")
)

# 1. Nombre total de mesures (action count)
print("=== 1. Nombre total de mesures ===")
print(df.count())

# 2. Humidité moyenne par zone (agrégation groupBy + avg)
print("=== 2. Humidite moyenne par zone ===")
(
    df.groupBy("zone")
    .agg(spark_round(avg("humidite"), 2).alias("humidite_moyenne"))
    .orderBy("zone")
    .show()
)

# 3. Zone ayant la température moyenne la plus élevée
print("=== 3. Zone la plus chaude (temperature moyenne) ===")
zone_max = (
    df.groupBy("zone")
    .agg(avg("temperature").alias("temperature_moyenne"))
    .orderBy(col("temperature_moyenne").desc())
    .first()
)
print(f"{zone_max['zone']} : {zone_max['temperature_moyenne']:.2f} C")

# 4. Nombre d'alertes (> 35 C) par zone
print(f"=== 4. Nombre d'alertes (temperature > {SEUIL_ALERTE}) par zone ===")
resultat = (
    df.filter(col("temperature") > SEUIL_ALERTE)
    .groupBy("zone")
    .count()
)
resultat.show()

# 5. Enregistrement du résultat au format Parquet (sortie)
print("=== 5. Ecriture Parquet : output/alertes_batch ===")
resultat.write.mode("overwrite").parquet("output/alertes_batch")

# Vérification : relecture du Parquet écrit
spark.read.parquet("output/alertes_batch").show()

spark.stop()
