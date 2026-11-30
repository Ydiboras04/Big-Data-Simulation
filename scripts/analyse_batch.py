from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, max, min, col

spark = (
    SparkSession.builder
    .appName("AnalyseCapteurs")
    .master("local[*]")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/capteurs.csv")
)

print("=== Schema ===")
df.printSchema()

print("=== Donnees ===")
df.show()

print("=== Temperature moyenne par zone ===")
df.groupBy("zone").agg(
    avg("temperature").alias("temperature_moyenne")
).show()

print("=== Statistiques ===")
df.agg(
    min("temperature").alias("minimum"),
    max("temperature").alias("maximum"),
    avg("temperature").alias("moyenne")
).show()

print("=== Alertes temperature > 35 ===")
df.filter(
    col("temperature") > 35
).show()

spark.stop()
