from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    when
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
    .appName("KafkaSparkEtats")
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

# Travail demandé : classer chaque mesure en trois catégories
#   NORMAL    T <= 35
#   ALERTE    35 < T <= 40
#   CRITIQUE  T > 40
# Le seuil le plus élevé est testé en premier : when() s'arrête
# à la première condition vraie.
data2 = data.withColumn(
    "etat",
    when(col("temperature") > 40, "CRITIQUE")
    .when(col("temperature") > 35, "ALERTE")
    .otherwise("NORMAL")
)

# On n'affiche que le capteur, la zone, la température et l'état
resultat = data2.select(
    "capteur_id",
    "zone",
    "temperature",
    "etat"
)

query = (
    resultat.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .start()
)

query.awaitTermination()
