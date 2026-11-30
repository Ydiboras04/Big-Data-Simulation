from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    avg,
    count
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
    .appName("KafkaSparkFenetres")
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

# Temps de l'événement : on convertit le timestamp ISO du message
# (ex. 2026-11-30T07:49:33.741435+00:00) en vrai type timestamp Spark
stream = data.withColumn(
    "event_time",
    to_timestamp("timestamp")
)

# Agrégation par fenêtre de 10 secondes et par zone.
# Le watermark de 20 s indique à Spark combien de temps attendre
# les messages en retard avant de considérer une fenêtre comme close
# (et de libérer son état en mémoire).
stats = (
    stream
    .withWatermark("event_time", "20 seconds")
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("zone")
    )
    .agg(
        avg("temperature").alias("temperature_moyenne"),
        count("*").alias("nb_mesures")
    )
)

# Mode update : à chaque micro-batch, Spark n'affiche que les
# fenêtres dont le résultat a changé
query = (
    stats.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", False)
    .start()
)

query.awaitTermination()
