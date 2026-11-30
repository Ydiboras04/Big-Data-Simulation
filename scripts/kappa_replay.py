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
    .appName("KappaReplay")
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
    .option("startingOffsets", "earliest")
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

# Architecture Kappa : on relit le journal d'événements Kafka depuis le début
# (startingOffsets = earliest) avec un checkpoint NEUF. Comme ce checkpoint
# ne contient aucun offset, Spark repart vraiment de l'offset 0 de chaque
# partition et rejoue tous les événements encore conservés par Kafka.
query = (
    data.writeStream
    .format("console")
    .option(
        "truncate",
        False
    )
    .option(
        "checkpointLocation",
        "checkpoint/kappa-replay"
    )
    .outputMode("append")
    .start()
)

query.awaitTermination()
