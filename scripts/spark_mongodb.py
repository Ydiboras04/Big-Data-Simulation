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
from pymongo import MongoClient

spark = (
    SparkSession.builder
    .appName("KafkaSparkMongoDB")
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


# Serving Layer : chaque micro-batch est écrit dans MongoDB.
#   - bigdata.mesures         : historique complet (une ligne par mesure)
#   - bigdata.capteurs_latest : dernier état connu de chaque capteur
def save_to_mongodb(batch_df, batch_id):

    rows = batch_df.collect()

    if not rows:
        return

    client = MongoClient(
        "mongodb://localhost:27017"
    )

    db = client["bigdata"]

    historique = db["mesures"]
    latest = db["capteurs_latest"]

    documents = [
        row.asDict(recursive=True)
        for row in rows
    ]

    # CORRECTION par rapport à l'énoncé :
    # insert_many() ajoute un champ "_id" dans les dictionnaires qu'on lui
    # passe. Si on réutilise ensuite ces mêmes dictionnaires dans le "$set",
    # MongoDB essaie de changer le _id du document capteurs_latest existant
    # et lève "Performing an update on the path '_id' would modify the
    # immutable field '_id'" dès qu'un capteur revient dans un 2e batch.
    # On insère donc des copies, et les documents d'origine restent sans _id.
    historique.insert_many(
        [dict(document) for document in documents]
    )

    for document in documents:

        latest.update_one(
            {
                "capteur_id":
                    document["capteur_id"]
            },
            {
                "$set": document
            },
            upsert=True
        )

    client.close()


query = (
    data.writeStream
    .foreachBatch(save_to_mongodb)
    .option(
        "checkpointLocation",
        "checkpoint/mongodb"
    )
    .start()
)

query.awaitTermination()
