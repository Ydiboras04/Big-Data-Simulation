from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("WordCount")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext

texte = sc.textFile("data/texte.txt")

mots = texte.flatMap(lambda ligne: ligne.split())

paires = mots.map(lambda mot: (mot.lower(), 1))

comptage = paires.reduceByKey(lambda a, b: a + b)

resultats = comptage.sortBy(
    lambda x: x[1],
    ascending=False
).collect()

for mot, nombre in resultats:
    print(mot, nombre)

spark.stop()
