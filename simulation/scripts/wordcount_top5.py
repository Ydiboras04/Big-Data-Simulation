"""TP 1 - Travail demandé : WordCount filtré (mots >= 4 caractères, top 5)."""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("WordCountTop5")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext

# Lecture : un RDD dont chaque élément est une ligne du fichier
texte = sc.textFile("data/texte.txt")

# Transformation flatMap : une ligne -> plusieurs mots (aplatis dans un seul RDD)
mots = texte.flatMap(lambda ligne: ligne.split())

# Transformation map : normalisation en minuscules
mots_min = mots.map(lambda mot: mot.lower())

# Transformation filter : on ignore les mots de moins de quatre caractères
mots_longs = mots_min.filter(lambda mot: len(mot) >= 4)

# Transformation map (phase Map) : chaque mot devient une paire (mot, 1)
paires = mots_longs.map(lambda mot: (mot, 1))

# Transformation reduceByKey (phase Reduce) : somme des 1 par mot
comptage = paires.reduceByKey(lambda a, b: a + b)

# Action takeOrdered : les 5 mots les plus fréquents
# (tri par fréquence décroissante, puis alphabétique pour départager les ex aequo)
top5 = comptage.takeOrdered(5, key=lambda x: (-x[1], x[0]))

print("=== Top 5 des mots (>= 4 caracteres) ===")
for mot, nombre in top5:
    print(mot, nombre)

spark.stop()
