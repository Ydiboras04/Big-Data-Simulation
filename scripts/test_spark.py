from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("TestSpark")
    .master("local[*]")
    .getOrCreate()
)

print("Version Spark :", spark.version)

data = [
    ("Antananarivo", 25.0),
    ("Toamasina", 30.0),
    ("Antsirabe", 20.0)
]

df = spark.createDataFrame(data, ["ville", "temperature"])

df.show()

spark.stop()