
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("NIDS-Week2-Test")
    .master("local[*]")
    .getOrCreate()
)

print("Spark version:", spark.version)

data = [
    (1, "Normal"),
    (2, "Attack"),
    (3, "Normal")
]

df = spark.createDataFrame(data, ["id", "traffic_label"])

df.show()

print("Total records:", df.count())

spark.stop()
