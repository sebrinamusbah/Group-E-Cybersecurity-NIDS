
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("NIDS-HDFS-Connection-Test")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

hdfs_path = "hdfs://localhost:9000/test/spark-check-week2"

try:
    # Write test data to HDFS
    test_data = [
        "Spark can write to HDFS",
        "Week 2 connection test successful"
    ]

    spark.sparkContext.parallelize(test_data).saveAsTextFile(hdfs_path)

    print("SUCCESS: Data written to HDFS")

    # Read the data back from HDFS
    result = spark.sparkContext.textFile(hdfs_path).collect()

    print("\nData read from HDFS:")
    for line in result:
        print(line)

    print("\nSUCCESS: Spark can read and write to HDFS")

finally:
    spark.stop()
