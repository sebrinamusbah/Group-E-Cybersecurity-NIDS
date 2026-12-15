
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "bro_logs"
OUTPUT_DIR = PROJECT_ROOT / "data" / "processed"


def load_bro_log(spark, filename, output_name):
    file_path = RAW_DIR / filename

    print(f"\nProcessing {filename}...")

    # Read the log file as text
    raw_df = spark.read.text(str(file_path))

    # Read field names from the #fields metadata line
    fields_line = (
        raw_df
        .filter(F.col("value").startswith("#fields"))
        .first()
    )

    if fields_line is None:
        raise ValueError(f"No #fields metadata found in {filename}")

    columns = fields_line["value"].split("\t")[1:]

    # Keep actual records and exclude metadata/comment lines
    records_df = raw_df.filter(
        ~F.col("value").startswith("#")
    ).filter(
        F.trim(F.col("value")) != ""
    )

    # Split tab-separated records
    split_df = records_df.select(
        F.split(F.col("value"), "\t", -1).alias("fields")
    )

    # Convert fields into separate columns
    df = split_df.select(
        *[
            F.col("fields").getItem(i).alias(column)
            for i, column in enumerate(columns)
        ]
    )

    # Initial cleaning
    for column in df.columns:
     df = df.withColumn(
        column,
        F.trim(F.col(f"`{column}`"))
    )

    total_records = df.count()

    print(f"Columns: {len(df.columns)}")
    print(f"Records: {total_records}")

    # Save as Parquet
    output_path = str(OUTPUT_DIR / output_name)

    df.write.mode("overwrite").parquet(output_path)

    print(f"SUCCESS: {filename} saved as Parquet")
    print(f"Output: {output_path}")

    df.show(5, truncate=False)


def main():
    spark = (
        SparkSession.builder
        .appName("BRO-Zeek-Log-Ingestion")
        .master("local[*]")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        load_bro_log(spark, "conn.log", "bro_conn")
        load_bro_log(spark, "dns.log", "bro_dns")

        print("\nAll BRO/Zeek logs processed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
