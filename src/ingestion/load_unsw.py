
from pathlib import Path
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "unsw_nb15"

CSV_FILES = [
    str(RAW_DIR / f"UNSW-NB15_{i}.csv")
    for i in range(1, 5)
]

FEATURE_FILE = str(RAW_DIR / "UNSW-NB15_features.csv")


def main():
    spark = (
        SparkSession.builder
        .appName("UNSW-NB15-Ingestion")
        .master("local[*]")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        # Read feature names
        feature_df = (
            spark.read
            .option("header", True)
            .option("encoding", "cp1252")
            .csv(str(FEATURE_FILE))
        )

        columns = [
            row["Name"].strip()
            for row in feature_df.select("Name").collect()
        ]

        print("Number of feature names:", len(columns))

        # Read the four raw CSV files
        df = (
            spark.read
            .option("header", False)
            .option("inferSchema", False)
            .option("mode", "PERMISSIVE")
            .csv(CSV_FILES)
            .toDF(*columns)
        )

        # Initial cleaning
        print("Starting initial data cleaning...")

                # Normalize column names
        clean_names = [
            re.sub(r"\s+", "", name.strip())
            for name in df.columns
        ]

        clean_names = [
            re.sub(r"_+", "_", name)
            for name in clean_names
        ]

        df = df.toDF(*clean_names)

        # Remove unnecessary spaces around text values
        for column in df.columns:
            df = df.withColumn(
                column,
                F.trim(F.col(column))
            )

        # Count records after cleaning
        total_records = df.count()

        print("Initial cleaning completed")
        print("Total records:", total_records)
        print("Total columns:", len(df.columns))

        # Save as Parquet
        output_path = str(
            PROJECT_ROOT / "data" / "processed" / "unsw_nb15"
        )

        df.write.mode("overwrite").parquet(output_path)

        print("SUCCESS: UNSW-NB15 data saved in Parquet format")
        print("Output:", output_path)

        df.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
