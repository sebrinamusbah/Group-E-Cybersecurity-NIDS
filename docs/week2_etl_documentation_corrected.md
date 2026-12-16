<div align="center">

# GROUP E

## CYBERSECURITY AND NETWORK INTRUSION DETECTION SYSTEM

### WEEK 2: ETL PIPELINE IMPLEMENTATION

**TECHNICAL DOCUMENTATION**

<br><br>

**Group Members**

| No. | Full Name               | Student ID  |
| --: | ----------------------- | ----------- |
|   1 | Sebrina Musbah          | NSR/829/15  |
|   2 | Tesgazeab Solomon       | NSR/951/15  |
|   3 | Yonatan Shitaye         | NSR/1019/15 |
|   4 | Natnael Samson          | NSR/738/15  |
|   5 | Achok Elizabeth William | NSR/1065/15 |
|   6 | Ermias Getnet           | NSR/344/15  |

<br><br>

            **Submission Date: 16 December 2026**

</div>

<div style="page-break-after: always;"></div>

# Table of Contents

1. Project Overview
2. Dataset Description
3. Technologies and Development Environment
4. ETL Pipeline Design and Implementation
5. Initial Data Cleaning
6. Processing Results
7. Output Storage
8. How to Run the Pipelines
9. Scope and Limitations
10. Conclusion
11. Appendix A: Execution Evidence

<div style="page-break-after: always;"></div>

# 1. Project Overview

This document describes the Week 2 data engineering work completed by Group E for the Cybersecurity and Network Intrusion Detection System project.

The main objective of this stage is to develop functional Extract, Transform, and Load (ETL) pipelines using Apache Spark. The pipelines ingest network traffic datasets, perform initial data cleaning and structural transformations, and store the processed data in Parquet format. The processed datasets are also uploaded to the Hadoop Distributed File System (HDFS).

The implementation uses PySpark to process the structured UNSW-NB15 dataset and semi-structured BRO/Zeek network logs.

## 1.1 Week 2 Objectives

The main objectives of this stage are:

- Begin data ingestion from the selected network datasets.
- Develop the first functional ETL pipelines.
- Perform initial data cleaning and data preparation.
- Combine the four UNSW-NB15 CSV files into one dataset.
- Process BRO/Zeek connection and DNS logs.
- Store processed datasets in Parquet format.
- Upload and verify processed datasets in HDFS.
- Document the implementation and execution process.

# 2. Dataset Description

## 2.1 UNSW-NB15 Dataset

UNSW-NB15 is the main structured network intrusion detection dataset used in this project.

**Dataset source:**  
https://research.unsw.edu.au/projects/unsw-nb15-dataset

The project uses the following input files:

- `UNSW-NB15_1.csv`
- `UNSW-NB15_2.csv`
- `UNSW-NB15_3.csv`
- `UNSW-NB15_4.csv`
- `UNSW-NB15_features.csv`

The four raw CSV files contain records without column headers. The separate feature-definition file provides the corresponding feature names.

The four data files are read and combined into one Spark DataFrame, with the 49 feature names assigned as column names.

## 2.2 BRO/Zeek Logs

In addition to UNSW-NB15, the project processes two semi-structured network log files:

- `conn.log`
- `dns.log`

These logs use tab-separated records. Their `#fields` metadata lines contain the field names required to structure the records.

The connection and DNS logs are processed separately because they contain different fields and record structures.

# 3. Technologies and Development Environment

The following technologies were used to implement the Week 2 ETL pipelines.

| Technology             | Version / Purpose        |
| ---------------------- | ------------------------ |
| Operating System       | Windows 11               |
| Python                 | 3.11.9                   |
| Apache Spark / PySpark | 3.5.7                    |
| Apache Hadoop          | 3.3.6                    |
| Java                   | 11                       |
| Parquet                | Processed data storage   |
| Snappy                 | Parquet compression      |
| HDFS                   | Distributed data storage |

Apache Spark handles data ingestion and processing, while Hadoop HDFS provides storage for the processed datasets.

# 4. ETL Pipeline Design and Implementation

The project follows the three main ETL stages:

1. **Extract:** Read raw network traffic datasets and log files.
2. **Transform:** Prepare the data by assigning column names, removing unnecessary metadata, and trimming whitespace.
3. **Load:** Save the processed datasets in Parquet format and upload them to HDFS.

## 4.1 UNSW-NB15 ETL Pipeline

**Implementation file:** `src/ingestion/load_unsw.py`

The UNSW-NB15 pipeline performs the following operations:

1. Reads the feature-definition CSV using cp1252 encoding.
2. Extracts the 49 feature names.
3. Reads the four raw CSV files without headers.
4. Combines the four CSV files into one Spark DataFrame.
5. Assigns the extracted feature names to the dataset columns.
6. Normalizes column names by removing unnecessary whitespace.
7. Trims whitespace from column values.
8. Counts the processed records and columns.
9. Saves the resulting dataset in Parquet format.

The processed UNSW-NB15 dataset is saved locally in:

`data/processed/unsw_nb15/`

The pipeline keeps the input values as strings during this initial preparation stage. Further data type conversion and feature preparation can be performed in later project stages.

## 4.2 BRO/Zeek ETL Pipeline

**Implementation file:** `src/ingestion/load_bro.py`

The BRO/Zeek pipeline processes the connection and DNS log files.

The processing steps include:

1. Reads each log file using Spark.
2. Locates the `#fields` metadata line.
3. Extracts the field names from the metadata.
4. Excludes metadata lines and empty records.
5. Splits the remaining records using tab delimiters.
6. Assigns the extracted field names to the DataFrame columns.
7. Trims whitespace from field values.
8. Saves each processed log separately in Parquet format.

The resulting datasets are stored locally in:

- `data/processed/bro_conn/`
- `data/processed/bro_dns/`

Both log types are retained as separate datasets because their structures and fields are different.

# 5. Initial Data Cleaning

The initial cleaning operations prepare the raw data for consistent storage and later analysis.

The implemented operations include:

- Removing unnecessary whitespace from column names.
- Trimming whitespace from field values.
- Excluding BRO/Zeek metadata lines and empty records.
- Assigning the appropriate column names to the input records.
- Organizing the processed datasets into separate output directories.

The original raw files are kept separately from the processed outputs to preserve the source data.

# 6. Processing Results

The following table presents the results reported during the execution of the ETL pipelines.

| Dataset      |   Records | Columns |
| ------------ | --------: | ------: |
| UNSW-NB15    | 2,540,047 |      49 |
| BRO conn.log |    43,410 |      20 |
| BRO dns.log  |    14,486 |      23 |

These counts were obtained from the pipeline execution.

The three datasets were successfully processed and saved in Parquet format. Each output directory contains Parquet part files and a `_SUCCESS` marker indicating that the Spark write operation completed successfully.

# 7. Output Storage

## 7.1 Local Parquet Storage

The processed datasets were saved in the following local directories:

```text
data/
└── processed/
    ├── unsw_nb15/
    ├── bro_conn/
    └── bro_dns/
```

Parquet was selected as the output format because it supports efficient storage and analytical processing.

## 7.2 HDFS Storage

After generating the local Parquet outputs, all three processed datasets were uploaded to Hadoop Distributed File System (HDFS).

**HDFS destination:**

`hdfs://localhost:9000/group-e-nids/processed/`

The local Parquet output directories were transferred to HDFS using Hadoop filesystem commands. The uploaded directories were then checked to confirm that the files were available in HDFS.

The HDFS directory structure is:

```text
/group-e-nids/
└── processed/
    ├── unsw_nb15/
    ├── bro_conn/
    └── bro_dns/
```

Each dataset directory contains Parquet part files and a `_SUCCESS` marker.

# 8. How to Run the Pipelines

The following commands are used to execute the ETL scripts.

Run the commands from the project root directory after activating the Python virtual environment and ensuring that the required raw input files are available in their expected locations under `data/raw/`.

## 8.1 Process UNSW-NB15

```bash
python src/ingestion/load_unsw.py
```

## 8.2 Process BRO/Zeek Logs

```bash
python src/ingestion/load_bro.py
```

The scripts generate the local Parquet outputs. Uploading the processed directories to HDFS is performed as a separate step after successful local processing.

# 9. Scope and Limitations

The Week 2 implementation focuses on the initial data engineering stage of the project.

The completed work covers:

- Data ingestion from UNSW-NB15 and BRO/Zeek logs.
- Initial data cleaning and structural preparation.
- Combining the four UNSW-NB15 CSV files.
- Processing connection and DNS logs separately.
- Parquet output generation.
- HDFS integration and verification.

The UNSW-NB15 dataset and BRO/Zeek logs have not been merged into one combined dataset. They remain separate because they have different structures and formats.

Machine learning model training, feature selection, classification, and dashboard development are outside the scope of this Week 2 ETL implementation.

# 10. Conclusion

During Week 2, Group E developed functional PySpark ETL pipelines for the UNSW-NB15 dataset and BRO/Zeek network logs.

The pipelines perform initial data cleaning and structural preparation, combine the four UNSW-NB15 CSV files, and process the BRO/Zeek logs separately. The resulting three datasets were saved in Parquet format and uploaded successfully to HDFS.

The source code and technical documentation are maintained in the project's GitHub repository.

**GitHub Repository:**  
https://github.com/sebrinamusbah/Group-E-Cybersecurity-NIDS

# 11. Appendix A: Execution Evidence

This appendix contains screenshots demonstrating the implementation and execution of the Week 2 ETL pipelines.

## Figure A1: Successful UNSW-NB15 ETL Execution

**Description:** Successful execution of the UNSW-NB15 ETL pipeline, including the processed record count and number of columns.

![Figure A1: Successful UNSW-NB15 ETL execution](../screenshots/01-unsw-etl-success.png)

## Figure A2: Successful BRO/Zeek ETL Execution

**Description:** Successful processing of the BRO/Zeek connection and DNS logs.

![Figure A2: Successful BRO/Zeek ETL execution](../screenshots/02-bro-etl-success.png)

## Figure A3: Processed Datasets Stored in HDFS

**Description:** HDFS directory listing showing the three processed datasets: `unsw_nb15`, `bro_conn`, and `bro_dns`.

![Figure A3: Processed datasets stored in HDFS](../screenshots/03-hdfs-datasets.png)

## Figure A4: GitHub Commit Showing Week 2 Project Files

**Description:** GitHub commit showing the seven Week 2 implementation and documentation files.

![Figure A4: GitHub commit showing Week 2 files](../screenshots/04-github-commit.png)
