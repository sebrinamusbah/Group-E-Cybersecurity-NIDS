# Week 2: ETL Pipeline Implementation



## 1. Project Overview



**Project:** Group E - Cybersecurity and Network Intrusion Detection System



**Objective:** Develop an ETL pipeline using Apache Spark to ingest, clean, transform, and store network traffic datasets in Parquet format. The processed datasets are also stored in HDFS.



## 2. Datasets



### 2.1 UNSW-NB15



UNSW-NB15 is the main structured network intrusion detection dataset.



Source: https://research.unsw.edu.au/projects/unsw-nb15-dataset



Input files:

- UNSW-NB15_1.csv

- UNSW-NB15_2.csv

- UNSW-NB15_3.csv

- UNSW-NB15_4.csv

- UNSW-NB15_features.csv



The four raw CSV files contain records without column headers. The feature file provides the corresponding feature names.



### 2.2 BRO/Zeek Logs



Two semi-structured network log files were processed:

- conn.log

- dns.log



The logs use tab-separated records. Their `#fields` metadata lines provide the column names.



## 3. Technologies Used



- Python 3.11.9

- Apache Spark / PySpark 3.5.7

- Apache Hadoop 3.3.6

- Java 11

- Parquet with Snappy compression

- HDFS



## 4. ETL Pipeline Implementation



### 4.1 UNSW-NB15 Ingestion



Script: `src/ingestion/load_unsw.py`



Processing steps:

1. Read the feature definition CSV using cp1252 encoding.

2. Extract the 49 feature names.

3. Read and combine the four raw CSV files.

4. Assign the feature names to the dataset columns.

5. Normalize column names by removing unnecessary whitespace.

6. Trim whitespace from column values.

7. Count records and columns.

8. Save the processed dataset in Parquet format.



### 4.2 BRO/Zeek Log Ingestion



Script: `src/ingestion/load_bro.py`



Processing steps:

1. Read each log file using Spark.

2. Find the `#fields` metadata line.

3. Extract the field names.

4. Exclude metadata lines and empty records.

5. Split records using tab delimiters.

6. Assign the extracted field names to columns.

7. Trim whitespace from field values.

8. Save each processed log in Parquet format.



## 5. Processing Results



| Dataset | Records | Columns |

|---|---:|---:|

| UNSW-NB15 | 2,540,047 | 49 |

| BRO conn.log | 43,410 | 20 |

| BRO dns.log | 14,486 | 23 |



These counts are from the pipeline execution.



## 6. Output Storage



### Local Parquet Output



- `data/processed/unsw_nb15/`

- `data/processed/bro_conn/`

- `data/processed/bro_dns/`



### HDFS Output



All three processed datasets were uploaded and verified in HDFS.



HDFS location:



`hdfs://localhost:9000/group-e-nids/processed/`



Directory structure:



```text

/group-e-nids/

└── processed/

    ├── unsw_nb15/

    ├── bro_conn/

    └── bro_dns/

```



Each dataset directory contains Parquet part files and a `_SUCCESS` marker.



## 7. How to Run the Pipeline



Run the following commands from the project root after activating the Python virtual environment.



Process UNSW-NB15:



```bash

python src/ingestion/load_unsw.py

```



Process BRO/Zeek logs:



```bash

python src/ingestion/load_bro.py

```



The raw input files must be available in their expected directories under `data/raw/`.



## 8. Initial Data Cleaning



The implemented cleaning steps include:

- Removing unnecessary whitespace from column names.

- Trimming whitespace from field values.

- Excluding BRO/Zeek metadata lines and empty records.

- Assigning the correct column names to the input records.



The original raw files are kept separately from the processed outputs.



## 9. Week 2 Scope



This stage focuses on data ingestion, initial cleaning, transformation, Parquet storage, and HDFS integration.



Machine learning model training, feature selection, and dashboard development are outside the scope of this Week 2 ETL implementation.

