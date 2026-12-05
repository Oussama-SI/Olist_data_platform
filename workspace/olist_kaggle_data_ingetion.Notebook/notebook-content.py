# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "187532f2-1e2f-4d05-99eb-c756cb418374",
# META       "default_lakehouse_name": "lh_olist",
# META       "default_lakehouse_workspace_id": "9bd74d8a-e78d-4b5c-a62f-c9672d8f89a0",
# META       "known_lakehouses": [
# META         {
# META           "id": "187532f2-1e2f-4d05-99eb-c756cb418374"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "81d7ec26-0cc2-9594-42f5-351e2feb3f61",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

tables = ['customers', 'geolocation', 'order_items', 'order_payments', 'order_reviews', 'orders',
        'products', 'sellers', 'product_category_translation']

for table in tables:
    if spark.catalog.tableExists(f"bronze.{table}"):
        notebookutils.notebook.exit("Already Ingested")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE SCHEMA IF NOT EXISTS lh_olist.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS lh_olist.silver;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
from datetime import datetime

DATASET_ID = "olistbr/brazilian-ecommerce"

LAKEHOUSE_NAME = "lh_olist"

DOWNLOAD_DIR = "/tmp/olist"

BRONZE_FILES_PATH = (
    "/lakehouse/default/Files/bronze/olist_raw"
)

# Create directories
os.makedirs(DOWNLOAD_DIR, exist_ok=True)
os.makedirs(BRONZE_FILES_PATH, exist_ok=True)

print("Project configuration completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# os.environ["KAGGLE_USERNAME"] = "your_kaggle_username"
API_TOKEN = notebookutils.credentials.getSecret("https://kv-msfab.vault.azure.net/", "kaggle-api")
os.environ["KAGGLE_API_TOKEN"] = API_TOKEN


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import sys
import subprocess

subprocess.run(
    [
        sys.executable, "-m", "kaggle",
        "datasets", "download",
        "-d", "olistbr/brazilian-ecommerce",
        "-p", "/tmp/olist",
        "--unzip"
    ],
    check=True
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import glob

csv_files = glob.glob(
    "/tmp/olist/*.csv",
    recursive=False
)

csv_files = sorted(csv_files)

print(f"Total CSV files found: {len(csv_files)}")

for file in csv_files:
    print(os.path.basename(file))

if len(csv_files) != 9:
    raise Exception(
        f"Expected 9 CSV files, found {len(csv_files)}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

BRONZE_PATH = (
    "Files/bronze/olist_raw"
)

notebookutils.fs.mkdirs(BRONZE_PATH)

csv_files = glob.glob(
    "/tmp/olist/**/*.csv",
    recursive=True
)

for file in csv_files:

    filename = os.path.basename(file)

    destination = f"{BRONZE_PATH}/{filename}"

    notebookutils.fs.cp(
        f"file:{file}",
        destination
    )

    print(f"Uploaded: {filename}")

print(f"Total files uploaded: {len(csv_files)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

def ingest_to_bronze(file_path):

    filename = os.path.basename(file_path)

    # Generate table name
    table_name = (
        filename
        .replace(".csv", "")
        .replace("olist_", "")
        .replace("_dataset", "")
    )

    if table_name == "product_category_name_translation":
        table_name = "product_category_translation"

    target_table = f"bronze.{table_name}"

    print("-----------------------------------")
    print(f"Processing: {filename}")
    print(f"Target: {target_table}")

    # Read CSV with all columns as strings
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .load(file_path)
    )

    df = (
        df
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_source_file",
            F.lit(filename)
        )
        .withColumn(
            "_source_system",
            F.lit("KAGGLE_OLIST")
        )
    )

    record_count = df.count()

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Successfully ingested: {target_table}")
    print(f"Records loaded: {record_count}")

    return {
        "table_name": target_table,
        "source_file": filename,
        "records_loaded": record_count,
        "status": "SUCCESS"
    }

print("Bronze ingestion function created.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

anomaly = False
bronze_files = [
    f"Files/bronze/olist_raw/{os.path.basename(f)}"
    for f in csv_files
]

for file_path in bronze_files:

    try:
        ingest_to_bronze(file_path)

    except Exception as e:
        anomaly = True
        print(f"FAILED: {file_path}")
        print(str(e))

if not anomaly:
    notebookutils.notebook.exit("all done")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
