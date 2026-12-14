"""Runs on Databricks. Downloads UCI Online Retail II into cloud storage and saves it as a table.

Source: https://archive.ics.uci.edu/dataset/502/online+retail+ii
Output:
  /Volumes/workspace/spark_project/uploads/online_retail_ii/  (original zip + CSV)
  workspace.spark_project.online_retail                      (Delta table)
"""
import os
import urllib.request
import zipfile

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
FOLDER = "/Volumes/workspace/spark_project/uploads/online_retail_ii"
TABLE = "workspace.spark_project.online_retail"

spark = SparkSession.builder.getOrCreate()
os.makedirs(FOLDER, exist_ok=True)

zip_path = f"{FOLDER}/online_retail_ii.zip"
print(f"downloading {URL}")
urllib.request.urlretrieve(URL, zip_path)

with zipfile.ZipFile(zip_path) as archive:
    excel_name = next(name for name in archive.namelist() if name.endswith(".xlsx"))
    archive.extract(excel_name, "/tmp")

sheets = pd.read_excel(f"/tmp/{excel_name}", sheet_name=None, dtype={"Invoice": str, "StockCode": str})
data = pd.concat(sheets.values(), ignore_index=True)
data.columns = [column.strip().replace(" ", "_") for column in data.columns]
print(f"read {len(data):,} rows from sheets {list(sheets)}")

csv_path = f"{FOLDER}/online_retail_ii.csv"
data.to_csv(csv_path, index=False)

df = (
    spark.read.csv(csv_path, header=True, inferSchema=True)
    .withColumn("Invoice", F.col("Invoice").cast("string"))
    .withColumn("StockCode", F.col("StockCode").cast("string"))
    .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate"))
)
df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE)

saved = spark.read.table(TABLE)
print(f"table {TABLE}: {saved.count():,} rows, {len(saved.columns)} columns")
saved.printSchema()
print(f"csv size: {os.path.getsize(csv_path) / 1024**2:.1f} MB")
