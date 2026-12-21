"""
monthly_sales_job.py - Time-based aggregation: monthly invoices, customers, revenue.

Usage (Databricks job parameters):
    --input   /Volumes/workspace/spark_project/uploads/<file>   (parquet or csv)
    --output  /Volumes/workspace/spark_project/results/<job_id>/

Writes to <output>/monthly_sales/ .
Errors are not caught on purpose, so a failure shows as status = failed.
"""
import argparse

from pyspark.sql import SparkSession, functions as F


def read_input(spark, path):
    p = path.lower()
    if p.endswith(".csv"):
        df = spark.read.csv(path, header=True, inferSchema=True)
    elif p.endswith(".json") or p.endswith(".jsonl"):
        df = spark.read.json(path)                       # one JSON object per line
        if "_corrupt_record" in df.columns:              # whole-file JSON (an array)
            df = spark.read.option("multiLine", True).json(path)
    else:
        df = spark.read.parquet(path)
    for c in df.columns:                      # "Customer ID" -> "Customer_ID"
        df = df.withColumnRenamed(c, c.replace(" ", "_"))
    if "InvoiceDate" in df.columns:           # dates may arrive as text (JSON/CSV)
        df = df.withColumn("InvoiceDate", F.col("InvoiceDate").cast("timestamp"))
    return df


def prepare(df):
    return (df.dropDuplicates()
              .dropna(subset=["Customer_ID"])
              .filter((F.col("Quantity") > 0) & (F.col("Price") > 0)))


def monthly_sales_task(df):
    """df = prepared DataFrame. Returns the monthly aggregation."""
    return (df
        .withColumn("amount", F.col("Quantity") * F.col("Price"))
        .withColumn("month", F.date_format("InvoiceDate", "yyyy-MM"))
        .groupBy("month")
        .agg(F.countDistinct("Invoice").alias("invoices"),
             F.countDistinct("Customer_ID").alias("customers"),
             F.round(F.sum("amount"), 2).alias("revenue"))
        .orderBy("month"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    out = a.output.rstrip("/") + "/monthly_sales"

    monthly = monthly_sales_task(prepare(read_input(spark, a.input)))
    monthly.coalesce(1).write.mode("overwrite").option("header", True).csv(out)
    print("monthly_sales done. months =", monthly.count())


if __name__ == "__main__":
    main()
