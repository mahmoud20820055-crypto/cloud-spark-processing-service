"""
prepare_job.py - Data preparation (section 2.4) for Online Retail II.

Usage (Databricks job parameters):
    --input   /Volumes/workspace/spark_project/uploads/<file>   (parquet or csv)
    --output  /Volumes/workspace/spark_project/results/<job_id>/

Writes to <output>/prepare/ :
    measures/        measure,value   (rows, columns, nulls, distinct, min/max/mean, size)
    column_summary/  column,dtype,nulls
    prepared_data/   cleaned data (parquet)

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


def prepare_task(df):
    """Returns (prepared_df, measures, column_summary).
    Measures: rows, columns, dtypes, missing values, distinct counts,
    min/max/mean, approximate size.
    Operations: remove duplicates, handle missing values, filter."""
    n_rows = df.count()
    n_cols = len(df.columns)

    nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                       for c in df.columns]).first().asDict()
    distinct = df.agg(
        F.countDistinct("Invoice").alias("distinct_invoices"),
        F.countDistinct("StockCode").alias("distinct_products"),
        F.countDistinct("Customer_ID").alias("distinct_customers"),
        F.countDistinct("Country").alias("distinct_countries")).first().asDict()
    stats = df.agg(
        F.min("Quantity").alias("quantity_min"), F.max("Quantity").alias("quantity_max"),
        F.round(F.mean("Quantity"), 3).alias("quantity_mean"),
        F.min("Price").alias("price_min"), F.max("Price").alias("price_max"),
        F.round(F.mean("Price"), 3).alias("price_mean")).first().asDict()

    # operations
    dedup = df.dropDuplicates()                                   # 1 duplicates
    n_dedup = dedup.count()
    nonull = (dedup.dropna(subset=["Customer_ID"])                # 2 missing
                   .fillna({"Description": "UNKNOWN"}))
    n_nonull = nonull.count()
    prepared = nonull.filter((F.col("Quantity") > 0) &            # 3 filter
                             (F.col("Price") > 0))
    n_final = prepared.count()

    measures = [("rows_original", n_rows), ("columns", n_cols)]
    measures += [("missing_" + c, int(v)) for c, v in nulls.items() if v]
    measures += list(distinct.items()) + list(stats.items())
    measures += [("approx_size_mb", round(n_rows * n_cols * 8 / 1e6, 1)),
                 ("rows_after_dedup", n_dedup),
                 ("rows_after_missing_values", n_nonull),
                 ("rows_final_prepared", n_final)]
    column_summary = [(c, t, int(nulls[c])) for c, t in df.dtypes]
    return prepared, measures, column_summary


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    out = a.output.rstrip("/") + "/prepare"

    prepared, measures, column_summary = prepare_task(read_input(spark, a.input))

    spark.createDataFrame([(k, str(v)) for k, v in measures], ["measure", "value"]) \
        .coalesce(1).write.mode("overwrite").option("header", True).csv(out + "/measures")
    spark.createDataFrame(column_summary, ["column", "dtype", "nulls"]) \
        .coalesce(1).write.mode("overwrite").option("header", True).csv(out + "/column_summary")
    prepared.write.mode("overwrite").parquet(out + "/prepared_data")
    print("prepare done. final rows =", dict(measures)["rows_final_prepared"])


if __name__ == "__main__":
    main()
