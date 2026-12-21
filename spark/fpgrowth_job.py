"""
fpgrowth_job.py - FP-Growth association rules (market basket) on Online Retail II.

Usage (Databricks job parameters):
    --input           /Volumes/workspace/spark_project/uploads/<file>
    --output          /Volumes/workspace/spark_project/results/<job_id>/
    --min_support     0.02   (optional)
    --min_confidence  0.4    (optional)

Errors are not caught on purpose, so a failure shows as status = failed.
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.ml.fpm import FPGrowth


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
    """Same cleaning as the data-preparation step (section 2.4)."""
    return (df.dropDuplicates()
              .dropna(subset=["Customer_ID"])
              .filter((F.col("Quantity") > 0) & (F.col("Price") > 0)))


def fpgrowth_task(df, min_support=0.02, min_confidence=0.4):
    """df = prepared DataFrame. Ends with fit(), so it is measurable
    in the performance benchmark. Returns the fitted model."""
    baskets = (df.groupBy("Invoice")
                 .agg(F.collect_set("StockCode").alias("items")))
    fp = FPGrowth(itemsCol="items", minSupport=min_support,
                  minConfidence=min_confidence)
    return fp.fit(baskets)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--min_support", type=float, default=0.02)
    p.add_argument("--min_confidence", type=float, default=0.4)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    out = a.output.rstrip("/") + "/fpgrowth"

    model = fpgrowth_task(prepare(read_input(spark, a.input)),
                          a.min_support, a.min_confidence)

    rules = (model.associationRules
             .withColumn("antecedent", F.concat_ws(",", "antecedent"))
             .withColumn("consequent", F.concat_ws(",", "consequent")))
    items = model.freqItemsets.withColumn("items", F.concat_ws(",", "items"))

    rules.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(out + "/rules")
    items.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(out + "/itemsets")
    print("fpgrowth done. rules =", rules.count(), " itemsets =", items.count())


if __name__ == "__main__":
    main()
