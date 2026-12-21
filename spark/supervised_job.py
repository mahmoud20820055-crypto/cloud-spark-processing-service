"""
supervised_job.py - Supervised learning: will the customer buy again?
Logistic Regression (Spark MLlib) with a TIME-BASED split to avoid data leakage:
  features  = computed from purchases up to --cutoff
  label     = 1 if the customer bought after --cutoff, else 0

Usage (Databricks job parameters):
    --input   /Volumes/workspace/spark_project/uploads/<file>   (parquet or csv)
    --output  /Volumes/workspace/spark_project/results/<job_id>/
    --cutoff  2011-06-30   (optional)

Writes to <output>/supervised/{metrics,coefficients}/ .
Errors are not caught on purpose, so a failure shows as status = failed.
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator)

FEATURES = ["recency", "frequency", "monetary", "n_products", "tenure"]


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


def build_dataset(df, cutoff):
    cut = F.lit(cutoff).cast("timestamp")
    past = df.filter(F.col("InvoiceDate") <= cut)
    future = df.filter(F.col("InvoiceDate") > cut)

    feat = (past
        .withColumn("amount", F.col("Quantity") * F.col("Price"))
        .groupBy("Customer_ID")
        .agg(F.countDistinct("Invoice").alias("frequency"),
             F.sum("amount").alias("monetary"),
             F.countDistinct("StockCode").alias("n_products"),
             F.max("InvoiceDate").alias("last_purchase"),
             F.min("InvoiceDate").alias("first_purchase"))
        .withColumn("recency", F.datediff(cut, F.col("last_purchase")))
        .withColumn("tenure", F.datediff(cut, F.col("first_purchase"))))

    returned = (future.select("Customer_ID").distinct()
                      .withColumn("label", F.lit(1.0)))
    return feat.join(returned, "Customer_ID", "left").fillna({"label": 0.0})


def supervised_task(df, cutoff="2011-06-30", seed=42):
    """df = prepared DataFrame. Ends with fit(). Returns
    (model, auc, accuracy, n_train, n_test)."""
    data = VectorAssembler(inputCols=FEATURES, outputCol="raw") \
        .transform(build_dataset(df, cutoff))
    train, test = data.randomSplit([0.8, 0.2], seed=seed)      # split first
    scaler = StandardScaler(inputCol="raw", outputCol="features",
                            withMean=True, withStd=True).fit(train)  # train only
    train, test = scaler.transform(train), scaler.transform(test)
    model = LogisticRegression(featuresCol="features", labelCol="label",
                               maxIter=20).fit(train)
    pred = model.transform(test)
    auc = BinaryClassificationEvaluator(labelCol="label").evaluate(pred)
    acc = MulticlassClassificationEvaluator(
        labelCol="label", metricName="accuracy").evaluate(pred)
    return model, auc, acc, train.count(), test.count()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--cutoff", default="2011-06-30")
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    out = a.output.rstrip("/") + "/supervised"

    model, auc, acc, n_train, n_test = supervised_task(
        prepare(read_input(spark, a.input)), a.cutoff)

    spark.createDataFrame([("model", "LogisticRegression"), ("cutoff", a.cutoff),
                           ("auc", str(auc)), ("accuracy", str(acc)),
                           ("train_rows", str(n_train)), ("test_rows", str(n_test))],
                          ["metric", "value"]) \
        .coalesce(1).write.mode("overwrite").option("header", True).csv(out + "/metrics")
    spark.createDataFrame([(c, float(w)) for c, w in zip(FEATURES, model.coefficients)],
                          ["feature", "coefficient"]) \
        .coalesce(1).write.mode("overwrite").option("header", True).csv(out + "/coefficients")
    print("supervised done. auc =", auc, " accuracy =", acc)


if __name__ == "__main__":
    main()
