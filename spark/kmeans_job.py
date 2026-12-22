"""
kmeans_job.py - K-Means customer segmentation (RFM) on Online Retail II.

Usage (Databricks job parameters):
    --input   /Volumes/workspace/spark_project/uploads/<file>   (parquet or csv)
    --output  /Volumes/workspace/spark_project/results/<job_id>/
    --k       4   (optional)

No try/except around the work on purpose: an error must fail the job,
so Databricks reports status = failed together with the error message.
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator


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


def kmeans_task(df, k=4, seed=42):
    """df = prepared DataFrame. Ends with fit(), so it is measurable
    in the performance benchmark. Returns the predictions DataFrame."""
    rfm = (df
        .withColumn("amount", F.col("Quantity") * F.col("Price"))
        .groupBy("Customer_ID")
        .agg(F.max("InvoiceDate").alias("last_purchase"),
             F.countDistinct("Invoice").alias("frequency"),
             F.sum("amount").alias("monetary")))
    max_date = rfm.agg(F.max("last_purchase")).first()[0]
    rfm = rfm.withColumn("recency",
                         F.datediff(F.lit(max_date), F.col("last_purchase")))

    # Make the input of K-Means identical for any input file (CSV, JSON, parquet):
    # round the sums (float addition order depends on partitioning), then put all
    # rows in ONE partition sorted by Customer_ID, so the initial centers do not
    # depend on how the file was split.
    rfm = (rfm.withColumn("monetary", F.round("monetary", 2))
              .repartition(1)
              .sortWithinPartitions("Customer_ID"))

    data = VectorAssembler(inputCols=["recency", "frequency", "monetary"],
                           outputCol="raw").transform(rfm)
    data = StandardScaler(inputCol="raw", outputCol="features",
                          withMean=True, withStd=True).fit(data).transform(data)
    model = KMeans(k=k, seed=seed, featuresCol="features").fit(data)
    return model.transform(data)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--k", type=int, default=4)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    out = a.output.rstrip("/") + "/kmeans"

    pred = kmeans_task(prepare(read_input(spark, a.input)), k=a.k)

    silhouette = ClusteringEvaluator(featuresCol="features").evaluate(pred)

    summary = (pred.groupBy("prediction").agg(
        F.count("*").alias("customers"),
        F.round(F.avg("recency"), 1).alias("avg_recency"),
        F.round(F.avg("frequency"), 1).alias("avg_frequency"),
        F.round(F.avg("monetary"), 1).alias("avg_monetary"),
    ).orderBy("prediction"))

    summary.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(out + "/cluster_summary")
    pred.select("Customer_ID", "recency", "frequency", "monetary", "prediction") \
        .write.mode("overwrite").parquet(out + "/assignments")
    spark.createDataFrame([("silhouette", float(silhouette)), ("k", float(a.k))],
                          ["metric", "value"]) \
        .coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(out + "/metrics")
    print("kmeans done. silhouette =", silhouette)


if __name__ == "__main__":
    main()
