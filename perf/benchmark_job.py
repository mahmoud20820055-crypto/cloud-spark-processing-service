"""Runs on Databricks. Times two Spark tasks at parallelism 1, 2, 4, 8, three times each.

Databricks Free Edition is serverless, so the worker count cannot be set directly.
Parallelism is capped instead: each input copy has exactly n files, files are never
split, and shuffles use n partitions, so at most n tasks run at once in every stage.
"""
import argparse
import time

from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SCHEMA = "workspace.spark_project"
OUTPUT_TABLE = f"{SCHEMA}.perf_timings"
OUTPUT_CSV = "/Volumes/workspace/spark_project/results/perf/timings.csv"

parser = argparse.ArgumentParser()
parser.add_argument("--source", default="workspace.spark_project.online_retail")
parser.add_argument("--fraction", type=float, default=1.0)
parser.add_argument("--workers", default="1,2,4,8")
parser.add_argument("--repeats", type=int, default=3)
parser.add_argument("--label", default="test")
args = parser.parse_args()

spark = SparkSession.builder.getOrCreate()


def try_conf(key, value):
    try:
        spark.conf.set(key, value)
        print(f"conf {key}={value}: applied")
    except Exception as error:
        print(f"conf {key}={value}: not allowed on serverless ({type(error).__name__})")


try_conf("spark.sql.files.maxPartitionBytes", str(4 * 1024**3))
try_conf("spark.sql.adaptive.enabled", "false")

FEATURES = ["Quantity", "Price", "Revenue"]


def aggregation_task(df):
    """Time aggregation: monthly revenue, orders and customers per country."""
    result = (
        df.withColumn("Month", F.date_trunc("month", "InvoiceDate"))
        .groupBy("Country", "Month")
        .agg(
            F.sum("Revenue").alias("revenue"),
            F.countDistinct("Invoice").alias("orders"),
            F.countDistinct("Customer_ID").alias("customers"),
        )
    )
    result.write.format("noop").mode("overwrite").save()


def kmeans_task(df):
    clean = df.where((F.col("Quantity") > 0) & (F.col("Price") > 0))
    features = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(clean)
    KMeans(k=4, seed=1, maxIter=10).fit(features)


TASKS = {"aggregation": aggregation_task, "kmeans": kmeans_task}

base = spark.read.table(args.source).withColumn("Revenue", F.col("Quantity") * F.col("Price"))
if args.fraction < 1.0:
    base = base.sample(fraction=args.fraction, seed=42)
rows = []
for n in [int(x) for x in args.workers.split(",")]:
    table = f"{SCHEMA}.perf_input_{n}"
    base.repartition(n).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    try_conf("spark.sql.shuffle.partitions", str(n))
    data = spark.read.table(table)
    for task_name, task in TASKS.items():
        for run in range(1, args.repeats + 1):
            start = time.perf_counter()
            task(data)
            seconds = time.perf_counter() - start
            rows.append((args.label, task_name, n, run, seconds))
            print(f"{task_name} workers={n} run={run}: {seconds:.2f}s")
    spark.sql(f"DROP TABLE IF EXISTS {table}")

result = spark.createDataFrame(rows, "label string, task string, workers int, run int, seconds double")
result.write.mode("append").saveAsTable(OUTPUT_TABLE)
spark.read.table(OUTPUT_TABLE).toPandas().to_csv(OUTPUT_CSV, index=False)
print(f"saved {len(rows)} timings to {OUTPUT_TABLE} and {OUTPUT_CSV}")
