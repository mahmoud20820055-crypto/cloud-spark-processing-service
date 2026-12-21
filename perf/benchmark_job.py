"""Runs on Databricks. Times three Spark tasks at parallelism 1, 2, 4, 8, three times each.

The tasks are Person 2's own functions, imported from spark_project/spark/:
  kmeans_task(df)    in kmeans_job.py    (RFM customer segmentation, ends with fit)
  monthly_sales_task(df)  in monthly_sales_job.py  (aggregation over all rows)
  fpgrowth_task(df)  in fpgrowth_job.py  (market-basket rules, ends with fit)

Databricks Free Edition is serverless, so the worker count cannot be set directly.
Parallelism is capped instead: each input copy has exactly n files, files are never
split, and shuffles use n partitions, so at most n tasks run at once in every stage.
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SPARK_CODE = "/Workspace/Users/mahmoud20820055@gmail.com/spark_project/spark"
sys.path.append(SPARK_CODE)
from fpgrowth_job import fpgrowth_task  # noqa: E402
from kmeans_job import kmeans_task  # noqa: E402
from monthly_sales_job import monthly_sales_task  # noqa: E402

SCHEMA = "workspace.spark_project"
OUTPUT_TABLE = f"{SCHEMA}.perf_timings"
OUTPUT_CSV = "/Volumes/workspace/spark_project/results/perf/timings.csv"

parser = argparse.ArgumentParser()
parser.add_argument("--source", default="/Volumes/workspace/spark_project/results/prepared_data")
parser.add_argument("--fraction", type=float, default=1.0)
parser.add_argument("--workers", default="1,2,4,8")
parser.add_argument("--repeats", type=int, default=3)
parser.add_argument("--label", default="test")
parser.add_argument("--scale", type=int, default=1)
args = parser.parse_args()

spark = SparkSession.builder.getOrCreate()


def try_conf(key, value):
    try:
        spark.conf.set(key, value)
        print(f"conf {key}={value}: applied")
    except Exception as error:
        print(f"conf {key}={value}: not allowed on serverless ({type(error).__name__})")


def read_source(source):
    if source.startswith("/"):
        return spark.read.parquet(source)
    return spark.read.table(source)


def run_kmeans(df):
    kmeans_task(df, k=4)


def run_fpgrowth(df):
    model = fpgrowth_task(df, min_support=0.02, min_confidence=0.4)
    model.freqItemsets.count()  # make sure the itemsets are really computed


def run_monthly_sales(df):
    monthly_sales_task(df).collect()


TASKS = {"kmeans": run_kmeans, "fpgrowth": run_fpgrowth, "monthly_sales": run_monthly_sales}

try_conf("spark.sql.files.maxPartitionBytes", str(4 * 1024**3))
try_conf("spark.sql.adaptive.enabled", "false")

base = read_source(args.source)
if args.fraction < 1.0:
    base = base.sample(fraction=args.fraction, seed=42)
if args.scale > 1:
    # Scale-up: N copies with distinct invoice and customer IDs, so the grouped data
    # (customers for K-Means, baskets for FP-Growth) also grows N times.
    original = base
    for copy in range(1, args.scale):
        base = base.unionByName(
            original.withColumn("Invoice", F.concat(F.col("Invoice"), F.lit(f"_{copy}")))
            .withColumn("Customer_ID", F.col("Customer_ID") + F.lit(copy * 1_000_000))
        )
print(f"source {args.source}: {base.count():,} rows")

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
