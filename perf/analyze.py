"""Builds the speedup / efficiency table and charts from timings.csv.

Runs as the second task of the benchmark job on Databricks (or locally:
python analyze.py timings.csv --label test). Outputs go next to the CSV.
"""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("csv")
parser.add_argument("--label", default=None)
args = parser.parse_args()

out_dir = Path(args.csv).parent
timings = pd.read_csv(args.csv)
if args.label:
    timings = timings[timings["label"] == args.label]

summary = (
    timings.groupby(["task", "workers"])["seconds"]
    .agg(median="median", mean="mean", std="std", runs="count")
    .reset_index()
)
baseline = summary[summary["workers"] == 1].set_index("task")["median"]
summary["speedup"] = summary["task"].map(baseline) / summary["median"]
summary["efficiency"] = summary["speedup"] / summary["workers"]
summary = summary.round(3)
summary.to_csv(out_dir / "summary.csv", index=False)
print(summary.to_string(index=False))

fig, axes = plt.subplots(1, 3, figsize=(15, 4.5))
for task, group in summary.groupby("task"):
    axes[0].errorbar(group["workers"], group["median"], yerr=group["std"], marker="o", capsize=4, label=task)
    axes[1].plot(group["workers"], group["speedup"], marker="o", label=task)
    axes[2].plot(group["workers"], group["efficiency"], marker="o", label=task)

workers = sorted(summary["workers"].unique())
axes[1].plot(workers, workers, "k--", alpha=0.4, label="ideal")
axes[2].axhline(1.0, color="k", linestyle="--", alpha=0.4, label="ideal")
titles = [("Execution time (median)", "seconds"), ("Speedup vs 1 worker", "speedup"), ("Efficiency", "efficiency")]
for ax, (title, ylabel) in zip(axes, titles):
    ax.set_title(title)
    ax.set_xlabel("workers (parallelism)")
    ax.set_ylabel(ylabel)
    ax.set_xticks(workers)
    ax.grid(alpha=0.3)
    ax.legend()
fig.tight_layout()
fig.savefig(out_dir / "performance.png", dpi=150)
print(f"saved {out_dir / 'summary.csv'} and {out_dir / 'performance.png'}")
