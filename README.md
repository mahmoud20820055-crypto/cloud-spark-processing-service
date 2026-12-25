# Cloud-Based Parallel Data Processing Service

SICT 4313 Cloud and Distributed Systems, course project.

A cloud web app that takes a dataset from the user, runs Spark jobs on it, and saves the results to cloud storage.

## Platform

| Part | Service |
|---|---|
| Spark | Databricks Free Edition, serverless compute (environment version 4) |
| Storage | Unity Catalog volumes, backed by Amazon S3 (us-east-2) |
| Web app | Databricks Apps: https://spark-service-7474655524259377.aws.databricksapps.com |
| Read-only preview | https://mahmoud20820055-crypto.github.io/cloud-spark-processing-service/ (no sign-in) |
| Workspace | https://dbc-ac8329d1-bdad.cloud.databricks.com |

## Repository layout

| Folder | Contents | Owner |
|---|---|---|
| `infra/` | Scripts that set up storage, permissions and the app, and deploy it | Person 1 |
| `perf/` | Performance evaluation: benchmark job, analysis, results | Person 1 |
| `spark/` | Data preparation and analytics / ML jobs | Person 2 |
| `app/` | Web UI: upload, run jobs, monitoring, job history, results and download | Person 3 |
| `docs/` | Technical notes | All |

## Storage paths

- `/Volumes/workspace/spark_project/uploads`: uploaded datasets
- `/Volumes/workspace/spark_project/results`: job results

## Getting started

1. Install the Databricks CLI: `winget install Databricks.DatabricksCLI`
2. Log in: `databricks auth login --host https://dbc-ac8329d1-bdad.cloud.databricks.com`
3. Deploy the app after changing `app/`: `.\infra\deploy_app.ps1`
4. Run the performance evaluation: `.\perf\run_benchmark.ps1 -Label final` (add `-Scale 10` for the 10x dataset)

Infrastructure details: [docs/PERSON1_INFRA.md](docs/PERSON1_INFRA.md)
