"""Runs on Databricks every 6 hours (job: keep-spark-service-running).

Free Edition stops the app's compute after a while. This starts it again if it is stopped.
"""
from datetime import timedelta

from databricks.sdk import WorkspaceClient

APP = "spark-service"

w = WorkspaceClient()
state = w.apps.get(APP).compute_status.state.value
print(f"{APP} compute: {state}")
if state in ("STOPPED", "ERROR"):
    w.apps.start(APP).result(timeout=timedelta(minutes=15))
    print(f"started, compute: {w.apps.get(APP).compute_status.state.value}")
