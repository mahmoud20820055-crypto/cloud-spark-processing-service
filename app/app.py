import os

from databricks.sdk import WorkspaceClient
from flask import Flask, jsonify

app = Flask(__name__)
UPLOADS = "/Volumes/workspace/spark_project/uploads"
RESULTS = "/Volumes/workspace/spark_project/results"
SMOKE_TEST = "/Workspace/Users/mahmoud20820055@gmail.com/spark_project/smoke_test.py"


def list_volume(path):
    w = WorkspaceClient()
    return [entry.name for entry in w.files.list_directory_contents(path)]


@app.route("/")
def index():
    return (
        "<h1>Cloud Spark Service</h1>"
        "<p>Deployment is working. The real UI goes here.</p>"
        '<p><a href="/health">/health</a></p>'
    )


@app.route("/health")
def health():
    try:
        return jsonify(status="ok", uploads=list_volume(UPLOADS), results=list_volume(RESULTS))
    except Exception as error:
        return jsonify(status="error", message=str(error)), 500


@app.route("/selftest")
def selftest():
    """Checks that the app can submit a Spark job and wait for it."""
    from databricks.sdk.service import compute, jobs

    w = WorkspaceClient()
    try:
        run = w.jobs.submit(
            run_name="app-selftest",
            tasks=[
                jobs.SubmitTask(
                    task_key="smoke",
                    spark_python_task=jobs.SparkPythonTask(python_file=SMOKE_TEST),
                    environment_key="default",
                )
            ],
            environments=[jobs.JobEnvironment(environment_key="default", spec=compute.Environment(client="4"))],
        ).result()
        return jsonify(run_id=run.run_id, state=run.state.result_state.value, message=run.state.state_message)
    except Exception as error:
        return jsonify(status="error", message=str(error)), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", 8000)))
