import io
import json
import os
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute, jobs
from flask import Flask, Response, jsonify, redirect, render_template_string, request, url_for
from werkzeug.utils import secure_filename

app = Flask(__name__)

UPLOADS = "/Volumes/workspace/spark_project/uploads"
RESULTS = "/Volumes/workspace/spark_project/results"
WORKSPACE_BASE = "/Workspace/Users/mahmoud20820055@gmail.com/spark_project"
HISTORY_FILE = f"{RESULTS}/_job_history.json"
LAST_UPLOAD_META = f"{UPLOADS}/_last_upload.json"

ALLOWED_EXTENSIONS = {"csv", "json", "parquet"}

# Full dataset, too large to upload through the browser
DEFAULT_DATASET = "online_retail_ii/online_retail_ii.csv"

JOBS = {
    "smoke_test": {
        "label": "Smoke Test (smoke_test.py)",
        "path": f"{WORKSPACE_BASE}/smoke_test.py",
    },
    "prepare_data": {
        "label": "Prepare Data (prepare_job.py)",
        "path": f"{WORKSPACE_BASE}/spark/prepare_job.py",
        "needs_dataset": True,
    },
    "monthly_sales": {
        "label": "Monthly Sales (monthly_sales_job.py)",
        "path": f"{WORKSPACE_BASE}/spark/monthly_sales_job.py",
        "needs_dataset": True,
    },
    "kmeans": {
        "label": "K-Means Clustering (kmeans_job.py)",
        "path": f"{WORKSPACE_BASE}/spark/kmeans_job.py",
        "needs_dataset": True,
    },
    "fpgrowth": {
        "label": "FP-Growth Rules (fpgrowth_job.py)",
        "path": f"{WORKSPACE_BASE}/spark/fpgrowth_job.py",
        "needs_dataset": True,
    },
    "supervised": {
        "label": "Supervised ML (supervised_job.py)",
        "path": f"{WORKSPACE_BASE}/spark/supervised_job.py",
        "needs_dataset": True,
    },
}

_MEMORY_HISTORY = []

BASE_STYLE = """
  <style>
    body {
      font-family: Arial, sans-serif;
      max-width: 960px;
      margin: 30px auto;
      padding: 0 15px;
      color: #222;
      line-height: 1.5;
    }
    h1 { border-bottom: 1px solid #ccc; padding-bottom: 8px; }
    nav { margin-bottom: 18px; }
    nav a { margin-right: 14px; }
    .box {
      border: 1px solid #ccc;
      padding: 15px;
      margin-bottom: 20px;
    }
    .box h2 { margin-top: 0; font-size: 18px; }
    .msg {
      padding: 10px;
      margin-bottom: 15px;
      border: 1px solid #999;
      background: #f5f5f5;
    }
    .err {
      border-color: #b00020;
      background: #fff4f4;
      color: #8a0019;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      margin-top: 10px;
    }
    th, td {
      border: 1px solid #ccc;
      padding: 6px 10px;
      text-align: left;
      vertical-align: top;
    }
    th { background: #f0f0f0; }
    button, input[type="submit"] {
      padding: 6px 14px;
      cursor: pointer;
    }
    pre {
      background: #f5f5f5;
      border: 1px solid #ccc;
      padding: 10px;
      overflow-x: auto;
      max-height: 320px;
    }
    .badge {
      display: inline-block;
      padding: 2px 8px;
      border: 1px solid #888;
      font-size: 12px;
      text-transform: uppercase;
    }
  </style>
"""

HTML_TEMPLATE = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Cloud Spark Processing Service</title>
  """ + BASE_STYLE + """
</head>
<body>

  <h1>Cloud Spark Data Processing Service</h1>
  <p>SICT 4313 Course Project &mdash; Upload a dataset, run a Spark job on Databricks, and inspect results.</p>

  <nav>
    <a href="{{ url_for('index') }}">Home</a>
    <a href="{{ url_for('job_history') }}">Job History</a>
    <a href="/health">/health</a>
    <a href="/selftest">/selftest</a>
  </nav>

  {% if message %}
    <div class="msg {% if is_error %}err{% endif %}"><strong>Status:</strong> {{ message }}</div>
  {% endif %}

  <div class="box">
    <h2>1. Upload Dataset (CSV, JSON, Parquet only)</h2>
    <form action="{{ url_for('upload_file') }}" method="post" enctype="multipart/form-data">
      <input type="file" name="dataset" accept=".csv,.json,.parquet" required>
      <input type="submit" value="Upload to Cloud">
    </form>

    {% if dataset_info %}
      <h4>Latest Dataset Info</h4>
      <table>
        <tr><th>Name</th><td>{{ dataset_info.name }}</td></tr>
        <tr><th>Format</th><td>{{ dataset_info.extension|upper }}</td></tr>
        <tr><th>Size</th><td>{{ dataset_info.size_human }} ({{ dataset_info.size_bytes }} bytes)</td></tr>
        <tr><th>Uploaded At (UTC)</th><td>{{ dataset_info.uploaded_at }}</td></tr>
        {% if dataset_info.columns %}
          <tr><th>Detected Columns</th><td>{{ dataset_info.columns|join(', ') }}</td></tr>
        {% endif %}
      </table>
      {% if dataset_info.sample %}
        <p><strong>Sample Preview:</strong></p>
        <pre>{{ dataset_info.sample }}</pre>
      {% endif %}
    {% endif %}

    <h4>Files in Uploads ({{ uploads|length }})</h4>
    {% if uploads %}
      <ul>
        {% for f in uploads %}
          {% if not f.startswith('_') %}
            <li>{{ f }}</li>
          {% endif %}
        {% endfor %}
      </ul>
    {% else %}
      <p>No files uploaded yet.</p>
    {% endif %}
  </div>

  <div class="box">
    <h2>2. Run Spark Job</h2>
    <p>Submit a serverless Spark job (Environment v4) to process data.</p>
    <form action="{{ url_for('run_job') }}" method="post">
      <label for="job_name">Select Job:</label>
      <select name="job_name" id="job_name">
        {% for key, meta in jobs.items() %}
          <option value="{{ key }}" {% if key == selected_job %}selected{% endif %}>{{ meta.label }}</option>
        {% endfor %}
      </select>
      <label for="dataset_name">Dataset:</label>
      <select name="dataset_name" id="dataset_name">
        {% for d in datasets %}
          <option value="{{ d }}" {% if d == selected_dataset %}selected{% endif %}>{{ d }}</option>
        {% endfor %}
      </select>
      <button type="submit">Run Spark Job</button>
    </form>

    {% if active_job %}
      <div id="active-job-panel" data-run-id="{{ active_job.run_id }}" style="margin-top: 12px;">
        <strong>Active Run:</strong> #{{ active_job.run_id }} ({{ active_job.job_label }})<br>
        <strong>Status:</strong> <span class="badge" id="job-status">{{ active_job.status }}</span><br>
        <strong>Start (UTC):</strong> <span id="job-start">{{ active_job.start_time }}</span><br>
        <strong>End (UTC):</strong> <span id="job-end">{{ active_job.end_time or '-' }}</span><br>
        <strong>Error:</strong> <span id="job-error">{{ active_job.error_message or 'None' }}</span>
        {% if active_job.output %}
          <br><strong>Dataset:</strong> {{ active_job.dataset }}
          <br><strong>Results:</strong> <a href="{{ url_for('index', view=active_job.output) }}">{{ active_job.output }}</a>
          (available when the job is completed)
        {% endif %}
      </div>
    {% endif %}
  </div>

  <div class="box">
    <h2>3. Processing Results</h2>
    {% if results %}
      <table>
        <thead>
          <tr>
            <th>Result File / Folder</th>
            <th>Action</th>
          </tr>
        </thead>
        <tbody>
          {% for r in results %}
            {% if not r.startswith('_') %}
              <tr>
                <td>{{ r }}</td>
                <td>
                  <a href="{{ url_for('index', view=r) }}">Open</a>
                </td>
              </tr>
            {% endif %}
          {% endfor %}
        </tbody>
      </table>
    {% else %}
      <p>No results found yet.</p>
    {% endif %}

    {% if preview_name %}
      <h4>Preview: {{ preview_name }}{% if sub_path %}/{{ sub_path }}{% endif %}</h4>
      {% if preview_dirs %}
        <p>
          Subfolders:
          {% for d in preview_dirs %}
            <a href="{{ url_for('index', view=preview_name, sub=(sub_path ~ '/' ~ d).strip('/')) }}">{{ d }}</a>
            {% if not loop.last %} | {% endif %}
          {% endfor %}
        </p>
      {% endif %}
      {% if preview_files %}
        <p>
          Download:
          {% for f in preview_files %}
            <a href="{{ url_for('download_result', filename=(preview_name ~ '/' ~ sub_path).strip('/') ~ '/' ~ f) }}">{{ f }}</a>
            {% if not loop.last %} | {% endif %}
          {% endfor %}
        </p>
      {% endif %}
      <pre>{{ preview_content }}</pre>
    {% endif %}
  </div>

  <script>
    (function () {
      const panel = document.getElementById("active-job-panel");
      if (!panel) return;
      const runId = panel.dataset.runId;
      const statusEl = document.getElementById("job-status");
      const endEl = document.getElementById("job-end");
      const errEl = document.getElementById("job-error");

      async function poll() {
        try {
          const res = await fetch(`/api/job-status/${runId}`);
          if (!res.ok) return;
          const data = await res.json();
          statusEl.textContent = data.status || "unknown";
          endEl.textContent = data.end_time || "-";
          errEl.textContent = data.error_message || "None";
          if (data.status === "queued" || data.status === "running") {
            setTimeout(poll, 4000);
          }
        } catch (_) {}
      }

      if (["queued", "running"].includes(statusEl.textContent.trim().toLowerCase())) {
        setTimeout(poll, 4000);
      }
    })();
  </script>
</body>
</html>
"""

HISTORY_TEMPLATE = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Job History &mdash; Cloud Spark Processing Service</title>
  """ + BASE_STYLE + """
  <style>
    /* the table is wider than the normal page: let the page grow with it */
    body { max-width: none; width: max-content; }
    th, td { white-space: nowrap; }
    td:last-child { white-space: normal; max-width: 320px; }
  </style>
</head>
<body>
  <h1>Job History</h1>
  <nav>
    <a href="{{ url_for('index') }}">Back to Home</a>
    <a href="{{ url_for('job_history') }}">Refresh</a>
  </nav>

  <div class="box">
    {% if history %}
      <table>
        <thead>
          <tr>
            <th>Run ID</th>
            <th>Job</th>
            <th>Dataset</th>
            <th>Results</th>
            <th>Status</th>
            <th>Start (UTC)</th>
            <th>End (UTC)</th>
            <th>Error Message</th>
          </tr>
        </thead>
        <tbody>
          {% for item in history %}
            <tr>
              <td>{{ item.run_id }}</td>
              <td>{{ item.job_label }}</td>
              <td>{{ item.dataset or '-' }}</td>
              <td>{% if item.output %}<a href="{{ url_for('index', view=item.output) }}">{{ item.output }}</a>{% else %}-{% endif %}</td>
              <td><span class="badge">{{ item.status }}</span></td>
              <td>{{ item.start_time }}</td>
              <td>{{ item.end_time or '-' }}</td>
              <td>{{ item.error_message or '-' }}</td>
            </tr>
          {% endfor %}
        </tbody>
      </table>
    {% else %}
      <p>No jobs recorded yet.</p>
    {% endif %}
  </div>
</body>
</html>
"""


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def human_size(num_bytes):
    size = float(num_bytes)
    for unit in ["B", "KB", "MB", "GB"]:
        if size < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} TB"


def allowed_file(filename):
    if "." not in filename:
        return False
    ext = filename.rsplit(".", 1)[1].lower()
    return ext in ALLOWED_EXTENSIONS


def list_volume(path):
    w = WorkspaceClient()
    return [entry.name for entry in w.files.list_directory_contents(path)]


def list_datasets(uploads):
    files = [f for f in uploads if not f.startswith("_") and allowed_file(f)]
    return [DEFAULT_DATASET] + sorted(files)


def read_json_volume(path, default):
    try:
        w = WorkspaceClient()
        resp = w.files.download(path)
        raw = resp.contents.read().decode("utf-8", errors="replace")
        return json.loads(raw)
    except Exception:
        return default


def write_json_volume(path, payload):
    try:
        w = WorkspaceClient()
        data = json.dumps(payload, indent=2).encode("utf-8")
        w.files.upload(path, io.BytesIO(data), overwrite=True)
    except Exception:
        pass


def load_history():
    data = read_json_volume(HISTORY_FILE, None)
    if isinstance(data, list):
        return data
    return list(_MEMORY_HISTORY)


def save_history(records):
    global _MEMORY_HISTORY
    _MEMORY_HISTORY = records[:100]
    write_json_volume(HISTORY_FILE, _MEMORY_HISTORY)


def upsert_history_record(record):
    records = load_history()
    updated = False
    for idx, item in enumerate(records):
        if str(item.get("run_id")) == str(record.get("run_id")):
            records[idx] = {**item, **record}
            updated = True
            break
    if not updated:
        records.insert(0, record)
    save_history(records)
    return record


def map_run_to_record(run_id, existing=None):
    w = WorkspaceClient()
    run = w.jobs.get_run(run_id=int(run_id))
    life = run.state.life_cycle_state.value if run.state and run.state.life_cycle_state else "UNKNOWN"
    result = run.state.result_state.value if run.state and run.state.result_state else None
    msg = run.state.state_message if run.state else None

    if life in {"PENDING", "QUEUED"}:
        status = "queued"
    elif life in {"RUNNING", "TERMINATING"}:
        status = "running"
    elif result == "SUCCESS":
        status = "completed"
    else:
        status = "failed"

    base = dict(existing or {})
    base.update({
        "run_id": int(run_id),
        "status": status,
        "error_message": msg if status == "failed" else None,
    })
    if status in {"completed", "failed"} and not base.get("end_time"):
        base["end_time"] = now_utc()
    return upsert_history_record(base)


def build_dataset_summary(filename, ext, raw_bytes):
    columns = []
    sample = ""
    if ext == "csv":
        text = raw_bytes[:16000].decode("utf-8", errors="replace")
        lines = text.splitlines()
        if lines:
            columns = [c.strip() for c in lines[0].split(",")]
        sample = "\n".join(lines[:6])
    elif ext == "json":
        text = raw_bytes[:16000].decode("utf-8", errors="replace")
        sample = "\n".join(text.splitlines()[:10])
    else:
        sample = "Parquet binary dataset (schema inspection requires Spark/PyArrow)."

    return {
        "name": filename,
        "extension": ext,
        "size_bytes": len(raw_bytes),
        "size_human": human_size(len(raw_bytes)),
        "uploaded_at": now_utc(),
        "columns": columns,
        "sample": sample,
    }


@app.route("/")
def index():
    message = request.args.get("msg", "")
    is_error = request.args.get("err", "0") == "1"
    view_file = request.args.get("view", "")
    sub_path = request.args.get("sub", "").strip("/")
    run_id_param = request.args.get("run_id", "")
    selected_job = request.args.get("job", "smoke_test")
    preview_content = ""
    preview_dirs = []
    preview_files = []

    try:
        uploads = list_volume(UPLOADS)
        results = list_volume(RESULTS)
    except Exception as error:
        uploads = []
        results = []
        message = f"Error connecting to Databricks storage: {error}"
        is_error = True

    dataset_info = read_json_volume(LAST_UPLOAD_META, None)

    active_job = None
    history = load_history()
    if run_id_param:
        existing = next((r for r in history if str(r.get("run_id")) == str(run_id_param)), None)
        try:
            active_job = map_run_to_record(run_id_param, existing)
        except Exception as error:
            active_job = existing or {
                "run_id": run_id_param,
                "job_label": selected_job,
                "status": "failed",
                "start_time": now_utc(),
                "end_time": now_utc(),
                "error_message": str(error),
            }

    if view_file:
        try:
            w = WorkspaceClient()
            rel_path = f"{view_file}/{sub_path}".strip("/") if sub_path else view_file
            target_path = f"{RESULTS}/{rel_path}"

            try:
                entries = list(w.files.list_directory_contents(target_path))
                lines = [f"Directory: {rel_path}", ""]
                for entry in entries:
                    kind = "DIR " if entry.is_directory else "FILE"
                    size = f" ({entry.file_size} bytes)" if entry.file_size is not None else ""
                    lines.append(f"[{kind}] {entry.name}{size}")
                    if entry.is_directory:
                        preview_dirs.append(entry.name)
                    elif not entry.name.startswith("_"):
                        preview_files.append(entry.name)

                sample_file = next(
                    (
                        e for e in entries
                        if not e.is_directory
                        and e.name.lower().endswith((".csv", ".json", ".txt", ".log", ".md"))
                    ),
                    None,
                )
                if sample_file:
                    sample_resp = w.files.download(f"{target_path}/{sample_file.name}")
                    sample_text = sample_resp.contents.read(15000).decode("utf-8", errors="replace")
                    lines.extend(["", f"--- Sample: {sample_file.name} ---", sample_text])

                preview_content = "\n".join(lines)
            except Exception:
                resp = w.files.download(target_path)
                raw_bytes = resp.contents.read(15000)
                preview_content = raw_bytes.decode("utf-8", errors="replace")
        except Exception as error:
            preview_content = f"Could not preview '{view_file}' (it might be a directory or binary file): {error}"

    return render_template_string(
        HTML_TEMPLATE,
        uploads=uploads,
        results=results,
        jobs=JOBS,
        selected_job=selected_job,
        dataset_info=dataset_info,
        datasets=list_datasets(uploads),
        selected_dataset=request.args.get("dataset") or (dataset_info or {}).get("name") or DEFAULT_DATASET,
        active_job=active_job,
        message=message,
        is_error=is_error,
        preview_name=view_file,
        sub_path=sub_path,
        preview_dirs=preview_dirs,
        preview_files=preview_files,
        preview_content=preview_content,
    )


@app.route("/upload", methods=["POST"])
def upload_file():
    if "dataset" not in request.files:
        return redirect(url_for("index", msg="No file selected.", err="1"))

    file = request.files["dataset"]
    if not file.filename:
        return redirect(url_for("index", msg="No file selected.", err="1"))

    filename = secure_filename(file.filename)
    if not allowed_file(filename):
        return redirect(
            url_for("index", msg="Invalid file format. Only CSV, JSON, and Parquet are allowed.", err="1")
        )

    ext = filename.rsplit(".", 1)[1].lower()
    raw_bytes = file.read()
    destination = f"{UPLOADS}/{filename}"

    try:
        w = WorkspaceClient()
        w.files.upload(destination, io.BytesIO(raw_bytes), overwrite=True)
        info = build_dataset_summary(filename, ext, raw_bytes)
        write_json_volume(LAST_UPLOAD_META, info)
        return redirect(url_for("index", msg=f"Uploaded '{filename}' ({info['size_human']}) successfully."))
    except Exception as error:
        return redirect(url_for("index", msg=f"Upload failed: {error}", err="1"))


@app.route("/run-job", methods=["POST"])
def run_job():
    job_key = request.form.get("job_name", "smoke_test")
    job_meta = JOBS.get(job_key, JOBS["smoke_test"])

    w = WorkspaceClient()
    start_ts = now_utc()
    dataset = None
    output = None
    parameters = []
    if job_meta.get("needs_dataset"):
        dataset = request.form.get("dataset_name", DEFAULT_DATASET)
        if dataset not in list_datasets(list_volume(UPLOADS)):
            return redirect(url_for("index", msg=f"Dataset not found: {dataset}", err="1", job=job_key))
        # one folder per run, so runs do not overwrite each other
        output = f"{job_key}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
        parameters = ["--input", f"{UPLOADS}/{dataset}", "--output", f"{RESULTS}/{output}"]
    try:
        waiter = w.jobs.submit(
            run_name=f"web-ui-{job_key}",
            tasks=[
                jobs.SubmitTask(
                    task_key="spark_task",
                    spark_python_task=jobs.SparkPythonTask(
                        python_file=job_meta["path"], parameters=parameters
                    ),
                    environment_key="default",
                )
            ],
            environments=[
                jobs.JobEnvironment(
                    environment_key="default",
                    spec=compute.Environment(client="4"),
                )
            ],
        )
        run_id = waiter.run_id
        record = {
            "run_id": run_id,
            "job_key": job_key,
            "job_label": job_meta["label"],
            "dataset": dataset,
            "output": output,
            "status": "queued",
            "start_time": start_ts,
            "end_time": None,
            "error_message": None,
        }
        upsert_history_record(record)
        return redirect(url_for("index", msg=f"Submitted {job_meta['label']} (Run ID: {run_id}).", run_id=run_id, job=job_key, dataset=dataset))
    except Exception as error:
        fail_record = {
            "run_id": f"err-{int(datetime.now(timezone.utc).timestamp())}",
            "job_key": job_key,
            "job_label": job_meta["label"],
            "dataset": dataset,
            "output": output,
            "status": "failed",
            "start_time": start_ts,
            "end_time": now_utc(),
            "error_message": str(error),
        }
        upsert_history_record(fail_record)
        return redirect(url_for("index", msg=f"Job submission failed: {error}", err="1", job=job_key))


@app.route("/api/job-status/<int:run_id>")
def api_job_status(run_id):
    history = load_history()
    existing = next((r for r in history if str(r.get("run_id")) == str(run_id)), None)
    try:
        record = map_run_to_record(run_id, existing)
        return jsonify(record)
    except Exception as error:
        return jsonify({"run_id": run_id, "status": "failed", "error_message": str(error)}), 500


@app.route("/history")
def job_history():
    history = load_history()
    return render_template_string(HISTORY_TEMPLATE, history=history)


@app.route("/download/<path:filename>")
def download_result(filename):
    try:
        w = WorkspaceClient()
        resp = w.files.download(f"{RESULTS}/{filename}")
        data = resp.contents.read()
        return Response(
            data,
            mimetype="application/octet-stream",
            headers={"Content-Disposition": f"attachment; filename={secure_filename(filename)}"},
        )
    except Exception as error:
        return redirect(url_for("index", msg=f"Download failed: {error}", err="1"))


@app.route("/health")
def health():
    try:
        return jsonify(status="ok", uploads=list_volume(UPLOADS), results=list_volume(RESULTS))
    except Exception as error:
        return jsonify(status="error", message=str(error)), 500


@app.route("/selftest")
def selftest():
    w = WorkspaceClient()
    try:
        run = w.jobs.submit(
            run_name="app-selftest",
            tasks=[
                jobs.SubmitTask(
                    task_key="smoke",
                    spark_python_task=jobs.SparkPythonTask(python_file=JOBS["smoke_test"]["path"]),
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