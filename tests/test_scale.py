"""0.2.0: big logs, Spark and Databricks, and many failures at once."""
import gzip
import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from pipehawk import collect
from pipehawk.classify import diagnose
from pipehawk.cli import main, since_iso
from pipehawk.collect import read_text
from pipehawk.collect.spark import DatabricksRuns, SparkError, from_spark_logs


@pytest.fixture(autouse=True)
def iso_home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("PIPEHAWK_HOME", str(tmp_path / "home" / ".pipehawk"))


def test_huge_log_keeps_the_first_error_and_the_end(tmp_path, monkeypatch):
    monkeypatch.setattr(collect, "MAX_BYTES", 50_000)
    p = tmp_path / "big.log"
    with open(p, "w") as f:
        f.write("ERROR java.lang.OutOfMemoryError: Java heap space\n")
        for i in range(20_000):
            f.write(f"INFO step {i} ok\n")
        f.write("INFO the end\n")
    text = read_text(p)
    assert len(text) < 60_000
    assert "OutOfMemoryError" in text and text.rstrip().endswith("the end") and "skipped" in text
    assert diagnose(collect.from_file(p)).title == "Out of memory"


def test_gz_logs_are_read(tmp_path):
    p = tmp_path / "stderr.gz"
    with gzip.open(p, "wt") as f:
        f.write("INFO starting\nERROR Total size of serialized results of 12 tasks (1100.0 MiB) "
                "is bigger than spark.driver.maxResultSize (1024.0 MiB)\n")
    assert "maxResultSize" in read_text(p)


def _yarn(tmp_path):
    base = tmp_path / "application_1700000000000_0042"
    (base / "container_01").mkdir(parents=True)
    (base / "container_01" / "stdout").write_text("INFO driver started\nINFO all good\n")
    (base / "container_01" / "driver.log").write_text(
        "INFO starting job\nERROR org.apache.spark.SparkException: Could not execute broadcast in 300 secs. "
        "You can increase the timeout for broadcasts via spark.sql.broadcastTimeout\n")
    for i in range(2, 30):
        d = base / f"container_{i:02d}"
        d.mkdir()
        (d / "stderr").write_text("INFO executor running\nINFO task done\n")
    with gzip.open(base / "container_07" / "stderr.gz", "wt") as f:
        f.write("ERROR Executor: Exception in task 3.0\njava.lang.OutOfMemoryError: Java heap space\n")
    return base


def test_spark_folder_keeps_only_files_with_errors_driver_first(tmp_path):
    f = from_spark_logs(_yarn(tmp_path))
    assert f.source == "spark" and f.extra["files_with_errors"] == 2 and f.extra["files_read"] >= 31
    assert f.log.index("driver.log") < f.log.index("stderr.gz")
    assert diagnose(f).title == "Spark broadcast join timed out"


def test_cli_spark(tmp_path, capsys):
    assert main(["explain", "--spark", str(_yarn(tmp_path))]) == 0
    out = capsys.readouterr().out
    assert "broadcast join timed out" in out and "Out of memory" in out.replace("out of memory", "Out of memory")


def test_spark_missing_folder(tmp_path):
    with pytest.raises(SparkError):
        from_spark_logs(tmp_path / "nope")


@pytest.mark.parametrize("line,title", [
    ("org.apache.spark.shuffle.FetchFailedException: Failed to connect to ip-10-0-1-2", "Spark lost shuffle data (executor lost)"),
    ("io.delta.exceptions.ConcurrentAppendException: Files were added to partition [dt=2026-12-21]",
     "Delta table changed by another job"),
    ("Total size of serialized results of 20 tasks (4.1 GiB) is bigger than spark.driver.maxResultSize (4.0 GiB)",
     "Spark result too big for the driver"),
    ("Container killed by YARN for exceeding physical memory limits. ExecutorLostFailure (executor 9)", "Out of memory"),
])
def test_spark_patterns(line, title):
    assert diagnose(collect.from_text("ERROR " + line)).title == title


def test_since_iso():
    assert since_iso("2026-12-21") == "2026-12-21T00:00:00Z"
    assert since_iso("24h").endswith("Z")
    with pytest.raises(SystemExit):
        since_iso("yesterday")


# ------------------------------------------------ fake Airflow with many failed runs (paged)

def fake_airflow_many(n_runs=130):
    seen = []

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, obj, ctype="application/json"):
            body = json.dumps(obj).encode() if not isinstance(obj, str) else obj.encode()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            q = dict(urllib.parse.parse_qsl(u.query))
            seen.append(self.path)
            if u.path == "/api/v1/version":
                return self._send({"version": "2.10.0"})
            if u.path == "/api/v2/version":
                self.send_response(404)
                self.end_headers()
                return
            if u.path == "/api/v1/dags/~/dagRuns":
                off, lim = int(q.get("offset", 0)), int(q.get("limit", 100))
                runs = [{"dag_id": f"dag_{i % 3}", "dag_run_id": f"run_{i}", "state": "failed"}
                        for i in range(n_runs)][off:off + lim]
                return self._send({"dag_runs": runs, "total_entries": n_runs})
            if u.path.endswith("/taskInstances"):
                return self._send({"task_instances": [{"task_id": "load", "state": "failed", "try_number": 1}],
                                   "total_entries": 1})
            if u.path.endswith("/tasks"):
                return self._send({"tasks": [{"task_id": "load", "downstream_task_ids": ["report"]},
                                             {"task_id": "report", "downstream_task_ids": []}]})
            if "/logs/" in u.path:
                run = u.path.split("/dagRuns/")[1].split("/")[0]
                i = int(run.split("_")[1])
                msg = ("psycopg2.OperationalError: FATAL: password authentication failed for user \"etl\""
                       if i % 2 else "MemoryError")
                return self._send(f"[2026-12-21] ERROR - {msg}\n", "text/plain")
            self.send_response(404)
            self.end_headers()

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, seen


def test_all_dags_since_pages_and_groups_by_cause(capsys):
    srv, seen = fake_airflow_many(130)
    try:
        url = f"http://127.0.0.1:{srv.server_address[1]}"
        main(["explain", "--airflow-url", url, "--all-dags", "--since", "24h", "--max", "500"])
        out = capsys.readouterr().out
        assert "130 failures, 2 different causes" in out
        assert any("offset=100" in p for p in seen)           # the second page was read
        assert any("start_date_gte=" in p for p in seen)
        main(["explain", "--airflow-url", url, "--all-dags", "--json", "--max", "10"])
        data = json.loads(capsys.readouterr().out)
        assert len(data["failures"]) == 10 and sum(data["by_cause"].values()) == 10
    finally:
        srv.shutdown()


def test_databricks_needs_https_and_a_token():
    with pytest.raises(SparkError):
        DatabricksRuns("", "")
    with pytest.raises(SparkError, match="https"):
        DatabricksRuns("http://x.cloud.databricks.com", "t")


def test_databricks_failed_tasks(monkeypatch):
    api = DatabricksRuns("adb-1.azuredatabricks.net", "t")
    calls = []

    def fake_get(path, **p):
        calls.append((path, p))
        if path.endswith("/runs/get"):
            return {"job_id": 7, "run_name": "nightly", "tasks": [
                {"task_key": "ingest", "run_id": 11, "state": {"result_state": "SUCCESS"}},
                {"task_key": "aggregate", "run_id": 12, "state": {"result_state": "FAILED",
                                                                   "state_message": "Workload failed"}}]}
        return {"error": "SparkException: Job aborted due to stage failure",
                "error_trace": "Caused by: java.lang.OutOfMemoryError: Java heap space"}

    monkeypatch.setattr(api, "get", fake_get)
    fails = api.failures(10)
    assert [f.task_id for f in fails] == ["aggregate"] and fails[0].run_id == "12"
    assert diagnose(fails[0]).title == "Out of memory"
    assert api.host.startswith("https://")
