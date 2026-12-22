"""Spark logs: a driver log, a folder of YARN, EMR or Databricks cluster logs (executor stderr
and stdout, log4j files, .gz too), or a failed Databricks job run through its REST API.

PipeHawk only reads. A folder can hold thousands of executor logs, so each file is read as its
start and end (see read_text) and only the files with error lines are kept, most errors first."""
from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Optional

from ..models import Failure
from . import read_text

PER_FILE_BYTES = 1_000_000
MAX_FILES = 40
ERRORISH = re.compile(r"\b(ERROR|FATAL|Exception|Error:|Caused by:|Traceback|exit code \d+|Killed)\b")
LOG_NAME = re.compile(r"(stderr|stdout|\.log|\.out|log4j|driver|executor|syslog|container_)", re.I)


class SparkError(RuntimeError):
    pass


def _files(base: Path) -> list:
    if base.is_file():
        return [base]
    out = []
    for root, dirs, names in os.walk(base):
        dirs[:] = sorted(d for d in dirs if not d.startswith("."))
        for n in sorted(names):
            p = Path(root) / n
            if n.startswith(".") or p.is_symlink() or not p.is_file():
                continue
            if LOG_NAME.search(n) or n.endswith(".gz"):
                out.append(p)
    return out


def from_spark_logs(path, app: Optional[str] = None) -> Failure:
    """One failure for a Spark application, from its driver log or a folder of its logs."""
    base = Path(path)
    if not base.exists():
        raise SparkError(f"Not found: {path}")
    files = _files(base)
    if not files:
        raise SparkError(f"No log files (stderr, stdout, *.log, log4j, .gz) in {path}")
    scored = []
    for p in files:
        try:
            text = read_text(p, PER_FILE_BYTES if base.is_dir() else None)
        except OSError:
            continue
        errs = len(ERRORISH.findall(text))
        if errs or base.is_file():
            scored.append((errs, str(p), text))
    if not scored:
        return Failure(source="spark", log="", log_path=str(path), label=app or base.name)
    # the driver first (it holds the job's own error), then the files with most errors
    scored.sort(key=lambda x: ("driver" not in x[1].lower(), -x[0], x[1]))
    parts = []
    for _, name, text in scored[:MAX_FILES]:
        rel = os.path.relpath(name, str(base)) if base.is_dir() else os.path.basename(name)
        parts.append(f"==> {rel} <== (read by PipeHawk)\n{text}")
    f = Failure(source="spark", log="\n".join(parts), log_path=str(path), label=app or base.name)
    f.extra["files_with_errors"] = len(scored)
    f.extra["files_read"] = len(files)
    return f


# ----------------------------------------------------------------- Databricks Jobs API (read only)

class DatabricksRuns:
    """Failed tasks of a Databricks job run, with their error and stack trace. Needs
    PIPEHAWK_DATABRICKS_HOST and PIPEHAWK_DATABRICKS_TOKEN (a read-only token is enough)."""

    def __init__(self, host: str, token: str, timeout: float = 30):
        if not host or not token:
            raise SparkError("Set PIPEHAWK_DATABRICKS_HOST and PIPEHAWK_DATABRICKS_TOKEN.")
        host = host.rstrip("/")
        if not host.startswith("https://"):
            if host.startswith("http://"):
                raise SparkError("Use https:// for Databricks, so the token is encrypted.")
            host = "https://" + host
        self.host, self.token, self.timeout = host, token, timeout

    def get(self, path: str, **params) -> dict:
        url = f"{self.host}{path}?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {self.token}",
                                                   "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            raise SparkError(f"Databricks API {e.code} on {path}: {e.read().decode('utf-8', 'replace')[:300]}") from None
        except urllib.error.URLError as e:
            raise SparkError(f"Cannot reach Databricks at {self.host}: {e.reason}") from None
        except ValueError:
            raise SparkError(f"Databricks returned non-JSON for {path}") from None

    def failures(self, run_id) -> list:
        run = self.get("/api/2.1/jobs/runs/get", run_id=run_id)
        tasks = run.get("tasks") or [run]
        out = []
        for t in tasks:
            state = (t.get("state") or {})
            if state.get("result_state") not in ("FAILED", "TIMEDOUT", "INTERNAL_ERROR", "CANCELED") \
                    and state.get("life_cycle_state") != "INTERNAL_ERROR":
                continue
            rid = t.get("run_id") or run_id
            try:
                o = self.get("/api/2.1/jobs/runs/get-output", run_id=rid)
            except SparkError as e:
                o = {"error": str(e)}
            text = "\n".join(x for x in (state.get("state_message"), o.get("error"), o.get("error_trace"),
                                         o.get("logs")) if x)
            f = Failure(source="spark", log=text, task_id=t.get("task_key") or run.get("run_name"),
                        run_id=str(rid), log_path=f"{self.host} (Databricks run {run_id})")
            f.extra["job_id"] = run.get("job_id")
            out.append(f)
        if not out:
            raise SparkError(f"Databricks run {run_id} has no failed tasks.")
        return out
