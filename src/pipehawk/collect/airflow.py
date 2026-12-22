"""Read failed Airflow tasks: from the log folder, from the REST API (Airflow 2 and 3), or from the
context Airflow passes to on_failure_callback."""
from __future__ import annotations

import base64
import json
import re
import traceback
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Optional

from ..models import Failure
from . import read_text


class AirflowError(RuntimeError):
    pass


# ----------------------------------------------------------------- Airflow 3 structured logs

def _item_lines(item) -> list:
    if not isinstance(item, dict):
        return [str(item)]
    lvl = str(item.get("level", "")).upper()
    ev = item.get("event", "")
    lines = [f"{lvl} - {ev}" if lvl else str(ev)]
    for det in item.get("error_detail") or []:
        if isinstance(det, dict):
            for fr in det.get("frames") or []:
                if isinstance(fr, dict):
                    lines.append(f'  File "{fr.get("filename")}", line {fr.get("lineno")}, in {fr.get("name")}')
            lines.append(f"{det.get('exc_type', 'Error')}: {det.get('exc_value', '')}")
    return lines


def flatten(text: str) -> str:
    """Airflow 3 writes task logs as JSON lines. Turn them into plain readable lines;
    plain-text logs (Airflow 2) come back unchanged."""
    if not text or '"event"' not in text:
        return text
    out = []
    for line in text.splitlines():
        s = line.strip()
        if s.startswith("{") and '"event"' in s:
            try:
                out.extend(_item_lines(json.loads(s)))
                continue
            except ValueError:
                pass
        out.append(line)
    return "\n".join(out)


# ----------------------------------------------------------------- log folder

def _attempt(p: Path) -> int:
    m = re.search(r"attempt=(\d+)", p.name) or re.match(r"(\d+)\.log$", p.name)
    return int(m.group(1)) if m else 0


def _run_of(p: Path) -> Optional[str]:
    for part in p.parts:
        if part.startswith("run_id="):
            return part[len("run_id="):]
    return None


def find_task_log(base, dag_id: str, task_id: str, run_id: Optional[str] = None,
                  try_number: Optional[int] = None) -> Path:
    """Find a task's log file. Supports the Airflow 2.3+/3 layout
    (dag_id=X/run_id=Y/task_id=Z/attempt=N.log, also with map_index=) and the older
    X/Z/<date>/N.log layout. Without run_id, the newest run is used."""
    base = Path(base).expanduser()
    if not base.is_dir():
        raise AirflowError(f"Log folder not found: {base}")
    run_glob = f"run_id={run_id}" if run_id else "run_id=*"
    cands = list(base.glob(f"dag_id={dag_id}/{run_glob}/task_id={task_id}/attempt=*.log"))
    cands += list(base.glob(f"dag_id={dag_id}/{run_glob}/task_id={task_id}/map_index=*/attempt=*.log"))
    if not cands:
        old = base / dag_id / task_id
        if old.is_dir():
            cands = list(old.glob("*/*.log"))
            if run_id:
                cands = [c for c in cands if run_id in c.parent.name]
    if try_number:
        cands = [c for c in cands if _attempt(c) == try_number]
    if not cands:
        what = f"dag '{dag_id}', task '{task_id}'" + (f", run '{run_id}'" if run_id else "")
        raise AirflowError(f"No log file found for {what} under {base}")
    # newest run first, then highest attempt
    cands.sort(key=lambda c: (c.stat().st_mtime, _attempt(c)), reverse=True)
    return cands[0]


def from_log_folder(base, dag_id, task_id, run_id=None, try_number=None) -> Failure:
    p = find_task_log(base, dag_id, task_id, run_id, try_number)
    return Failure(source="airflow", log=flatten(read_text(p)), dag_id=dag_id, task_id=task_id,
                   run_id=run_id or _run_of(p), try_number=try_number or _attempt(p) or None,
                   log_path=str(p))


# ----------------------------------------------------------------- REST API

class AirflowAPI:
    """Small read-only client. Works with Airflow 2 (/api/v1, basic auth or token) and
    Airflow 3 (/api/v2, JWT from /auth/token or a given token)."""

    def __init__(self, url: str, user: Optional[str] = None, password: Optional[str] = None,
                 token: Optional[str] = None, timeout: float = 30):
        self.url = url.rstrip("/")
        self.user, self.password, self.token = user, password, token
        host = urllib.parse.urlparse(self.url).hostname or ""
        self.insecure = (self.url.startswith("http://") and (user or token)
                         and host not in ("localhost", "127.0.0.1", "::1"))
        if self.insecure:
            import sys
            print(f"pipehawk: warning: {self.url} is plain http, so your Airflow login is sent "
                  "unencrypted. Use https:// if Airflow is on another machine.", file=sys.stderr)
        self.timeout = timeout
        self.api = None          # "/api/v2" or "/api/v1", found on first call

    # -- plumbing
    def _request(self, path: str, accept="application/json", data=None, auth=True):
        req = urllib.request.Request(self.url + path, data=data, method="POST" if data else "GET")
        req.add_header("Accept", accept)
        if data:
            req.add_header("Content-Type", "application/json")
        if auth:
            if self.token:
                req.add_header("Authorization", f"Bearer {self.token}")
            elif self.user is not None and self.api != "/api/v2":
                cred = base64.b64encode(f"{self.user}:{self.password or ''}".encode()).decode()
                req.add_header("Authorization", f"Basic {cred}")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.headers.get("Content-Type", ""), r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:300]
            raise AirflowError(f"Airflow API {e.code} on {path}: {body}") from None
        except urllib.error.URLError as e:
            raise AirflowError(f"Cannot reach Airflow at {self.url}: {e.reason}") from None

    def _detect(self):
        if self.api:
            return
        for api in ("/api/v2", "/api/v1"):
            try:
                self._request(f"{api}/version", auth=False)
                self.api = api
                break
            except AirflowError:
                continue
        if not self.api:
            raise AirflowError(f"No Airflow API found at {self.url} (tried /api/v2 and /api/v1).")
        if self.api == "/api/v2" and not self.token and self.user is not None:
            body = json.dumps({"username": self.user, "password": self.password or ""}).encode()
            try:
                _, text = self._request("/auth/token", data=body, auth=False)
            except AirflowError as e:
                if " 401 " in str(e) or " 403 " in str(e):
                    raise AirflowError("Airflow login failed: check PIPEHAWK_AIRFLOW_USER and "
                                       "PIPEHAWK_AIRFLOW_PASSWORD.") from None
                raise
            try:
                self.token = json.loads(text)["access_token"]
            except (ValueError, KeyError):
                raise AirflowError("Airflow 3 login did not return a token. Check user/password, "
                                   "or pass a token with PIPEHAWK_AIRFLOW_TOKEN.") from None

    def get_json(self, path: str) -> dict:
        self._detect()
        _, text = self._request(self.api + path)
        try:
            return json.loads(text)
        except ValueError:
            raise AirflowError(f"Airflow returned non-JSON for {path}") from None

    # -- what PipeHawk needs
    def latest_failed_run(self, dag_id: str) -> str:
        q = urllib.parse.urlencode({"state": "failed", "order_by": "-start_date", "limit": 1})
        runs = self.get_json(f"/dags/{_q(dag_id)}/dagRuns?{q}").get("dag_runs", [])
        if not runs:
            raise AirflowError(f"DAG '{dag_id}' has no failed runs.")
        return runs[0]["dag_run_id"]

    def _pages(self, path: str, key: str, params: dict, limit: int = 100, most: int = 100_000):
        """Every item of a list endpoint, a page at a time (Airflow returns at most 100 a page)."""
        offset, got = 0, 0
        while got < most:
            q = urllib.parse.urlencode(dict(params, limit=limit, offset=offset))
            page = self.get_json(f"{path}?{q}")
            items = page.get(key, [])
            for it in items:
                yield it
                got += 1
                if got >= most:
                    return
            total = page.get("total_entries")
            offset += len(items)
            if not items or len(items) < limit or (isinstance(total, int) and offset >= total):
                return

    def failed_tasks(self, dag_id: str, run_id: str) -> list:
        tis = self._pages(f"/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}/taskInstances", "task_instances",
                          {"state": "failed"})
        return [t for t in tis if t.get("state") == "failed"]

    def failed_runs(self, since: str, dag_id: Optional[str] = None, most: int = 1000) -> list:
        """(dag_id, run_id) of failed runs that started at or after `since` (ISO time), newest
        first; every DAG when dag_id is None."""
        path = f"/dags/{_q(dag_id) if dag_id else '~'}/dagRuns"
        runs = self._pages(path, "dag_runs", {"state": "failed", "start_date_gte": since,
                                              "order_by": "-start_date"}, most=most)
        return [(r.get("dag_id") or dag_id, r["dag_run_id"]) for r in runs if r.get("state", "failed") == "failed"]

    def failures_since(self, since: str, dag_id: Optional[str] = None, most: int = 200) -> list:
        """Every failed task in every failed run since `since` (at most `most` tasks)."""
        out, graphs = [], {}
        for dag, run in self.failed_runs(since, dag_id):
            if len(out) >= most:
                break
            for ti in self.failed_tasks(dag, run):
                if len(out) >= most:
                    break
                tn = int(ti.get("try_number") or 1)
                try:
                    log = self.task_log(dag, run, ti["task_id"], tn, ti.get("map_index", -1))
                except AirflowError as e:
                    log = f"(PipeHawk could not read this task's log: {e})"
                f = Failure(source="airflow", log=log, dag_id=dag, task_id=ti["task_id"], run_id=run,
                            try_number=tn, log_path=f"{self.url} (API)")
                if dag not in graphs:
                    graphs[dag] = self.downstream_map(dag)
                if graphs[dag]:
                    f.extra["downstream"] = descendants(graphs[dag], ti["task_id"])
                out.append(f)
        return out

    def task_log(self, dag_id, run_id, task_id, try_number, map_index: int = -1) -> str:
        q = {"full_content": "true"}
        if map_index is not None and map_index >= 0:
            q["map_index"] = map_index
        path = (f"/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}/taskInstances/{_q(task_id)}"
                f"/logs/{int(try_number)}?{urllib.parse.urlencode(q)}")
        self._detect()
        accept = "application/json" if self.api == "/api/v2" else "text/plain"
        ctype, text = self._request(self.api + path, accept=accept)
        if "json" in ctype or text.lstrip().startswith("{"):
            try:
                content = json.loads(text).get("content", "")
            except ValueError:
                return text
            if isinstance(content, list):     # Airflow 3 structured logs
                lines = []
                for item in content:
                    lines.extend(_item_lines(item))
                return "\n".join(lines)
            return flatten(str(content))
        return flatten(text)

    def downstream_map(self, dag_id: str) -> dict:
        """task_id -> list of direct downstream task ids (empty dict if the API refuses)."""
        try:
            tasks = self.get_json(f"/dags/{_q(dag_id)}/tasks").get("tasks", [])
        except AirflowError:
            return {}
        return {t.get("task_id"): list(t.get("downstream_task_ids") or []) for t in tasks}

    def failures(self, dag_id: str, run_id: Optional[str] = None, task_id: Optional[str] = None,
                 try_number: Optional[int] = None) -> list:
        run_id = run_id or self.latest_failed_run(dag_id)
        if task_id:
            tis = [{"task_id": task_id, "try_number": try_number, "map_index": -1}]
            if not try_number:
                ti = self.get_json(f"/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}/taskInstances/{_q(task_id)}")
                tis[0]["try_number"] = ti.get("try_number") or 1
        else:
            tis = self.failed_tasks(dag_id, run_id)
            if not tis:
                raise AirflowError(f"Run '{run_id}' of DAG '{dag_id}' has no failed tasks.")
        graph = self.downstream_map(dag_id)
        out = []
        for ti in tis:
            tn = int(try_number or ti.get("try_number") or 1)
            log = self.task_log(dag_id, run_id, ti["task_id"], tn, ti.get("map_index", -1))
            f = Failure(source="airflow", log=log, dag_id=dag_id, task_id=ti["task_id"],
                        run_id=run_id, try_number=tn, log_path=f"{self.url} (API)")
            if graph:
                f.extra["downstream"] = descendants(graph, ti["task_id"])
            out.append(f)
        return out


def descendants(graph: dict, start: str) -> list:
    """Every task that runs after `start` in the DAG (breadth first, no duplicates)."""
    seen, queue = [], list(graph.get(start, []))
    while queue:
        t = queue.pop(0)
        if t in seen or t == start:
            continue
        seen.append(t)
        queue.extend(graph.get(t, []))
    return seen


def _q(s: str) -> str:
    return urllib.parse.quote(str(s), safe="")


# ----------------------------------------------------------------- on_failure_callback

def from_context(context: dict) -> Failure:
    """Build a Failure from the context dict Airflow passes to on_failure_callback."""
    ti = context.get("ti") or context.get("task_instance")
    dag_id = getattr(ti, "dag_id", None) or getattr(context.get("dag"), "dag_id", None)
    task_id = getattr(ti, "task_id", None)
    run_id = getattr(ti, "run_id", None) or getattr(context.get("dag_run"), "run_id", None)
    try_number = getattr(ti, "try_number", None)
    parts = []
    exc = context.get("exception")
    if exc is not None:
        if isinstance(exc, BaseException):
            parts.append("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
        else:
            parts.append(str(exc))
    log_path = None
    try:      # also read the task's own log file when it is on this machine
        from airflow.configuration import conf  # type: ignore
        base = conf.get("logging", "base_log_folder")
        p = find_task_log(base, dag_id, task_id, run_id)
        parts.insert(0, flatten(read_text(p)))
        log_path = str(p)
    except Exception:
        pass
    f = Failure(source="airflow", log="\n".join(parts), dag_id=dag_id, task_id=task_id,
                run_id=run_id, try_number=int(try_number) if try_number else None,
                log_path=log_path)
    try:      # downstream tasks, straight from the DAG object
        task = getattr(ti, "task", None)
        if task is not None:
            f.extra["downstream"] = sorted(t.task_id for t in task.get_flat_relatives(upstream=False))
    except Exception:
        pass
    return f
