import json
import os
import shutil
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

import pipehawk
from pipehawk import cli, hooks
from pipehawk.classify import diagnose
from pipehawk.collect import airflow as af
from pipehawk.collect import dbt as dbtc
from pipehawk.collect import from_file
from pipehawk.models import Failure

S = Path(__file__).parent / "samples"


@pytest.fixture(autouse=True)
def iso_home(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPEHAWK_HOME", str(tmp_path / "home"))
    yield


def pid(name):
    d = diagnose(from_file(S / name))
    return d, (d.primary.pattern.id if d.primary else None)


@pytest.mark.parametrize("name,expected", [
    ("airflow_pg_auth.log", "auth_failed"),
    ("airflow_module.log", "python_module_missing"),
    ("airflow_conn_missing.log", "airflow_conn_missing"),
    ("spark_oom.log", "out_of_memory"),
    ("snowflake_column.log", "column_missing"),
    ("unknown.log", "generic_exception"),
])
def test_samples(name, expected):
    d, p = pid(name)
    assert p == expected


def test_template_values_filled():
    d, _ = pid("airflow_pg_auth.log")
    assert "etl_user" in d.cause
    d, _ = pid("airflow_conn_missing.log")
    assert "snowflake_prod" in d.cause and "snowflake_prod" in " ".join(d.fix)
    d, _ = pid("airflow_module.log")
    assert "paramiko" in d.cause


def test_benign_log_has_no_error():
    d, p = pid("benign.log")
    assert p is None and d.title.startswith("No error") and not d.known


def test_timeout_words_in_config_are_not_errors():
    d = pipehawk.explain_text("INFO - execution_timeout=0:30:00, dagrun_timeout=None\nINFO - done")
    assert d.primary is None


@pytest.mark.parametrize("line,expected", [
    ('ERROR - relation "public.payments" does not exist', "table_missing"),
    ("snowflake ... Object 'DB.SCH.T' does not exist or not authorized.", "table_missing"),
    ("botocore.exceptions.ClientError: An error occurred (ExpiredToken)", "auth_failed"),
    ("ERROR: permission denied for table orders", "permission_denied"),
    ('duplicate key value violates unique constraint "orders_pkey"', "duplicate_key"),
    ("Catalog Error: Table with name payments does not exist!", "table_missing"),
    ('Binder Error: Referenced column "discount" not found in FROM clause!', "column_missing"),
    ("line 1:15: Table 'hive.sales.orders' does not exist", "table_missing"),
    ("line 1:8: Column 'discount' cannot be resolved", "column_missing"),
    ("OSError: [Errno 28] No space left on device", "disk_full"),
    ("airflow.exceptions.AirflowSensorTimeout: Sensor has timed out", "sensor_timeout"),
    ("airflow.exceptions.AirflowTaskTimeout: Timeout, PID: 123", "task_timeout"),
    ('psycopg2.OperationalError: could not translate host name "db.x" to address', "dns_failed"),
    ("requests.exceptions.HTTPError: 429 Client Error: Too Many Requests", "rate_limited"),
    ("ERROR: deadlock detected", "deadlock"),
    ("FileNotFoundError: [Errno 2] No such file or directory: '/data/in/2026-12-10.csv'", "file_missing"),
    ("State of this instance has been externally set to failed. Terminating instance.", "killed_externally"),
    ("KeyError: 'Variable api_key does not exist'", "airflow_variable_missing"),
    ('invalid input syntax for type integer: "abc"', "type_mismatch"),
    ('syntax error at or near "FROM"', "sql_syntax"),
    ("ConnectionRefusedError: [Errno 111] Connection refused", "connection_refused"),
])
def test_one_liners(line, expected):
    d = pipehawk.explain_text(line)
    assert d.primary and d.primary.pattern.id == expected, (line, d.primary and d.primary.pattern.id)


def test_dbt_failures():
    fails, info = dbtc.failures(S / "dbt_project")
    by = {f.node: f for f in fails}
    assert set(by) == {"model.shop.orders", "test.shop.not_null_stg_orders_customer_id.5f2a1c9e"}
    assert info["skipped"] == ["model.shop.revenue", "model.shop.customer_ltv"]
    d = diagnose(by["model.shop.orders"])
    assert d.primary.pattern.id == "table_missing" and "raw.shop.payments" in d.cause
    t = diagnose(by["test.shop.not_null_stg_orders_customer_id.5f2a1c9e"])
    assert t.primary.pattern.id == "dbt_test_failed"
    assert "not_null_stg_orders_customer_id" in t.cause and "3 bad" in t.cause


def test_dbt_accepts_project_target_or_file():
    for p in (S / "dbt_project", S / "dbt_project" / "target",
              S / "dbt_project" / "target" / "run_results.json"):
        assert len(dbtc.failures(p)[0]) == 2


def test_dbt_patterns_do_not_fire_on_airflow():
    d = pipehawk.explain_text("Got 3 results, configured to fail if != 0", source="airflow")
    assert not d.primary or d.primary.pattern.id != "dbt_test_failed"


def make_logs(tmp_path):
    base = tmp_path / "logs"
    old = base / "dag_id=daily_sales/run_id=scheduled__2026-12-08T02:00:00+00:00/task_id=load_orders"
    new = base / "dag_id=daily_sales/run_id=scheduled__2026-12-09T02:00:00+00:00/task_id=load_orders"
    old.mkdir(parents=True)
    new.mkdir(parents=True)
    (old / "attempt=1.log").write_text("INFO - ok\n")
    (new / "attempt=1.log").write_text("INFO - start\nERROR - Connection refused\n")
    shutil.copy(S / "airflow_pg_auth.log", new / "attempt=2.log")
    os.utime(old / "attempt=1.log", (1, 1))
    return base


@pytest.mark.skipif(os.name == "nt", reason="Airflow names these folders with colons, which Windows doesn't allow")
def test_airflow_log_folder_picks_newest_run_and_attempt(tmp_path):
    base = make_logs(tmp_path)
    f = af.from_log_folder(base, "daily_sales", "load_orders")
    assert f.run_id.startswith("scheduled__2026-12-09") and f.try_number == 2
    assert diagnose(f).primary.pattern.id == "auth_failed"
    f1 = af.from_log_folder(base, "daily_sales", "load_orders", try_number=1)
    assert f1.try_number == 1 and diagnose(f1).primary.pattern.id == "connection_refused"


def test_airflow3_structured_log_file():
    f = af.from_log_folder  # noqa
    d = diagnose(Failure(source="airflow", log=af.flatten((S / "airflow3_structured.log").read_text())))
    assert d.primary.pattern.id == "airflow_conn_missing"
    assert d.primary.line.startswith("AirflowNotFoundException: The conn_id `snowflake_prod`")


@pytest.mark.skipif(os.name == "nt", reason="Airflow names these folders with colons, which Windows doesn't allow")
def test_airflow_log_folder_missing(tmp_path):
    with pytest.raises(af.AirflowError):
        af.from_log_folder(make_logs(tmp_path), "daily_sales", "nope")


# --------------------------------------------------------------- fake Airflow REST API

PG_LOG = (S / "airflow_pg_auth.log").read_text()


def fake_airflow(version):
    seen = {"auth": []}

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype="application/json"):
            data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            n = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(n))
            if version == "v2" and self.path == "/auth/token" and body["password"] == "pw":
                return self._send(201, {"access_token": "JWT123"})
            self._send(401, {"detail": "bad login"})

        def do_GET(self):
            api = f"/api/{version}"
            if self.path == f"{api}/version":
                return self._send(200, {"version": "3.1.0" if version == "v2" else "2.10.4"})
            if not self.path.startswith(api):
                return self._send(404, {"detail": "not found"})
            auth = self.headers.get("Authorization", "")
            seen["auth"].append(auth)
            ok = auth == ("Bearer JWT123" if version == "v2" else "Basic dTpwdw==")
            if not ok:
                return self._send(401, {"detail": "unauthorized"})
            p = self.path[len(api):]
            if p.startswith("/dags/daily_sales/dagRuns?"):
                assert "state=failed" in p
                return self._send(200, {"dag_runs": [{"dag_run_id": "scheduled__2026-12-09T02:00:00+00:00"}]})
            if p.startswith("/dags/daily_sales/dagRuns/scheduled__2026-12-09T02%3A00%3A00%2B00%3A00/taskInstances?"):
                return self._send(200, {"task_instances": [
                    {"task_id": "load_orders", "state": "failed", "try_number": 2, "map_index": -1},
                    {"task_id": "extract", "state": "success", "try_number": 1}]})
            if "/taskInstances/load_orders/logs/2" in p:
                if version == "v2" and "json" not in self.headers.get("Accept", ""):
                    return self._send(406, {"detail": "Only application/json or application/x-ndjson is supported"})
                if version == "v1":
                    return self._send(200, PG_LOG, "text/plain")
                content = [{"level": "info", "event": "Starting attempt 2 of 3"},
                           {"level": "error", "event": "Task failed with exception",
                            "error_detail": [{"exc_type": "OperationalError", "exc_value":
                                              'FATAL:  password authentication failed for user "etl_user"'}]}]
                return self._send(200, {"content": content})
            self._send(404, {"detail": "no route " + p})

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, seen


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_airflow_api(version):
    srv, seen = fake_airflow(version)
    try:
        api = af.AirflowAPI(f"http://127.0.0.1:{srv.server_port}", user="u", password="pw")
        fails = api.failures("daily_sales")
        assert len(fails) == 1 and fails[0].task_id == "load_orders" and fails[0].try_number == 2
        d = diagnose(fails[0])
        assert d.primary.pattern.id == "auth_failed" and "etl_user" in d.cause
        assert api.api == f"/api/{version}"
    finally:
        srv.shutdown()


def test_airflow_api_bad_login():
    srv, _ = fake_airflow("v2")
    try:
        api = af.AirflowAPI(f"http://127.0.0.1:{srv.server_port}", user="u", password="wrong")
        with pytest.raises(af.AirflowError, match="login failed"):
            api.failures("daily_sales")
    finally:
        srv.shutdown()


def test_airflow_api_unreachable():
    with pytest.raises(af.AirflowError):
        af.AirflowAPI("http://127.0.0.1:9", timeout=2).failures("x")


# --------------------------------------------------------------- callback

class TI:
    dag_id, task_id, run_id, try_number = "vendor_sync", "fetch_prices", "manual__1", 1


def test_on_failure_callback_logs_explanation(caplog):
    try:
        raise ModuleNotFoundError("No module named 'paramiko'")
    except ModuleNotFoundError as e:
        exc = e
    sent = []
    hooks.add_notifier(lambda ds: sent.extend(ds))
    try:
        with caplog.at_level("ERROR", logger="pipehawk"):
            pipehawk.on_failure({"ti": TI(), "exception": exc})
    finally:
        hooks._notifiers.clear()
    assert "Python package is not installed" in caplog.text and "paramiko" in caplog.text
    assert len(sent) == 1 and sent[0].failure.task_id == "fetch_prices"


def test_on_failure_without_error_text_says_so(caplog):
    sent = []
    hooks.add_notifier(lambda ds: sent.extend(ds))
    try:
        with caplog.at_level("WARNING", logger="pipehawk"):
            pipehawk.on_failure({"ti": TI()})
    finally:
        hooks._notifiers.clear()
    assert "no error text" in caplog.text and not sent


def test_on_failure_never_raises():
    pipehawk.on_failure({})            # nothing useful in context
    pipehawk.on_failure({"ti": object(), "exception": "boom"})


def test_broken_notifier_does_not_break(capsys):
    def bad(ds):
        raise RuntimeError("webhook down")
    hooks.add_notifier(bad)
    try:
        assert hooks.notify([pipehawk.explain_text("x")]) == [("bad", "webhook down")]
    finally:
        hooks._notifiers.clear()


# --------------------------------------------------------------- custom patterns + CLI

def test_custom_pattern_wins(tmp_path):
    home = Path(os.environ["PIPEHAWK_HOME"])
    home.mkdir(parents=True, exist_ok=True)
    (home / "patterns.json").write_text(json.dumps([{
        "id": "vendor_late", "category": "upstream", "title": "Vendor feed not delivered",
        "regexes": [r"NoSuchKey.*vendor/(?P<day>\d{8})"],
        "cause": "The vendor file for {day} has not arrived.", "fix": ["Re-run after it lands"]}]))
    d = pipehawk.explain_text("botocore NoSuchKey: s3://bucket/vendor/20261210/prices.csv")
    assert d.primary.pattern.id == "vendor_late" and "20261210" in d.cause


def test_bad_custom_patterns_ignored():
    home = Path(os.environ["PIPEHAWK_HOME"])
    home.mkdir(parents=True, exist_ok=True)
    (home / "patterns.json").write_text("not json")
    assert pipehawk.explain_text("ModuleNotFoundError: No module named 'x'").primary


def test_cli_text_and_exit_codes(capsys):
    assert cli.main(["explain", str(S / "airflow_module.log")]) == 0
    assert "paramiko" in capsys.readouterr().out
    assert cli.main(["explain", str(S / "unknown.log")]) == 1


def test_cli_json(capsys):
    assert cli.main(["explain", "--dbt", str(S / "dbt_project"), "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert {f["pattern"] for f in data["failures"]} == {"table_missing", "dbt_test_failed"}
    assert data["run"]["skipped"]


@pytest.mark.skipif(os.name == "nt", reason="Airflow names these folders with colons, which Windows doesn't allow")
def test_cli_airflow_logs(tmp_path, capsys):
    base = make_logs(tmp_path)
    assert cli.main(["explain", "--airflow-logs", str(base), "--dag", "daily_sales",
                     "--task", "load_orders"]) == 0
    out = capsys.readouterr().out
    assert "load_orders" in out and "etl_user" in out


def test_cli_errors():
    with pytest.raises(SystemExit):
        cli.main(["explain", "no_such_file.log"])
    with pytest.raises(SystemExit):
        cli.main(["explain", "--airflow-logs", "x"])
    with pytest.raises(SystemExit):
        cli.main(["explain"])


def test_cli_patterns(capsys):
    assert cli.main(["patterns"]) == 0
    assert "auth_failed" in capsys.readouterr().out


# ---------------------------------------------------------------- 0.1.1


def test_plain_logs_are_named_after_their_file():
    assert from_file(S / "airflow_pg_auth.log").name == "airflow_pg_auth.log"
    assert Failure(source="file", log="x", log_path="C:\\logs\\job7.log").name == "job7.log"
    assert Failure(source="file", log="x", log_path="stdin").name == "stdin"
    assert Failure(source="file", log="x").name == "log"
    f = Failure(source="file", log="x", log_path="a.log", label="nightly_export")
    assert f.name == "nightly_export"
    # tasks and dbt nodes keep their own names
    assert Failure(source="airflow", task_id="load", log_path="x/attempt=1.log").name == "load"


def test_name_option_labels_plain_logs(capsys):
    cli.main(["explain", str(S / "airflow_pg_auth.log"), "--name", "nightly_export", "--json"])
    out = json.loads(capsys.readouterr().out)
    assert out["failures"][0]["name"] == "nightly_export"


def test_on_success_tells_resolvers(monkeypatch):
    seen = []
    monkeypatch.setattr(hooks, "_resolvers", [lambda oks: seen.extend(oks)])
    monkeypatch.setattr(hooks, "_loaded", True)

    class TI:
        dag_id, task_id, run_id, try_number = "sales", "load", "manual__1", 2

    pipehawk.on_success({"task_instance": TI()})
    assert len(seen) == 1 and seen[0].task_id == "load" and seen[0].status == "success"
    pipehawk.on_success({})                       # nothing to report, and never raises
    assert len(seen) == 1


def test_resolver_errors_are_reported_not_raised(monkeypatch):
    def broken(oks):
        raise ValueError("db locked")
    monkeypatch.setattr(hooks, "_resolvers", [broken])
    monkeypatch.setattr(hooks, "_loaded", True)
    assert hooks.resolve([Failure(source="dbt", node="model.a.b", status="success")]) == [("broken", "db locked")]
    assert hooks.resolve([]) == []


def test_dbt_passes_reach_resolvers(monkeypatch, capsys):
    seen = []
    monkeypatch.setattr(hooks, "_resolvers", [lambda oks: seen.extend(oks)])
    monkeypatch.setattr(hooks, "_loaded", True)
    fails, info = dbtc.failures(S / "dbt_project")
    assert info["passed"]
    cli.main(["explain", "--dbt", str(S / "dbt_project")])
    assert {f.node for f in seen} == set(info["passed"])
    assert all(f.status == "success" and f.source == "dbt" for f in seen)


# ---------------------------------------------------------------- 0.1.2: dbt inside Airflow


def test_dbt_test_failure_inside_airflow_log():
    f = Failure(source="airflow", dag_id="dbt_daily", task_id="dbt_test",
                log=(S / "airflow_dbt_test_fail.log").read_text())
    d = diagnose(f)
    assert d.title == "dbt test failed" and d.confidence == "high"
    assert "not_null_stg_orders_customer_id" in d.cause and "12 bad row" in d.cause
    assert f.name == "dbt_test"                      # history still files it under the Airflow task


def test_dbt_model_error_inside_airflow_log():
    d = diagnose(Failure(source="airflow", dag_id="dbt_daily", task_id="dbt_run",
                         log=(S / "airflow_dbt_model_error.log").read_text()))
    assert d.title.startswith("Column does not exist") and "CUSTOMER_IDD" in d.cause
    assert "dbt compilation error" not in [m.pattern.title for m in d.others]   # Snowflake's "SQL compilation error"


def test_dbt_only_patterns_stay_off_for_plain_airflow_logs():
    d = diagnose(Failure(source="airflow", log="ERROR - Got 3 results, configured to fail if != 0"))
    assert d.title != "dbt test failed"
