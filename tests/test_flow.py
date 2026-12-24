"""`pipehawk flow` against files that real dbt 1.12 wrote and answers that a real Airflow 3.1 gave (tests/samples/flow)."""
import copy
import json
from pathlib import Path

import pytest
from pipehawk import cli
from pipehawk.flow import DRAW, airflow_flow, airflow_flow_from, dbt_flow, to_html, to_json, to_svg, to_text
from pipehawk.ranking import ArtifactError

S = Path(__file__).parent / "samples" / "flow"


def read(name):
    return json.loads((S / f"{name}.json").read_text())


def dbt(name, results=True, **k):
    return dbt_flow(read(name + "_manifest"), read(name + "_results") if results else None, **k)


def air(name, **k):
    d = read(name)
    return airflow_flow(name, d["tasks"], d["instances"], d["run"], **k)


def item(r, name):
    return next(x for x in r.items if x.name == name)


def everything(r):
    page = to_html(r)
    assert page.count('class="bx k') == len(r.items) and to_text(r) and json.loads(to_json(r))["items"]
    assert [x.n for x in r.items] == list(range(1, len(r.items) + 1)) and all(p < x.n for x in r.items for p in x.parents)
    return page


def test_a_good_dbt_run():
    r = dbt("ok")
    everything(r)
    assert r.headline.startswith("This run built all 5 models from 2 source tables in 1.7 s. All 6 checks passed.")
    assert [r.items[i - 1].name for i in r.slowest_chain] == ["countries", "fct_orders", "daily_sales"]
    x = item(r, "fct_orders")
    assert "joins them" in x.text and "only new rows" in x.text and x.result == "1,600,000 rows written, 2 checks passed"
    assert [f.level for f in r.findings] == ["low"]


def test_a_failed_check_explains_what_it_stopped():
    r = dbt("testfail")
    everything(r)
    f = r.findings[0]
    assert (f.level, f.title) == ("high", "stg_customers: customer_id has duplicates (3 rows)")
    assert "3 later steps didn't run: fct_orders, daily_sales and top_customers" in f.why
    assert "1 check failed, so 3 later steps didn't run" in r.headline
    assert item(r, "sales_dashboard").result.startswith("May show old data")


def test_a_failed_model_uses_the_known_cause():
    r = dbt("err")
    everything(r)
    assert "order_status" in r.findings[0].why and item(r, "fct_orders").status == "failed" and item(r, "daily_sales").status == "not run"


def test_a_project_that_has_not_run_shows_its_design():
    r = dbt("ok", results=False)
    everything(r)
    assert "turns 2 source tables into 5 models" in r.headline and "no run results yet" in r.notes[0] and r.seconds == -1


def test_part_of_a_project():
    res = read("ok_results")
    res["results"] = [x for x in res["results"] if x["unique_id"] == "model.shop.daily_sales"]
    r = dbt_flow(read("ok_manifest"), res)
    assert "This run only reads it" in item(r, "fct_orders").text and len(r.items) == 3


def test_personal_data_and_html():
    m, res = read("err_manifest"), read("err_results")
    m["nodes"]["model.shop.fct_orders"]["description"] = "ask bob@example.com <script>x</script>"
    next(x for x in res["results"] if x["status"] == "error")["message"] = "weird thing happened to amy@example.com password=hunter2secret"
    r = dbt_flow(m, res)
    page = everything(r)
    assert "@example.com" not in page + to_text(r) and "hunter2secret" not in page and "<script>" not in page
    assert "bob@example.com" in to_text(dbt_flow(m, res, mask=False)) and "hunter2secret" not in to_text(dbt_flow(m, res, mask=False))


def test_odd_files():
    for man, res in (({}, None), ({"nodes": []}, None), ({"nodes": {}}, None), (read("ok_manifest"), {"results": 5}), (read("ok_manifest"), {"results": [{"unique_id": "model.other.x", "status": "success"}]})):
        with pytest.raises(ArtifactError):
            dbt_flow(man, res)
    m = {"nodes": {"model.p.a": {"resource_type": "model", "depends_on": {"nodes": ["model.p.b", 7]}, "config": None}, "model.p.b": {"resource_type": "model", "name": None, "depends_on": {"nodes": ["model.p.a"]}},
                   "model.p.c": 3, "test.p.t": {"resource_type": "test", "depends_on": None}}}
    r = dbt_flow(m, {"results": [{"unique_id": "model.p.a", "status": "success", "execution_time": "soon", "adapter_response": []}, {"unique_id": "model.p.b", "status": "new-status"}, None]})
    everything(r)
    assert "circle" in r.notes[0]


def test_a_large_project_draws_the_part_that_matters():
    n = 3000
    nodes = {f"model.p.m{i}": {"resource_type": "model", "name": f"m{i}", "config": {"materialized": "table"}, "depends_on": {"nodes": [f"model.p.m{j}" for j in {i // 2, i // 3} if j < i]}} for i in range(n)}
    res = {"results": [{"unique_id": k, "status": "error" if k.endswith(".m2999") else "success", "execution_time": 1.0, "message": "x"} for k in nodes]}
    r = dbt_flow({"nodes": nodes}, res)
    svg = to_svg(r)
    assert svg.count('class="bx') == DRAW and "m2999" in svg
    assert len(to_text(r).splitlines()) < 700


def test_a_good_airflow_run():
    r = air("daily_sales")
    everything(r)
    assert "finished 9 of 10 tasks" in r.headline and "1 task was skipped on purpose" in r.headline
    assert item(r, "dbt_build").text == "Runs dbt build for the shop project." and item(r, "is_month_end").text.startswith("Decides")
    assert "3 copies ran" in item(r, "region").result
    assert [f.id for f in r.findings] == ["retries"]


def test_a_failed_airflow_run():
    r = air("daily_sales_broken", logs={"load_customers": 'psycopg2.OperationalError: FATAL: password authentication failed for user "etl_user"'})
    everything(r)
    assert r.findings[0].title == "load_customers failed" and "rejected the login" in r.findings[0].why and "6 later steps didn't run" in r.findings[0].why
    assert "couldn't read this task's log" in air("daily_sales_broken").findings[0].why


def test_a_task_that_waited_for_a_worker():
    d = copy.deepcopy(read("daily_sales"))
    ti = next(t for t in d["instances"] if t["task_id"] == "load_orders")
    ti["scheduled_when"] = "2026-12-24T14:05:00Z"
    r = airflow_flow("d", d["tasks"], d["instances"], d["run"])
    assert "waiting" in [f.id for f in r.findings]


def test_airflow_over_the_api_reads_only(monkeypatch):
    d, calls = read("daily_sales_broken"), []

    class Api:
        def get_json(self, path):
            calls.append(path)
            if path.endswith("/tasks"):
                return {"tasks": d["tasks"]}
            return {"dag_runs": [d["run"]]} if "dagRuns?" in path else d["run"]

        def _pages(self, path, key, params):
            return iter(d["instances"])

        def task_log(self, *a):
            return "ModuleNotFoundError: No module named 'pandas'"
    r = airflow_flow_from(Api(), "daily_sales_broken")
    assert "pandas" in r.findings[0].why and r.name.startswith("daily_sales_broken, manual__")


def test_command_line(tmp_path, monkeypatch, capsys):
    target = tmp_path / "target"
    target.mkdir()
    monkeypatch.chdir(tmp_path)
    (target / "manifest.json").write_text(json.dumps(read("testfail_manifest")))
    assert cli.main(["flow"]) == 0                                            # before the first run
    assert "design only" in capsys.readouterr().out
    (target / "run_results.json").write_text(json.dumps(read("testfail_results")))
    assert cli.main(["flow", "--fail-on-problem"]) == 1 and (tmp_path / "pipehawk-flow" / "flow.html").exists()
    capsys.readouterr()
    assert cli.main(["flow", "--dbt", str(target), "--json", "--out", ""]) == 0
    assert json.loads(capsys.readouterr().out)["findings"][0]["level"] == "high"
    for args, says in ((["flow", "--dbt", str(tmp_path / "x")], "manifest.json"), (["flow", "--airflow-url", "http://x"], "--dag")):
        with pytest.raises(SystemExit) as e:
            cli.main(args)
        assert says in str(e.value)
