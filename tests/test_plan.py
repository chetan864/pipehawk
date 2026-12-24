"""`pipehawk plan` against plans that real Spark 3.5 and 4.x printed (tests/samples/plans)."""
import gzip
import json
from pathlib import Path

import pytest
from pipehawk import cli, explain_plan
from pipehawk.planparse import PlanError, event_log, parse
from pipehawk.sparkplan import to_html, to_json, to_text

PLANS = Path(__file__).parent / "samples" / "plans"
ALL = sorted(p.stem for p in PLANS.glob("*.txt"))


def plan(name):
    return explain_plan((PLANS / f"{name}.txt").read_text())


def ids(name):
    return [f.id for f in plan(name).findings]


@pytest.mark.parametrize("name", ALL)
def test_every_plan_is_explained_in_order(name):
    r = plan(name)
    assert [s.n for s in r.steps] == list(range(1, len(r.steps) + 1))
    assert all(i < s.n for s in r.steps for i in s.inputs)                 # the data comes before the step that uses it
    assert all(s.stage >= max((r.steps[i - 1].stage for i in s.inputs), default=1) for s in r.steps)
    assert not [s.op for s in r.steps if s.kind == "other"]                 # every operator has a plain description
    assert "#" not in "".join(s.text for s in r.steps)                      # Spark's own ids are gone
    page = to_html(r)
    assert page.count('class="bx k') == len(r.steps) and to_text(r) and json.loads(to_json(r))["steps"]


@pytest.mark.parametrize("name,want", [("cross", "every-pair"), ("window1", "one-task-window"), ("udf", "python-udf"), ("castjoin", "key-types"), ("func", "filter-late"),
                                       ("csv", "text-files"), ("selfj", "read-again"), ("distinct2", "many-distinct"), ("smj", "sort-merge"), ("sales", "full-sort"), ("repart", "repartition")])
def test_each_problem_is_found(name, want):
    assert want in ids(name)


@pytest.mark.parametrize("name", ["window2", "take", "union", "explode", "cache"])
def test_healthy_plans_raise_nothing(name):
    assert ids(name) == []
    assert "Nothing stands out" in to_text(plan(name))


def test_simple_formatted_and_final_plans_tell_the_same_story():
    a, b, c = (plan(n) for n in ("sales_simple", "sales", "sales_35_final"))
    assert [s.kind for s in a.steps] == [s.kind for s in b.steps]
    assert (a.headline, a.shuffles) == (b.headline, b.shuffles)
    assert c.ran and not a.ran and c.shuffles == a.shuffles


def test_a_total_over_one_table_is_not_called_a_one_task_window():
    r = plan("subq")
    assert any("single task" in s.text for s in r.steps) and "one-task-window" not in [f.id for f in r.findings]


def test_personal_data_and_secrets_are_hidden():
    text = (PLANS / "pii.txt").read_text()
    assert "@" in text and "@" not in to_text(explain_plan(text))
    assert "@" in to_text(explain_plan(text, mask=False))
    leak = "== Physical Plan ==\nFilter (a#1 = password=hunter2secret)\n+- LocalTableScan [a#1]\n"
    assert "hunter2secret" not in to_text(explain_plan(leak, mask=False))


def test_text_from_the_plan_cannot_become_html():
    r = explain_plan("== Physical Plan ==\nFilter (a#1 = <img src=x onerror=alert(1)>)\n+- LocalTableScan [a#1]\n", name="<script>x</script>")
    assert "<img" not in to_html(r) and "<script>" not in to_html(r)


@pytest.mark.parametrize("bad", ["", "hello", "== Physical Plan ==\n", "ERROR something failed\n" * 50])
def test_text_without_a_plan_gets_a_plain_error(bad):
    with pytest.raises(PlanError):
        explain_plan(bad)


def test_a_huge_plan_is_refused_or_handled_quickly():
    deep = "== Physical Plan ==\n" + "\n".join(" " * max(0, 3 * i - 3) + ("+- " if i else "") + "Filter (a#1 > 1)" for i in range(1200)) + "\n" + " " * 3597 + "+- LocalTableScan [a#1]"
    assert len(explain_plan(deep).steps) == 1201
    with pytest.raises(PlanError):
        explain_plan("== Physical Plan ==\n" + "x" * 6_000_000)


def test_photon_names_mean_the_same():
    r = explain_plan("== Physical Plan ==\nPhotonGroupingAgg(keys=[a#1], functions=[finalmerge_sum(b#2)])\n+- PhotonProject [a#1, b#2]\n   +- PhotonBroadcastHashJoin [a#1], [a#3], Inner, BuildRight, false, true\n"
                     "      :- PhotonScan parquet main.db.t[a#1,b#2] ReadSchema: struct<a:int,b:int>\n      +- PhotonScan parquet main.db.u[a#3] ReadSchema: struct<a:int>\n")
    assert [s.kind for s in r.steps] == ["read", "read", "join", "group"]


def log(tmp_path, small="29.3 KiB", big="8.6 MiB", name="app-1", pack=False):
    P = ("== Physical Plan ==\nAdaptiveSparkPlan isFinalPlan=true\n+- == Final Plan ==\n   SortMergeJoin [k#1], [k#2], Inner\n"
         "   :- Sort [k#1 ASC NULLS FIRST], false, 0\n   :  +- ShuffleQueryStage 0, Statistics(sizeInBytes=%s, rowCount=1.00E+3)\n   :     +- Exchange hashpartitioning(k#1, 8), ENSURE_REQUIREMENTS, [plan_id=1]\n"
         "   :        +- Scan parquet a[k#1] ReadSchema: struct<k:int>\n   +- Sort [k#2 ASC NULLS FIRST], false, 0\n      +- ShuffleQueryStage 1, Statistics(sizeInBytes=%s, rowCount=2.00E+5)\n"
         "         +- Exchange hashpartitioning(k#2, 8), ENSURE_REQUIREMENTS, [plan_id=2]\n            +- Scan parquet b[k#2] ReadSchema: struct<k:int>\n") % (small, big)
    E = "org.apache.spark.sql.execution.ui.SparkListenerSQL"
    ev = [{"Event": E + "ExecutionStart", "executionId": i, "description": d, "physicalPlanDescription": P, "time": 1000} for i, d in ((0, "quick mail bob@example.com"), (1, "slow"))]
    ev += [{"Event": E + "ExecutionEnd", "executionId": i, "time": 1000 + t} for i, t in ((0, 500), (1, 9000))]
    f = tmp_path / (name + (".gz" if pack else ""))
    data = "\n".join(map(json.dumps, ev)) + "\n"
    f.write_bytes(gzip.compress(data.encode()) if pack else data.encode())
    return f


@pytest.mark.parametrize("pack", [False, True])
def test_event_log_uses_real_sizes_and_starts_with_the_slowest(tmp_path, pack):
    q = event_log(str(log(tmp_path, pack=pack)))
    assert [x.id for x in q] == [1, 0]
    r = explain_plan(q[0].text)
    assert r.findings[0].id == "small-side" and "[1,000 rows, 29 KB]" in to_text(r)


def test_two_big_sides_are_left_alone(tmp_path):
    q = event_log(str(log(tmp_path, small="7.5 GiB", big="8.4 GiB")))
    assert not explain_plan(q[0].text).findings


def test_command_line(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert cli.main(["plan", str(PLANS / "cross.txt")]) == 0
    assert "every pair" in capsys.readouterr().out and (tmp_path / "pipehawk-plan" / "plan.html").exists()
    assert cli.main(["plan", str(PLANS / "cross.txt"), "--fail-on", "high", "--out", ""]) == 1
    assert cli.main(["plan", str(PLANS / "func.txt"), "--fail-on", "high", "--out", ""]) == 0
    capsys.readouterr()
    f = str(log(tmp_path))
    assert cli.main(["plan", "--event-log", f, "--list"]) == 0
    out = capsys.readouterr().out
    assert out.index("slow") < out.index("quick mail") and "bob@example.com" not in out
    assert cli.main(["plan", "--event-log", f, "--query", "0", "--json", "--out", ""]) == 0
    assert json.loads(capsys.readouterr().out)["seconds"] == 0.5
    for args, says in ((["plan"], "df.explain"), (["plan", f], "--event-log"), (["plan", "nope.txt"], "not found"), (["plan", "--event-log", f, "--query", "9"], "--list")):
        with pytest.raises(SystemExit) as e:
            cli.main(args)
        assert says in str(e.value)


def test_windows_powershell_files_can_be_read(tmp_path, capsys):
    f = tmp_path / "p.txt"
    f.write_bytes((PLANS / "take.txt").read_text().encode("utf-16"))         # what > writes in Windows PowerShell
    assert cli.main(["plan", str(f), "--out", ""]) == 0


def test_a_dataframe_can_be_given_directly():
    class DataFrame:
        def explain(self, mode):
            assert mode == "formatted"
            print((PLANS / "sales.txt").read_text())
    r = explain_plan(DataFrame())
    assert "reads 2 tables" in r.headline and "<iframe" in r._repr_html_()


def test_parse_keeps_the_first_branch_of_a_join():
    root = parse((PLANS / "sales_simple.txt").read_text())
    todo, ops = [root], []
    while todo:
        n = todo.pop()
        ops.append(n.op)
        todo += n.children
    assert "-" not in ops and ops.count("FileScan") == 2


def test_a_small_one_task_window_is_not_an_alarm():
    text = ("== Physical Plan ==\nAdaptiveSparkPlan isFinalPlan=true\n+- == Final Plan ==\n   Window [rank(a#1) windowspecdefinition(a#1 ASC NULLS FIRST) AS r#2], [a#1 ASC NULLS FIRST]\n   +- Sort [a#1 ASC NULLS FIRST], false, 0\n"
            "      +- ShuffleQueryStage 0, Statistics(sizeInBytes=%s, rowCount=800)\n         +- Exchange SinglePartition, ENSURE_REQUIREMENTS, [plan_id=1]\n            +- LocalTableScan [a#1]\n")
    assert [f.level for f in explain_plan(text % "25.0 KiB").findings] == ["low"]
    assert [f.level for f in explain_plan(text % "9.0 GiB").findings] == ["high"]


def test_a_long_plan_works_where_the_stack_is_small():
    """Windows with Python 3.9 has a small stack: deep recursion ends the program there, so nothing here may recurse."""
    import threading
    n = 2900
    text = "== Physical Plan ==\n" + "\n".join(" " * max(0, 3 * i - 3) + ("+- " if i else "") + "Filter (a#1 > 1)" for i in range(100)) + "\n" + " " * 297 + "+- LocalTableScan [a#1]"
    deep = "== Physical Plan ==\nFilter " + "(" * 400 + "a#1 = 0" + "".join(f" AND (a#1 = {i}))" for i in range(400)) + "\n+- LocalTableScan [a#1]\n"
    from pipehawk.planparse import Node
    root = Node("LocalTableScan", "[a#1]")
    for _ in range(n):
        root = Node("Filter", "(a#1 > 1)", children=[root])
    got = []
    old = threading.stack_size(256 * 1024)
    try:
        t = threading.Thread(target=lambda: got.extend([len(explain_plan(text).steps), len(explain_plan(deep).steps), len(to_html(explain_plan(root))) > 0]))
        t.start()
        t.join()
    finally:
        threading.stack_size(old)
    assert got == [101, 2, True]
