"""0.4.0: pipehawk rank, the dbt models that make the run slow (free core)."""
import json
import time

import pytest

from dbtfake import project, write
from pipehawk import hooks, ranking
from pipehawk.cli import main


@pytest.fixture(autouse=True)
def iso_home(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPEHAWK_HOME", str(tmp_path / ".pipehawk"))
    hooks._rank_enrichers.clear()
    hooks._loaded = True          # keep any installed add-on out of the free-core tests
    yield
    hooks._loaded = False


def test_rank_from_project_folder(tmp_path, capsys):
    project(tmp_path, {"a": ("table", [], "select 1", None), "b": ("table", ["a"], "select 1", None),
                       "c": ("view", [], "", None)}, [{"a": 10, "b": 50, "c": 1}])
    out = tmp_path / "o"
    assert main(["rank", "--dbt", str(tmp_path), "--out", str(out)]) == 0
    text = capsys.readouterr().out
    assert "Ranked 3 dbt models" in text and "Slowest chain (1.0m): a -> b" in text
    assert "PipeHawk Pro" in text and "nothing left your machine" in text
    data = json.load(open(out / "rank.json"))
    assert [m["name"] for m in data["models"]] == ["b", "a", "c"]
    assert data["pro"] is False and data["total_cost"] is None
    assert (out / "rank.html").exists()


def test_critical_path_picks_longest_chain(tmp_path):
    models = {"s": ("view", [], "", None), "x": ("table", ["s"], "", None), "y": ("table", ["s"], "", None),
              "z": ("table", ["x", "y"], "", None)}
    man, runs = project(tmp_path, models, [{"s": 1, "x": 100, "y": 5, "z": 20}])
    rep, _ = ranking.analyze(man, runs)
    assert [u.split(".")[-1] for u in rep.critical_path] == ["s", "x", "z"]
    assert rep.critical_path_seconds == 121
    assert {m.name for m in rep.models if m.on_critical_path} == {"s", "x", "z"}


def test_uses_latest_run_and_keeps_all_for_addons(tmp_path):
    man, runs = project(tmp_path, {"a": ("table", [], "", None)}, [{"a": 40}, {"a": 42}, {"a": 120}])
    rep, ctx = ranking.analyze(man, list(reversed(runs)))      # order given does not matter
    assert rep.models[0].latest_time == 120 and rep.runs_read == 3 and len(ctx.runs) == 3


def test_free_output_has_no_pro_columns(tmp_path):
    man, runs = project(tmp_path, {"a": ("incremental", [], "select * from t", None)}, [{"a": 500}])
    rep, _ = ranking.analyze(man, runs)
    text, page = ranking.to_text(rep), ranking.to_html(rep)
    assert "usual" not in text and "suggestion" not in text
    assert "<th>Suggested fixes" not in page and "<th>Cost" not in page


def test_html_escapes_project_text(tmp_path):
    evil = '<script>alert(1)</script>'
    man, runs = project(tmp_path, {evil: ("table", [], "select 1", None)}, [{evil: 5}])
    rep, _ = ranking.analyze(man, runs)
    page = ranking.to_html(rep)
    assert "<script>" not in page and "&lt;script&gt;" in page and "default-src 'none'" in page
    assert "<a " not in page and "src=" not in page
    json.loads(ranking.to_json(rep))


def test_addon_hook_is_called_and_errors_do_not_break(tmp_path, capsys):
    project(tmp_path, {"a": ("table", [], "", None)}, [{"a": 5}])
    seen = []

    def good(rep, ctx, args):
        seen.append(len(ctx.models))
        rep.notes.append("from add-on")
        return 0

    def bad(rep, ctx, args):
        raise RuntimeError("boom")
    hooks.add_rank_enricher(good)
    hooks.add_rank_enricher(bad)
    assert main(["rank", "--dbt", str(tmp_path), "--out", ""]) == 0
    out = capsys.readouterr().out
    assert seen == [1] and "from add-on" in out and "An add-on could not run: boom" in out


def test_bad_inputs(tmp_path, capsys):
    with pytest.raises(SystemExit, match="No manifest.json"):
        main(["rank", "--dbt", str(tmp_path / "nowhere"), "--out", ""])
    (tmp_path / "broken.json").write_text("{nope")
    with pytest.raises(SystemExit, match="not valid JSON"):
        main(["rank", "--manifest", str(tmp_path / "broken.json"), "--out", ""])
    man, _ = project(tmp_path, {"a": ("table", [], "", None)}, [])
    with pytest.raises(SystemExit, match="Not found"):
        main(["rank", "--manifest", man, "--out", ""])
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(ranking.ArtifactError, match="No run_results"):
        ranking.analyze(man, [str(empty)])


def test_models_missing_from_manifest_still_ranked(tmp_path):
    man, runs = project(tmp_path, {"a": ("table", [], "", None)}, [{"a": 5}])
    data = json.load(open(runs[0]))
    data["results"].append({"unique_id": "model.p.ghost", "status": "success", "execution_time": 9})
    data["results"].append({"unique_id": "test.p.some_test", "status": "pass", "execution_time": 99})
    write(runs[0], data)
    rep, _ = ranking.analyze(man, runs)
    assert [m.name for m in rep.models] == ["ghost", "a"] and rep.notes


def test_large_project_is_fast(tmp_path):
    n = 5000
    models = {f"m{i}": ("table", [f"m{i - 1}"] if i % 10 else [], "select 1", None) for i in range(n)}
    man, runs = project(tmp_path, models, [{f"m{i}": float((i * 7 + r) % 300) for i in range(n)} for r in range(10)])
    start = time.time()
    rep, _ = ranking.analyze(man, runs)
    assert len(rep.models) == n and time.time() - start < 20
