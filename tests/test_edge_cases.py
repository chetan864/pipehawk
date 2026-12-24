"""One test per edge case found by Jhon Doe, our AI test agent (Dec 2026). All values are made up."""
import json

import pytest

from pipehawk import cli
from pipehawk.classify import find_matches
from pipehawk.collect import read_text


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPEHAWK_HOME", str(tmp_path / "ph"))


def explain(capsys, *args):
    code = cli.main(["explain", *map(str, args)])
    got = capsys.readouterr()
    return code, got.out, got.err


@pytest.mark.parametrize("extra", [[], ["--json"], ["--show-pii"]])
def test_explain_never_prints_secrets(tmp_path, capsys, extra):
    p = tmp_path / "sec.log"
    p.write_text("ERROR - OperationalError: could not connect postgresql://etl:Sup3r/S3cret@db.internal/x password authentication "
                 'failed for user "asha.rao@example.in" password=Sup3rS3cret api_key=sk-abcdEFGHijklMNOPqrst1234\n')
    _, out, _ = explain(capsys, p, *extra)
    assert "S3cret" not in out and "sk-abcd" not in out and ("asha.rao" in out) == ("--show-pii" in extra)


def dbt(tmp_path, results, manifest=None):
    (tmp_path / "run_results.json").write_text(json.dumps(results))
    (tmp_path / "manifest.json").write_text(json.dumps(manifest if manifest is not None else {"nodes": {}}))
    return tmp_path


@pytest.mark.parametrize("status", ["partial success", "something new"])
def test_partial_success_is_a_failure(tmp_path, capsys, status):
    d = dbt(tmp_path, {"results": [{"unique_id": "model.shop.orders", "status": status, "message": "3 of 10 batches failed: Database Error"}]})
    _, out, _ = explain(capsys, "--dbt", d)
    assert "orders" in out and "no failed" not in out


@pytest.mark.parametrize("enc", ["utf-16", "utf-16-le", "utf-16-be", "utf-8-sig"])
def test_utf16_logs(tmp_path, capsys, enc):
    text = 'ERROR - password authentication failed for user "etl"\n'
    p = tmp_path / "u.log"
    p.write_bytes(text.encode(enc))
    assert "Login failed" in explain(capsys, p)[1]
    p.write_bytes(("start\n" + "filler line\n" * 5000 + text).encode(enc))
    for size in (20_000, 20_001, 20_002):
        assert text.strip() in read_text(p, size)


def test_paths_with_our_name_are_not_skipped():
    assert find_matches("FileNotFoundError: No such file or directory: /opt/PipeHawk/x.csv")
    assert not find_matches("PipeHawk  FAILED: x MemoryError\nPipeHawk: MemoryError")


@pytest.mark.parametrize("entry,says", [
    ("{broken", "can't be used"), ([{"id": "a", "title": "t"}], "regexes"), ([{"id": "a", "title": "t", "regexes": ["("]}], "isn't valid"),
    ([{"id": "a", "title": "t", "regexes": "abc"}], "list of texts"), ([{"id": "a", "title": "t", "regexes": ["x"], "priority": "high"}], "entry 1"),
    ([{"id": "a", "title": "t", "regexes": ["(a+)+$"]}], "hang")])
def test_a_mistake_in_patterns_is_named(tmp_path, capsys, entry, says):
    (tmp_path / "ph").mkdir()
    (tmp_path / "ph" / "patterns.json").write_text(entry if isinstance(entry, str) else json.dumps(entry))
    log = tmp_path / "a.log"
    log.write_text("ERROR " + "a" * 60 + "!\n")
    assert says in explain(capsys, log)[2]
    assert cli.main(["patterns"]) == 0 and says in capsys.readouterr().err


def M(name, *parents):
    return {f"model.s.{name}": {"resource_type": "model", "name": name, "depends_on": {"nodes": [f"model.s.{p}" for p in parents]}}}


def rank(tmp_path, capsys, times, manifest):
    d = dbt(tmp_path, {"results": [{"unique_id": f"model.s.{k}", "status": "success", "execution_time": v} for k, v in times.items()]}, manifest)
    code = cli.main(["rank", "--dbt", str(d), "--out", str(tmp_path / "o")])
    return code, capsys.readouterr().out


def test_rank_with_odd_numbers_and_circles(tmp_path, capsys):
    nodes = {**M("a", "b"), **M("b", "a"), **M("c")}
    code, out = rank(tmp_path, capsys, {"a": float("nan"), "b": "5s", "c": 2.0}, {"nodes": nodes})
    assert code == 0 and "depend on each other" in out and ": a, b." in out and "2 model(s) have a run time" in out


@pytest.mark.parametrize("manifest", [[], {"nodes": [1]}])
def test_rank_with_something_that_is_no_manifest(tmp_path, capsys, manifest):
    with pytest.raises(SystemExit) as e:
        rank(tmp_path, capsys, {"a": 1}, manifest)
    assert "manifest" in str(e.value)
    (tmp_path / "run_results.json").write_text('{"results": null}')
    assert explain(capsys, "--dbt", tmp_path)[0] == 0


def test_api_answers_half_an_emoji_and_refuses_nan():
    import http.client
    import threading
    from pipehawk import apihost, server
    httpd = apihost.make_server("pipehawk", "0", server.ROUTES, "t" * 30)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        for body, status in ((b'{"log": "\\ud800 ERROR"}', 200), (b'{"log": NaN}', 400)):
            c = http.client.HTTPConnection("127.0.0.1", httpd.server_port, timeout=20)
            c.request("POST", "/v1/explain", body, {"Authorization": "Bearer " + "t" * 30, "Content-Type": "application/json"})
            r = c.getresponse()
            assert r.status == status and isinstance(json.loads(r.read()), dict)
            c.close()
    finally:
        httpd.shutdown()
        httpd.server_close()
