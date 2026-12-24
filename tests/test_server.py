"""The private HTTP API: every call's own example works, and it stays shut to anyone without the token."""
import http.client
import json
import threading

import pytest
import pipehawk
from pipehawk import apihost, server

QUERY = {}
TOKEN = "test-token-that-is-long-enough"
SKIP = ('/v1/rank',)          # examples that name something only the owner's machine has


@pytest.fixture
def api(tmp_path, monkeypatch):
    routes = server.ROUTES
    httpd = apihost.make_server("pipehawk", pipehawk.__version__, routes, TOKEN, user_errors=(server.ranking.ArtifactError,))
    threading.Thread(target=httpd.serve_forever, daemon=True).start()

    def call(method, path, body=None, token=TOKEN, raw=None, headers=None):
        c = http.client.HTTPConnection("127.0.0.1", httpd.server_port, timeout=60)
        h = {"Authorization": "Bearer " + token, "Content-Type": "application/json", **(headers or {})}
        c.request(method, path, raw if raw is not None else json.dumps(body) if body is not None else None, h)
        r = c.getresponse()
        text = r.read().decode("utf-8")
        c.close()
        return r.status, json.loads(text)
    call.routes = routes
    yield call
    httpd.shutdown()
    httpd.server_close()


def test_every_example_works(api):
    for r in api.routes:
        if r.path in SKIP:
            continue
        status, data = api(r.method, r.path + QUERY.get(r.path, ""), r.example)
        assert status == 200, (r.path, data)
        assert "error" not in data


def test_nothing_works_without_the_token(api):
    for r in api.routes:
        for t in ("", "wrong", TOKEN + "x", TOKEN[:-1]):
            assert api(r.method, r.path, r.example, token=t)[0] == 401
    assert api("GET", "/health", token="")[1]["ok"] is True


def test_it_describes_itself(api):
    spec = api("GET", "/openapi.json", token="")[1]
    assert spec["info"]["version"] == pipehawk.__version__
    assert {r.path for r in api.routes} <= set(spec["paths"])


def test_bad_requests_get_a_plain_answer(api):
    post = next(r.path for r in api.routes if r.method == "POST")
    assert api("POST", post, raw="{not json")[0] == 400
    assert api("POST", post, body=[1])[0] == 400
    assert api("POST", post, body={})[0] == 400
    assert api("POST", post, raw="a=1", headers={"Content-Type": "text/plain"})[0] == 415
    assert api("POST", post, raw="{}", headers={"Content-Length": str(apihost.MAX_BODY + 1)})[0] == 413
    assert api("GET", "/v1/nope")[0] == 404
    assert api("GET", post)[0] == 405


def test_the_network_needs_a_choice_and_a_real_secret(monkeypatch, capsys):
    import argparse
    p = argparse.ArgumentParser()
    apihost.add_arguments(p, 0)
    monkeypatch.delenv(apihost.TOKEN_ENV, raising=False)
    assert apihost.serve("x", "1", [], p.parse_args(["--host", "0.0.0.0"])) == 4
    assert apihost.serve("x", "1", [], p.parse_args(["--host", "0.0.0.0", "--allow-network"])) == 4
    monkeypatch.setenv(apihost.TOKEN_ENV, "short")
    assert apihost.serve("x", "1", [], p.parse_args([])) == 4

def test_it_explains_and_always_masks(api):
    log = "ERROR - Task failed\nModuleNotFoundError: No module named 'pandas' for asha.rao@example.com"
    d = api("POST", "/v1/explain", {"log": log, "task_id": "load"})[1]
    assert d["known"] and d["fix"] and d["name"] == "load" and "asha.rao" not in json.dumps(d)
    assert "asha.rao" not in json.dumps(api("POST", "/v1/brief", {"log": log})[1])


def test_rank_reads_dbt_files_sent_in_the_call(api):
    man = {"metadata": {}, "nodes": {"model.s.a": {"unique_id": "model.s.a", "resource_type": "model", "name": "a", "config": {"materialized": "table"},
                                                   "depends_on": {"nodes": []}}}, "sources": {}}
    run = {"metadata": {"generated_at": "2026-12-24T00:00:00Z"}, "elapsed_time": 9.0,
           "results": [{"unique_id": "model.s.a", "status": "success", "execution_time": 9.0, "timing": [], "thread_id": "1", "adapter_response": {}}]}
    s, d = api("POST", "/v1/rank", {"manifest": man, "run_results": [run]})
    assert s == 200 and "model.s.a" in json.dumps(d)
    assert api("POST", "/v1/rank", {"manifest": man, "run_results": [{"results": []}]})[0] == 400
