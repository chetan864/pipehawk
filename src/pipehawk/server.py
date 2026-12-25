"""`pipehawk api`: explain failures from your scheduler, chat bot or ticket system, over an HTTP API you run yourself."""
from __future__ import annotations

import json
import os
import tempfile

from . import __version__, ranking
from .apihost import ApiError, Route, add_arguments, need, rows, serve
from .brief import make_brief
from .classify import diagnose
from .flow import dbt_flow
from .models import Failure
from .patterns import all_patterns, general
from .pii import mask_diagnosis
from .planparse import PlanError
from .sparkplan import explain_plan

NAMES = ("dag_id", "task_id", "run_id", "node", "status")


def _failure(body):
    log = need(body, "log", str, "the failed run's log text")
    names = {k: str(body[k])[:300] for k in NAMES if body.get(k)}
    f = Failure(source=body.get("source") if body.get("source") in ("airflow", "dbt") else "file", log=log, **names)
    if body.get("name"):
        f.label = str(body["name"])[:300]
    return f


def explain(body, q):
    d = diagnose(_failure(body))
    # "general" holds no value from the log at all, for systems that must never receive data
    return {**mask_diagnosis(d).to_dict(), "general": general(d.primary.pattern) if d.known else None}       # personal data is always masked here


def brief(body, q):
    n = body.get("max_tokens", 1500)
    if not isinstance(n, int) or isinstance(n, bool) or not 200 <= n <= 20000:
        raise ApiError(400, "'max_tokens' must be a whole number from 200 to 20000")
    return make_brief(_failure(body), n, True)


def rank(body, q):
    manifest, runs = need(body, "manifest", dict, "the contents of dbt's manifest.json"), rows(body, "run_results", 100)
    with tempfile.TemporaryDirectory(prefix="pipehawk-api-") as d:
        files = []
        for name, data in [("manifest", manifest)] + [("run_results_%d" % i, r) for i, r in enumerate(runs)]:
            files.append(os.path.join(d, name + ".json"))
            with open(files[-1], "w", encoding="utf-8") as fh:
                json.dump(data, fh)
        rep, _ = ranking.analyze(files[0], files[1:])
        return json.loads(ranking.to_json(rep))


def plan(body, q):
    return explain_plan(need(body, "plan", str, "the text that df.explain() printed"), True, str(body.get("name") or "")[:300]).to_dict()


def flow(body, q):
    res = body.get("run_results")
    if res is not None and not isinstance(res, dict):
        raise ApiError(400, "'run_results' must be the contents of dbt's run_results.json")
    return dbt_flow(need(body, "manifest", dict, "the contents of dbt's manifest.json"), res).to_dict()


def patterns(body, q):
    return {"patterns": [{"id": p.id, "category": p.category, "title": p.title} for p in all_patterns()]}


ROUTES = [
    Route("POST", "/v1/explain", "Why a run failed and how to fix it, from its log text", explain,
          {"log": "ERROR - Task failed\nModuleNotFoundError: No module named 'pandas'", "dag_id": "daily_sales", "task_id": "load_orders", "source": "airflow"}),
    Route("POST", "/v1/brief", "A short, masked version of a long log, to read or hand to an assistant", brief,
          {"log": "INFO start\nERROR - permission denied for table orders", "max_tokens": 1500}),
    Route("POST", "/v1/rank", "Which dbt models make your run slow, from dbt's own run files", rank,
          {"manifest": {"nodes": {}}, "run_results": [{"results": []}]}),
    Route("POST", "/v1/flow", "What a whole dbt run does, from start to end, and what to fix first", flow,
          {"manifest": {"nodes": {"model.shop.orders": {"resource_type": "model", "name": "orders", "config": {"materialized": "table"},
                                                        "raw_code": "select 1", "depends_on": {"nodes": []}}}},
           "run_results": {"results": [{"unique_id": "model.shop.orders", "status": "success", "execution_time": 2.5}]}}),
    Route("POST", "/v1/plan", "A Spark plan in plain English, with what to fix first", plan,
          {"plan": "== Physical Plan ==\nCartesianProduct\n:- LocalTableScan [a#1]\n+- LocalTableScan [b#2]"}),
    Route("GET", "/v1/patterns", "Every failure PipeHawk knows", patterns),
]


def setup(sub):
    p = sub.add_parser("api", help="run an HTTP API on this computer, so your own systems can use PipeHawk")
    add_arguments(p, 8702)
    p.set_defaults(fn=lambda a: serve("pipehawk", __version__, ROUTES, a, (ranking.ArtifactError, PlanError)))
