"""`pipehawk flow`: what a dbt run or an Airflow DAG does, from start to finish, in plain English with a picture.

dbt: reads manifest.json (and run_results.json when there is one). It works the same however dbt was started.
Airflow: reads one run of a DAG over the REST API, and changes nothing. Rules only: no AI is called."""
from __future__ import annotations

import html
import json
import os
import re
import textwrap
from dataclasses import asdict, dataclass, field

from . import ranking
from .classify import diagnose
from .models import Failure
from .pii import clean, mask_diagnosis
from .sparkplan import CSS, Finding, LEVEL, LEVELS, count, short, times, words

DRAW = 150                             # a picture with more boxes than this can't be read, so the main ones are drawn
BAD, STOPPED = "failed", "not run"
OK = {"success": "done", "pass": "done", "reused": "done", "no-op": "done", "warn": "warning", "skipped": STOPPED, "error": BAD, "fail": BAD,
      "runtime error": BAD, "partial success": BAD}
AIR = {"success": "done", "failed": BAD, "upstream_failed": STOPPED, "skipped": "skipped", "removed": "skipped", "running": "running", "up_for_retry": "retrying",
       "restarting": "running", "deferred": "waiting", "queued": "waiting", "scheduled": "waiting", "up_for_reschedule": "waiting"}


@dataclass
class Item:
    n: int
    id: str
    name: str
    kind: str                          # source, seed, model, snapshot, use, task
    text: str
    group: int = 1                     # items in one group need only earlier groups
    status: str = ""                   # done, warning, failed, not run, skipped, running, waiting, retrying, or "" (no run)
    seconds: float = -1
    result: str = ""
    why: str = ""                      # why it failed or didn't run
    parents: list = field(default_factory=list)
    slowest: bool = False              # on the chain that decides how long the run takes


@dataclass
class FlowReport:
    headline: str
    items: list
    findings: list
    name: str
    source: str                        # dbt or airflow
    seconds: float = -1
    slowest_chain: list = field(default_factory=list)
    slowest_chain_seconds: float = 0
    notes: list = field(default_factory=list)

    def to_dict(self):
        return asdict(self)


def took(sec) -> str:
    if sec < 0:
        return ""
    if sec < 60:
        return f"{sec:.1f} s" if sec < 10 else f"{sec:.0f} s"
    m, s = divmod(int(round(sec)), 60)
    h, m = divmod(m, 60)
    return f"{h:,} h {m} min" if h else f"{m} min" + (f" {s} s" if s and m < 10 else "")


def _levels(ids, parents):
    """Each item's distance from the start, or an error if items need each other in a circle."""
    kids, wait = {i: [] for i in ids}, {}
    for i in ids:
        ps = [p for p in dict.fromkeys(parents[i]) if p in kids and p != i]
        parents[i], wait[i] = ps, len(ps)
        for p in ps:
            kids[p].append(i)
    level, ready = {i: 0 for i in ids if not wait[i]}, [i for i in ids if not wait[i]]
    for i in ready:
        for k in kids[i]:
            level[k] = max(level.get(k, 0), level[i] + 1)
            wait[k] -= 1
            if not wait[k]:
                ready.append(k)
    loop = [i for i in ids if wait[i] > 0]
    for i in loop:
        level[i] = max(level.values(), default=0) + 1
        parents[i] = [p for p in parents[i] if p not in loop]
    return level, kids, loop, ready


def _finish(items, parents, level, kids, order, order_key):
    """Number the items in the order they happen, and mark the chain that decides the total time."""
    items.sort(key=lambda x: (level[x.id], order_key(x)))
    num = {x.id: i + 1 for i, x in enumerate(items)}
    by = {x.id: x for x in items}
    for x in items:
        x.n, x.group, x.parents = num[x.id], level[x.id] + 1, sorted(num[p] for p in parents[x.id])
    best, prev = {}, {}
    for i in order:
        p = max(parents[i], key=lambda q: best.get(q, 0), default=None)
        best[i], prev[i] = max(by[i].seconds, 0) + (best.get(p, 0) if p else 0), p
    chain, cur = [], max(best, key=best.get) if best and max(best.values()) > 0 else None
    total = best.get(cur, 0) if cur else 0
    while cur:
        if by[cur].seconds >= 0:
            chain.append(cur)
            by[cur].slowest = True
        cur = prev[cur]
    return list(reversed(chain)), total


def _blocked(start, kids, by):
    seen, todo = [], list(kids.get(start, []))
    while todo:
        i = todo.pop(0)
        if i not in seen:
            seen.append(i)
            todo += kids.get(i, [])
    return [i for i in seen if by[i].status == STOPPED]


def _failure_finding(log, source, x, stopped, mask, node_type=None, title=None, **names):
    d = mask_diagnosis(diagnose(Failure(source=source, log=log, node_type=node_type, **names)), mask)
    why = (d.cause or "").strip() if d.known else "PipeHawk doesn't know this error. The message says: " + (short(" ".join(clean(log, mask).split()), 300) or "nothing")
    if stopped:
        why += f" Because of this, {count(len(stopped), 'later step')} didn't run: {words([s.name for s in stopped], 4)}."
    fix = list(d.fix) if d.known and d.fix else [f"Read the full error with: pipehawk explain {'--dbt .' if source == 'dbt' else '--airflow-url URL --dag ' + str(names.get('dag_id'))}"]
    again = "Run dbt retry" if source == "dbt" else "Clear the task in Airflow"
    return Finding("failed", "high", title or f"{x.name} failed", why, fix, f"{again}, then see that {x.name} works" + (f" and the {count(len(stopped), 'stopped step runs', 'stopped steps run')}." if stopped else "."), [x.n])


# ---------- dbt ----------

def _sql_does(sql, n_parents) -> list:
    """What a model's SQL does, in a few words. Comments, text values and Jinja blocks are ignored."""
    s = re.sub(r"--[^\n]*|/\*.*?\*/|\{#.*?#\}", " ", sql or "", flags=re.S)
    s = re.sub(r"'(?:[^']|'')*'", "''", re.sub(r"\{%.*?%\}", " ", s, flags=re.S)).lower()
    out = []
    if re.search(r"\bjoin\b", s):
        out.append("joins them" if n_parents > 1 else "joins tables")
    if re.search(r"\bunion\b", s):
        out.append("puts tables together")
    if re.search(r"\bwhere\b", s):
        out.append("keeps only some rows")
    if re.search(r"\bgroup\s+by\b", s):
        out.append("works out totals")
    if re.search(r"\bover\s*\(", s):
        out.append("ranks rows or keeps running totals")
    if re.search(r"\bselect\s+distinct\b", s):
        out.append("removes duplicates")
    if re.search(r"\b(un)?pivot\b", s):
        out.append("turns rows into columns or back")
    return out


BUILD = {"view": "Saved as a view, so the query runs again each time someone reads it.", "table": "Saved as a table, built again from scratch in every run.",
         "incremental": "Saved as a table. Later runs add or change only new rows.", "ephemeral": "Not saved. dbt puts this query inside the models that use it.",
         "materialized_view": "Saved as a materialized view, which the database keeps up to date."}


def _sentence(t) -> str:
    t = " ".join(str(t or "").split())
    return t if not t or t[-1] in ".!?" else t + "."


def dbt_flow(manifest: dict, results=None, mask: bool = True) -> FlowReport:
    """The story of a dbt project, from the contents of manifest.json and (if it has run) run_results.json."""
    if not isinstance(manifest, dict) or not isinstance(manifest.get("nodes"), dict):
        raise ranking.ArtifactError("this has no 'nodes' section; is it a dbt manifest.json?")
    if results is not None and (not isinstance(results, dict) or not isinstance(results.get("results"), list)):
        raise ranking.ArtifactError("this has no 'results' list; is it a dbt run_results.json?")
    D, P = ranking._dict, ranking._parents
    nodes = {k: v for k, v in manifest["nodes"].items() if isinstance(v, dict)}
    # only the part dbt ran, plus what it reads
    res = {r["unique_id"]: r for r in (results or {}).get("results", []) if isinstance(r, dict) and isinstance(r.get("unique_id"), str)}
    built = {k for k, v in nodes.items() if v.get("resource_type") in ("model", "seed", "snapshot")}
    tests = {k: v for k, v in nodes.items() if v.get("resource_type") == "test"}
    chosen = {k for k in res if k in built} | {p for k in res if k in tests for p in P(tests[k]) if p in built} if res else set(built)
    if not chosen:
        raise ranking.ArtifactError("this project has no models, seeds or snapshots to explain" if not res else "the manifest doesn't hold the models of this run. Take both files from the same run")
    outer = {k: v for k, v in {**D(manifest.get("sources")), **{k: nodes[k] for k in built}}.items() if isinstance(v, dict)}
    parents = {k: [p for p in P(nodes[k]) if p in outer] for k in chosen}
    reads = {p for ps in parents.values() for p in ps} - chosen
    parents.update({p: [] for p in reads})
    uses = {k: v for k, v in D(manifest.get("exposures")).items() if any(p in chosen for p in P(v))}
    for k, v in uses.items():
        parents[k] = [p for p in P(v) if p in chosen]
    ids = sorted(parents, key=lambda k: (k in uses, str(k)))
    level, kids, loop, order = _levels(ids, parents)
    M = lambda t: clean(str(t or ""), mask)                                  # noqa: E731

    checks = {}                                                              # tests, by the thing they check
    for k, v in tests.items():
        on = v.get("attached_node") or next(iter(reversed(P(v))), None)
        r = res.get(k)
        if on in parents and (r is not None or not res):
            checks.setdefault(on, []).append((k, v, str(D(r).get("status") or "").lower(), D(r)))
    items, name = [], {k: str(D(outer.get(k) or uses.get(k)).get("name") or k.split(".")[-1]) for k in ids}
    for k in ids:
        v, r = outer.get(k) or uses.get(k), res.get(k)
        kind = "use" if k in uses else "source" if k.startswith("source.") else str(v.get("resource_type"))
        about, cfg = _sentence(short(M(v.get("description")), 220)), D(v.get("config"))
        frm = words([name[p] for p in parents[k]], 5)
        if kind == "source":
            text = f"{about} A table that already exists. dbt only reads it.".strip()
        elif kind == "seed":
            text = f"{about} Loads {os.path.basename(str(v.get('original_file_path') or name[k] + '.csv'))} into a table.".strip()
        elif kind == "snapshot":
            text = f"{about} Compares {frm or 'a table'} with last time and keeps a history of every change.".strip()
        elif kind == "use":
            text = f"{about} Not part of dbt: a {str(v.get('type') or 'report')} that uses {frm}.".strip()
        elif k in reads:
            text = f"{about} Built in an earlier run. This run only reads it.".strip()
        else:
            does = _sql_does(v.get("raw_code") or v.get("raw_sql"), len(parents[k]))
            if v.get("language") == "python":
                does = ["runs Python code"]
            text = f"{about} Reads {frm}{', ' + words(does, 4) if does else ''}." if frm else f"{about} Makes its rows without reading another table."
            mat = str(cfg.get("materialized") or "")
            text = f"{text} {BUILD.get(mat, 'Saved as ' + mat + '.' if mat else '')}".strip()
        x = Item(0, k, name[k], kind, text)
        if kind == "use":
            old = [name[p] for p in parents[k] if OK.get(str(D(res.get(p)).get("status") or "").lower()) in (BAD, STOPPED)]
            x.result = f"May show old data, because {words(old)} {'was' if len(old) == 1 else 'were'} not updated" if old else ""
        elif r:
            raw = str(r.get("status") or "").lower()
            x.status = OK.get(raw, BAD)
            t = ranking._num(r.get("execution_time"))
            x.seconds = t if t is not None and x.status != STOPPED else -1
            rows = ranking._num(D(r.get("adapter_response")).get("rows_affected"))
            x.result = f"{count(int(rows), 'row')} written" if rows is not None and x.status == "done" and cfg.get("materialized") != "view" else ""
            if x.status == BAD:
                x.why = short(" ".join(M(r.get("message")).split()), 300)
        cs = checks.get(k, [])
        if cs:
            fails, ran = [c for c in cs if OK.get(c[2], BAD) == BAD], [c for c in cs if c[2] and c[2] != "skipped"]
            warn = [c for c in cs if c[2] == "warn"]
            t = f"{count(len(cs), 'check')} defined" if not res else f"{len(fails)} of {count(len(ran), 'check')} failed" if fails else \
                (f"{count(len(ran), 'check')} passed" if not warn else f"{len(warn)} of {count(len(ran), 'check')} gave a warning") if ran else ""
            x.result = ", ".join(b for b in (x.result, t) if b)
        items.append(x)
    begun = {k: next((str(t.get("started_at") or "") for t in (r.get("timing") or []) if isinstance(t, dict)), "") if isinstance(r.get("timing"), list) else "" for k, r in res.items()}
    kinds = {"source": 0, "seed": 1, "snapshot": 3, "use": 4}
    chain, chain_s = _finish(items, parents, level, kids, order, lambda x: (kinds.get(x.kind, 2), begun.get(x.id) or "~", x.name))
    by = {x.id: x for x in items}

    F, told = [], set()
    for k in [i for i in ids if by[i].status == BAD] + [i for i in ids if any(OK.get(c[2], BAD) == BAD and c[2] for c in checks.get(i, []))]:
        x = by[k]
        for cid, v, st, r in [(k, None, None, res[k])] if x.status == BAD else [c for c in checks[k] if c[2] and OK.get(c[2], BAD) == BAD]:
            stop = [by[i] for i in _blocked(k, kids, by) if i not in told and by[i].kind != "use"]
            told |= {s.id for s in stop}
            log, col = str(r.get("message") or ""), v and v.get("column_name")
            title = None
            if v is not None:
                test = str(D(v.get("test_metadata")).get("name") or v.get("name") or "a test")
                says = {"unique": f"{col} has duplicates", "not_null": f"{col} has empty values", "accepted_values": f"{col} has values that aren't allowed",
                        "relationships": f"{col} has values that aren't in the other table"}.get(test, f"the check {test} failed")
                title = f"{x.name}: {says}" + (f" ({count(int(r['failures']), 'row')})" if st == "fail" and isinstance(r.get("failures"), int) and r["failures"] > 0 else "")
                if st == "fail" and "Got " not in log:
                    log = f"Got {r.get('failures')} results, configured to fail if != 0\n{log}"
            F.append(_failure_finding(log, "dbt", x, stop, mask, "test" if v is not None else x.kind, M(title) if title else None, node=cid, status=st or "error"))
    done = [x for x in items if x.seconds >= 0]
    total = sum(x.seconds for x in done)
    wall = ranking._num((results or {}).get("elapsed_time"))
    if done and chain_s >= 60:
        slow = max((by[i] for i in chain), key=lambda x: x.seconds)
        if slow.seconds >= 0.3 * chain_s:
            F.append(Finding("slowest", "medium", f"{slow.name} holds up the run", f"It takes {took(slow.seconds)}, which is {slow.seconds / chain_s:.0%} of the slowest chain. Everything after it has to wait.",
                             ["Run pipehawk rank --dbt . to see all models by time.", "Look for a missing filter, a join that makes extra rows, or a full rebuild that could be incremental."], "Run it again and compare the total time.", [slow.n]))
    open_ends = [x for x in items if x.kind == "model" and x.id in chosen and not [c for c in kids[x.id] if by[c].kind != "use"] and
                 not any(t.get("attached_node") == x.id or x.id in P(t) for t in tests.values())]
    if open_ends:
        F.append(Finding("no-checks", "low", f"{count(len(open_ends), 'final table')} {'has' if len(open_ends) == 1 else 'have'} no checks", f"People use {words([x.name for x in open_ends], 4)}, but no test would notice wrong data.",
                         ["Add a unique and a not_null test on the key column, in the model's .yml file."], "Run dbt build and look for the new tests.", [x.n for x in open_ends]))
    F.sort(key=lambda f: LEVELS[f.level])

    models = [x for x in items if x.kind == "model" and x.id in chosen]
    src = sum(x.kind == "source" for x in items)
    ntest = [s for cs in checks.values() for _, _, s, _ in cs if s and s != "skipped"]
    bad, badt = sum(x.status == BAD for x in items), sum(OK.get(s, BAD) == BAD for s in ntest)
    stopped = sum(x.status == STOPPED and x.kind != "use" for x in items)
    if not res:
        line = f"This dbt project turns {count(src, 'source table')} into {count(len(models), 'model')}. It has {count(len(tests), 'check')}." if src else f"This dbt project builds {count(len(models), 'model')} and has {count(len(tests), 'check')}."
    else:
        ok = sum(x.status in ("done", "warning") for x in models)
        within = f" in {took(wall)}" if wall is not None else ""
        line = (f"This run built {'all ' + count(ok, 'model') if ok == len(models) and ok > 1 else f'{ok} of ' + count(len(models), 'model')}" if models else f"This run finished {count(len(done), 'step')}") + (f" from {count(src, 'source table')}" if src else "") + within + "."
        if bad or badt:
            line += f" {' and '.join(([count(bad, 'model')] if bad else []) + ([count(badt, 'check')] if badt else []))} failed" + (f", so {count(stopped, 'later step')} didn't run." if stopped else ".")
        elif ntest:
            line += f" {'All ' + count(len(ntest), 'check') if len(ntest) > 1 else 'The check'} passed."
    notes = [] if res else ["There are no run results yet, so this shows the design only. Run dbt build, then run this again to see times and problems."]
    if loop:
        notes.append("These need each other in a circle, so their order is a guess: " + words([name[i] for i in loop], 6) + ".")
    pname = str(D(manifest.get("metadata")).get("project_name") or "")
    return FlowReport(line, items, F, pname, "dbt", wall if wall is not None else (total if done else -1), [by[i].n for i in chain], round(chain_s, 3), notes)


def dbt_flow_from(path: str, mask: bool = True) -> FlowReport:
    man, rr = ranking.locate(path)
    old = os.path.isfile(rr) and os.path.getmtime(man) - os.path.getmtime(rr) > 5
    rep = dbt_flow(ranking._load_json(man), ranking._load_json(rr) if os.path.isfile(rr) else None, mask)
    if old:
        rep.notes.append("manifest.json is newer than run_results.json, so the times and results may be from an earlier version of the project.")
    return rep


# ---------- Airflow ----------

TASKS = [(r"Sensor", "Waits until something is ready."), (r"Branch|ShortCircuit|LatestOnly", "Decides which steps run next."), (r"Empty|Dummy", "Does no work. It only marks a point in the DAG."),
         (r"TriggerDagRun", "Starts another DAG."), (r"[Dd]bt", "Runs dbt."), (r"Spark|Databricks|Dataproc|Emr|Livy|Glue", "Starts a Spark or cluster job and waits for it."), (r"Kubernetes|Docker|Ecs|CloudRun", "Runs a container."),
         (r"SQL|Sql|Query|Snowflake|Postgres|MySql|Redshift|Athena|Trino", "Runs SQL in a database."), (r"To[A-Z]\w+Operator|Transfer|Copy", "Copies data from one place to another."),
         (r"Email|Slack|Teams|PagerDuty|Smtp|Notif", "Sends a message."), (r"Http|Api", "Calls a web service."), (r"Bash|SSH", "Runs a shell command."), (r"Python|Decorated|Virtualenv", "Runs Python code."), (r"Setup|Teardown", "Prepares or cleans up.")]


def _when(t):
    import datetime as dt
    try:
        return dt.datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", str(t)).replace("Z", "+00:00"))
    except ValueError:
        return None


def airflow_flow(dag_id: str, tasks: list, instances: list, run=None, mask: bool = True, logs=None) -> FlowReport:
    """The story of one DAG run. `tasks` and `instances` are what Airflow's REST API returns; `logs` is {task_id: log} for failed tasks."""
    tasks = {str(t["task_id"]): t for t in tasks or [] if isinstance(t, dict) and t.get("task_id")}
    if not tasks:
        raise ranking.ArtifactError(f"DAG '{dag_id}' has no tasks")
    parents = {i: [] for i in tasks}
    for i, t in tasks.items():
        for c in t.get("downstream_task_ids") or []:
            if c in parents:
                parents[c].append(i)
    level, kids, loop, order = _levels(list(tasks), parents)
    inst = {}
    for ti in instances or []:
        if isinstance(ti, dict):
            inst.setdefault(str(ti.get("task_id")), []).append(ti)
    items, waits, retried, start = [], {}, [], {}
    for i, t in tasks.items():
        tis = inst.get(i, [])
        ref = D_(t.get("class_ref")).get("class_name") or t.get("operator_name") or t.get("task_type") or next((x.get("operator") for x in tis if x.get("operator")), "") or ""
        doc = _sentence(short(clean(str(t.get("doc_md") or ""), mask), 220))
        x = Item(0, i, i, "task", doc or next((w for p, w in TASKS if re.search(p, str(ref))), f"Runs {ref}." if ref else "Runs a task."))
        states = [AIR.get(str(ti.get("state")), "waiting") for ti in tis]
        x.status = next((s for s in (BAD, "retrying", "running", "waiting", STOPPED, "done", "skipped") if s in states), "" if not run else "waiting")
        if x.status == "skipped":
            x.why = "Skipped on purpose, usually because a branch chose another path."
        begin, end = [_when(ti.get("start_date")) for ti in tis if ti.get("start_date")], [_when(ti.get("end_date")) for ti in tis if ti.get("end_date")]
        begin, end = [b for b in begin if b], [b for b in end if b]
        if begin and end and x.status in ("done", BAD):
            x.seconds = max(0.0, (max(end) - min(begin)).total_seconds())
        start[i] = min(begin).isoformat() if begin else "~"
        q = [(b - w).total_seconds() for ti in tis for b, w in [(_when(ti.get("start_date")), _when(ti.get("scheduled_when") or ti.get("queued_when") or ti.get("queued_dttm")))] if b and w]
        if q and max(q) >= 60:
            waits[i] = max(q)
        tries = max([int(ranking._num(ti.get("try_number")) or 0) for ti in tis] or [0])
        bits = [f"{len(tis)} copies{' ran' if x.status in ('done', BAD) else ''}" + (f", {states.count(BAD)} failed" if BAD in states else "")] if len(tis) > 1 else []
        if tries > 1 and x.status == "done":
            retried.append((i, tries))
            bits.append(f"worked on try {tries}")
        x.result = ", ".join(bits)
        items.append(x)
    chain, chain_s = _finish(items, parents, level, kids, order, lambda x: (start[x.id], x.name))
    by = {x.id: x for x in items}
    F, told = [], set()
    for x in [x for x in items if x.status == BAD]:
        stop = [by[i] for i in _blocked(x.id, kids, by) if i not in told]
        told |= {s.id for s in stop}
        f = _failure_finding((logs or {}).get(x.id) or "", "airflow", x, stop, mask, dag_id=dag_id, task_id=x.id)
        if not (logs or {}).get(x.id):
            f.why = f.why.replace("PipeHawk doesn't know this error. The message says: nothing", "PipeHawk couldn't read this task's log.")
        x.why = short(f.title, 200)
        F.append(f)
    if retried:
        F.append(Finding("retries", "medium", f"{count(len(retried), 'task')} worked only after a retry", f"{words([f'{i} (try {n})' for i, n in retried], 4)}. The run is green, but the first try failed and cost time.",
                         ["Open the log of the first try and explain it: pipehawk explain --airflow-url URL --dag DAG --task TASK --try 1"], "The next runs work on the first try.", [by[i].n for i, _ in retried]))
    if waits:
        most = max(waits, key=waits.get)
        F.append(Finding("waiting", "medium", f"{count(len(waits), 'task')} waited for a free worker", f"{most} waited {took(waits[most])} before it could start. The work itself was not the problem.",
                         ["Add workers, or raise parallelism, max_active_tasks or the pool size.", "Or start this DAG when fewer others run."], "Compare the queued time of the next run in Airflow.", [by[i].n for i in waits]))
    if chain_s >= 60:
        slow = max((by[i] for i in chain), key=lambda x: x.seconds)
        if slow.seconds >= 0.3 * chain_s and len(items) > 1:
            F.append(Finding("slowest", "medium" if slow.seconds >= 600 else "low", f"{slow.name} decides how long the run takes", f"It takes {took(slow.seconds)}, which is {slow.seconds / chain_s:.0%} of the slowest chain.",
                             ["Speed up this task first. A faster task outside the slowest chain doesn't end the run earlier.", "If it runs dbt, use pipehawk rank --dbt PATH. If it runs Spark, use pipehawk plan."], "Compare the length of the next run.", [slow.n]))
    F.sort(key=lambda f: LEVELS[f.level])
    a, b = _when(D_(run).get("start_date")), _when(D_(run).get("end_date"))
    wall = (b - a).total_seconds() if a and b else -1
    n = {s: sum(x.status == s for x in items) for s in (BAD, STOPPED, "done", "skipped", "running", "waiting", "retrying")}
    if not run:
        line = f"This DAG has {count(len(items), 'task')} in {count(max(level.values()) + 1, 'step')}. It hasn't run yet."
    else:
        still = n["running"] + n["waiting"] + n["retrying"]
        line = f"This run finished {n['done']} of {count(len(items), 'task')}" + (f" in {took(wall)}" if wall >= 0 else "") + "."
        if n[BAD]:
            line += f" {count(n[BAD], 'task')} failed" + (f", so {count(n[STOPPED], 'later task')} didn't run." if n[STOPPED] else ".")
        if n["skipped"]:
            line += f" {count(n['skipped'], 'task was', 'tasks were')} skipped on purpose."
        if still:
            line += f" {count(still, 'task is', 'tasks are')} still running or waiting."
    notes = ["These need each other in a circle, so their order is a guess: " + words(loop, 6) + "."] if loop else []
    rid = D_(run).get("dag_run_id") or D_(run).get("run_id")
    return FlowReport(line, items, F, dag_id + (f", {rid}" if rid else ""), "airflow", wall, [by[i].n for i in chain], round(chain_s, 3), notes)


def D_(v):
    return v if isinstance(v, dict) else {}


def airflow_flow_from(api, dag_id: str, run_id=None, mask: bool = True) -> FlowReport:
    import urllib.parse

    from .collect.airflow import AirflowError, _q
    base = f"/dags/{_q(dag_id)}"
    tasks = api.get_json(base + "/tasks").get("tasks", [])
    if run_id:
        run = api.get_json(f"{base}/dagRuns/{_q(run_id)}")
    else:
        runs = api.get_json(f"{base}/dagRuns?" + urllib.parse.urlencode({"order_by": "-start_date", "limit": 5})).get("dag_runs", [])
        run = next((r for r in runs if r.get("start_date")), runs[0] if runs else None)
    tis, logs = [], {}
    if run:
        rid = run.get("dag_run_id") or run.get("run_id")
        tis = list(api._pages(f"{base}/dagRuns/{_q(rid)}/taskInstances", "task_instances", {}))
        for ti in tis:
            if ti.get("state") == "failed" and ti["task_id"] not in logs and len(logs) < 20:
                try:
                    logs[ti["task_id"]] = api.task_log(dag_id, rid, ti["task_id"], int(ti.get("try_number") or 1), ti.get("map_index", -1))
                except AirflowError:
                    logs[ti["task_id"]] = ""
    return airflow_flow(dag_id, tasks, tis, run, mask, logs)


# ---------- output ----------

KIND = {"source": "Source table", "seed": "Seed file", "model": "Model", "snapshot": "Snapshot", "use": "Used by", "task": "Task"}
SAYS = {"done": "Done", "warning": "Done, with a warning", BAD: "FAILED", STOPPED: "Didn't run", "skipped": "Skipped", "running": "Running now", "waiting": "Waiting", "retrying": "Will try again"}


def _state(x) -> str:
    bits = [SAYS.get(x.status, "") + (f" in {took(x.seconds)}" if x.seconds >= 0 and x.status in ("done", "warning") else f" after {took(x.seconds)}" if x.seconds >= 0 else ""), x.result]
    return ", ".join(b for b in bits if b)


def _what(r) -> str:
    return "Airflow DAG" if r.source == "airflow" else "dbt run" if r.seconds >= 0 else "dbt project"


def _chain(r) -> str:
    if len(r.slowest_chain) < 2:
        return ""
    names = [r.items[i - 1].name for i in r.slowest_chain]
    names = names if len(names) <= 8 else names[:4] + ["…"] + names[-3:]
    return f"{' > '.join(names)} ({took(r.slowest_chain_seconds)}). Only a faster step on this chain makes the whole run shorter."


def _groups(r):
    out = {}
    for x in r.items:
        out.setdefault(x.group, []).append(x)
    return out


def _group_title(g, last) -> str:
    return "Starts here" if g == 1 else f"Step {g}" if g < last else f"Step {g}, the end"


def to_text(r) -> str:
    from .report import WIDTH

    def wrap(label, text):
        lines = textwrap.wrap(text, WIDTH - 16, break_on_hyphens=False, break_long_words=False) or [""]
        return [f"{label:<16}{lines[0]}"] + [" " * 16 + x for x in lines[1:]]
    head = f"PipeHawk  {_what(r)}" + (f": {short(r.name, 70)}" if r.name else "")
    out = [head, "-" * min(len(head), WIDTH)] + wrap("In short", r.headline)
    if _chain(r):
        out += wrap("Slowest chain", _chain(r))
    last = None
    for f in r.findings:
        out += [""] + wrap(LEVEL[f.level] if f.level != last else "", f"{f.title}  (step{'s' if len(f.steps) > 1 else ''} {', '.join(map(str, f.steps[:6]))})") + wrap("  Why", f.why)
        for k, x in enumerate(f.fix, 1):
            out += wrap("  Fix" if k == 1 else "", f"{k}. {x}")
        out += wrap("  Check", f.check)
        last = f.level
    out += ["", "What happens, from start to end"]
    groups = _groups(r)
    for g, xs in groups.items():
        out.append("  " + _group_title(g, max(groups)))
        for x in xs[:25]:
            lines = textwrap.wrap(f"{x.name}: {x.text}" + (f" [{_state(x)}]" if _state(x) else ""), WIDTH - 9, break_long_words=False, break_on_hyphens=False)
            out += [f"  {x.n:>4}. {lines[0]}"] + [" " * 8 + y for y in lines[1:]]
        if len(xs) > 25:
            out.append(f"        and {len(xs) - 25:,} more. The saved page shows them all.")
    for x in r.notes:
        out += [""] + wrap("Note", x)
    return "\n".join(out)


def to_json(r) -> str:
    return json.dumps(r.to_dict(), indent=2, ensure_ascii=False)


W, H, GX, GY = 236, 60, 62, 20


def _pick(r):
    """The items to draw. A large project shows its problems and slowest chain, with what feeds them."""
    if len(r.items) <= DRAW:
        return r.items, 0
    I, keep = r.items, {}
    rank = lambda x: (x.status != BAD, not x.slowest, x.status != STOPPED, x.status not in ("warning", "retrying"), -x.seconds, x.n)   # noqa: E731
    for x in sorted(I, key=rank):
        for n in [x.n] + x.parents[:3]:
            if len(keep) < DRAW:
                keep[n] = I[n - 1]
    return sorted(keep.values(), key=lambda x: x.n), len(I) - len(keep)


def to_svg(r) -> str:
    """The flow as a picture, from left to right. Lines that pass a column get a place of their own, so they don't cross boxes."""
    items, _ = _pick(r)
    has = {x.n for x in items}
    col, cols, links, pos = {}, {}, [], {}
    for x in items:
        col[x.n] = 1 + max((col[p] for p in x.parents if p in has), default=-1)
    kids = {}
    for x in items:
        for p in x.parents:
            if p in has:
                kids.setdefault(p, []).append(x.n)
    for x in reversed(items):                       # a source sits next to the first thing that uses it
        if not [p for p in x.parents if p in has] and kids.get(x.n):
            col[x.n] = min(col[k] for k in kids[x.n]) - 1
    near = {}
    for x in items:
        cols.setdefault(col[x.n], []).append(x.n)
    for x in items:
        for p in x.parents:
            if p not in has:
                continue
            path = [p]
            for c in range(col[p] + 1, col[x.n]):
                path.append((p, x.n, c))
                cols[c].append(path[-1])
            path.append(x.n)
            links.append((p, x.n, path))
            for a, b in zip(path, path[1:]):
                near.setdefault(a, ([], []))[1].append(b)
                near.setdefault(b, ([], []))[0].append(a)
    C = sorted(cols)
    place = {n: i for c in C for i, n in enumerate(cols[c])}
    for turn in range(6):                           # put linked boxes at a similar height
        for c in C if turn % 2 == 0 else reversed(C):
            side = turn % 2
            cols[c].sort(key=lambda n: (lambda s: sum(place[i] for i in s) / len(s) if s else place[n])(near.get(n, ([], []))[side]))
            place.update({n: i for i, n in enumerate(cols[c])})
    size = lambda n: H if isinstance(n, int) else 6                                    # noqa: E731
    y = {}
    tall = max(sum(size(n) + GY for n in cols[c]) for c in C)
    for c in C:
        top = (tall - sum(size(n) + GY for n in cols[c])) / 2
        for n in cols[c]:
            y[n] = top + size(n) / 2
            top += size(n) + GY
    for turn in range(10):
        for c in C if turn % 2 == 0 else reversed(C):
            want = {n: (lambda s: sum(y[i] for i in s) / len(s) if s else y[n])(near.get(n, ([], []))[turn % 2] or near.get(n, ([], []))[1 - turn % 2]) for n in cols[c]}
            low = None
            for n in cols[c]:
                y[n] = want[n] if low is None else max(want[n], low + size(n) / 2)
                low = y[n] + size(n) / 2 + GY
            shift = sum(want[n] - y[n] for n in cols[c]) / len(cols[c])
            for n in cols[c]:
                y[n] += shift
    base = min(y[n] - size(n) / 2 for n in y) - 16
    c0 = C[0]
    X = lambda n: (col[n] if isinstance(n, int) else n[2])                              # noqa: E731
    for n in y:
        pos[n] = (14 + (X(n) - c0) * (W + GX), y[n] - base)
    width, height = int(max(p[0] for p in pos.values()) + W + 22), int(max(y[n] + size(n) / 2 for n in y) - base + 16)
    by, e, o = {x.n: x for x in items}, html.escape, []
    for a, b, path in links:
        hot = by[a].slowest and by[b].slowest and a in r.slowest_chain and b in r.slowest_chain and r.slowest_chain.index(b) == r.slowest_chain.index(a) + 1
        x0, y0 = pos[a][0] + W, pos[a][1]
        d = f"M{x0:.0f} {y0:.0f}"
        for n in path[1:]:
            x1, y1 = pos[n]
            end = isinstance(n, int)
            x2 = x1 - (6 if end else 0)
            m = (x0 + x2) / 2
            d += f"C{m:.0f} {y0:.0f} {m:.0f} {y1:.0f} {x2:.0f} {y1:.0f}"
            if not end:
                d += f"H{x1 + W:.0f}"
                x0, y0 = x1 + W, y1
        o.append(f'<path class="{"mv" if hot else "ln"}{" off" if by[b].status == STOPPED else ""}" d="{d}" marker-end="url(#ar)"/>')
    for x in items:
        a, b = pos[x.n][0], pos[x.n][1] - H / 2
        cls = "wh" if x.status == BAD or "failed" in x.result else "no" if x.status in (STOPPED, "skipped") else "wm" if x.status in ("warning", "retrying") else ""
        colour = {"source": "a", "seed": "a", "use": "e", "snapshot": "d"}.get(x.kind, "f" if x.status in ("done", "warning") else "g")
        o.append(f'<a href="#s{x.n}"><g class="bx k{colour} {cls}"><title>{e(x.name)}. {e(x.text)} {e(_state(x))}</title><rect x="{a:.0f}" y="{b:.0f}" width="{W}" height="{H}" rx="10"/>'
                 f'<text x="{a + 12:.0f}" y="{b + 25:.0f}" class="t">{x.n}. {e(short(x.name, 25))}</text><text x="{a + 12:.0f}" y="{b + 44:.0f}" class="u">{e(short(_state(x) or KIND[x.kind], 34))}</text>'
                 + (f'<circle cx="{a + W - 4:.0f}" cy="{b + 4:.0f}" r="10"/><text x="{a + W - 4:.0f}" y="{b + 9:.0f}" class="ex">!</text>' if cls in ("wh", "wm") else "") + "</g></a>")
    return (f'<svg viewBox="0 0 {width} {height}" style="width:100%;min-width:{width * .72:.0f}px;max-width:{width}px;height:auto" role="img" aria-label="Picture of the flow, from what starts first on the left to the end on the right">'
            '<defs><marker id="ar" viewBox="0 0 8 8" refX="6" refY="4" markerUnits="userSpaceOnUse" markerWidth="12" markerHeight="12" orient="auto"><path d="M0 0L8 4L0 8z" class="ah"/></marker></defs>' + "".join(o) + "</svg>")


CODE = r"<code>\1</code>"
MORE_CSS = """.no rect{stroke-dasharray:5 4;fill:var(--soft)}.no text{opacity:.75}.off{stroke-dasharray:5 4}.bad{color:var(--red);font-weight:600}svg{margin:0 auto}"""


def to_html(r) -> str:
    e = html.escape
    fs = "".join(f'<section class="f {f.level}"><div class="lv">{LEVEL[f.level]}</div><h3>{e(f.title)}</h3><p>{e(f.why)}</p><b>How to fix it</b><ol>{"".join("<li>" + re.sub("`([^`]+)`", CODE, e(x)) + "</li>" for x in f.fix)}</ol>'
                 f'<p class="m"><b>How to check:</b> {e(f.check)} See ' + ", ".join(f'<a href="#s{i}">{e(r.items[i - 1].name)}</a>' for i in f.steps[:8]) + ".</p></section>" for f in r.findings) \
        or "<p>Nothing stands out. Everything that ran worked.</p>"
    st, groups = [], _groups(r)
    for g, xs in groups.items():
        st.append(f'<h3 class="sg">{_group_title(g, max(groups))}</h3><ol class="st">')
        for x in xs:
            s = _state(x)
            frm = f" Comes after {e(words([r.items[p - 1].name for p in x.parents], 6))}." if x.parents else ""
            st.append(f'<li id="s{x.n}"><span class="no">{x.n}</span><div><b>{e(x.name)}</b>{e(x.text)}' + (f'<br><span class="{"bad" if x.status == BAD or "failed" in x.result else "m"}">{e(s)}.</span>' if s else "")
                      + (f" {e(x.why)}" if x.why and x.status == "skipped" else "") + f"<br><small>{KIND[x.kind]}.{frm}</small></div></li>")
        st.append("</ol>")
    left = _pick(r)[1]
    title = _what(r) + (f": {r.name}" if r.name else "")
    key = "".join(f'<span><i style="background:{c}"></i>{t}</span>' for c, t in ((("#8db4e2", "Source or seed"),) if r.source == "dbt" else ()) + (("#86c593", "Done"), ("#d0342c", "Failed, or a check failed"), ("#c3ccd9", "Dashed: didn't run"), ("#d98e04", "Thick line: slowest chain")))
    chain = f'<h2>The slowest chain</h2><p>{e(_chain(r))}</p>' if _chain(r) else ""
    return (f'<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{e(title)}</title><style>{CSS}{MORE_CSS}</style></head><body><main>'
            f'<h1>{e(title)}</h1><p class="big">{e(r.headline)}</p><h2>What to fix</h2>{fs}<h2>The picture</h2><p class="m">Data flows from left to right. Scroll sideways to see more, and select a box to read about it.</p>'
            f'<div class="pic">{to_svg(r)}</div><div class="key">{key}</div>' + (f'<p class="m">This project is large, so the picture leaves out {left:,} items that have no problem. The story below has everything.</p>' if left else "") + chain +
            f'<h2>The story, from start to end</h2><p class="m">Items in one step don\'t need each other, so they can run at the same time.</p>{"".join(st)}' + ("<h2>Notes</h2>" + "".join(f"<p>{e(x)}</p>" for x in r.notes) if r.notes else "") +
            '<p class="m" style="margin-top:34px">Made on your own computer by PipeHawk, with fixed rules and no AI.</p></main></body></html>')
