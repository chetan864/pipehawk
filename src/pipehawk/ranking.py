"""Which dbt models make the run slow: `pipehawk rank`.

Free core: ranks models by run time in the latest run and finds the slowest chain (the chain of
models that decides how long the whole run takes). PipeHawk Pro adds cost, slow-down trends
and a suggested fix per model through hooks.add_rank_enricher.

Reads manifest.json and run_results.json from the customer's own disk. Opens no network
connection and changes nothing in the dbt project.
"""
from __future__ import annotations

import glob
import html
import json
import math
import os
from dataclasses import asdict, dataclass, field


class ArtifactError(Exception):
    pass


@dataclass
class Model:
    unique_id: str
    name: str
    package: str = ""
    path: str = ""
    materialized: str = ""
    incremental_strategy: str = ""
    unique_key: object = None
    raw_code: str = ""
    depends_on: list = field(default_factory=list)
    children: list = field(default_factory=list)
    exposures: list = field(default_factory=list)
    tests: int = 0


@dataclass
class RunTiming:
    unique_id: str
    status: str
    execution_time: float
    run_at: str
    query_id: str = ""
    bytes_billed: float | None = None
    time_unreadable: bool = False


@dataclass
class ModelStats:
    unique_id: str
    name: str
    materialized: str
    status: str
    latest_time: float
    share_of_time: float = 0.0
    downstream: int = 0
    on_critical_path: bool = False
    path: str = ""
    # filled by PipeHawk Pro
    median_time: float | None = None
    runs: int = 1
    slower_ratio: float | None = None
    cost_latest: float | None = None
    cost_how: str = ""
    cost_total: float | None = None
    suggestions: list = field(default_factory=list)


@dataclass
class RankReport:
    models: list
    total_time: float
    critical_path: list
    critical_path_seconds: float
    runs_read: int
    run_dates: list
    total_cost: float | None = None
    notes: list = field(default_factory=list)
    pro: bool = False


# ---------- reading dbt artifacts ----------

def _load_json(path: str) -> dict:
    try:
        with open(path, "rb") as fh:
            data = json.loads(fh.read())
        if not isinstance(data, dict):
            raise ArtifactError(f"{path} doesn't look like a dbt file: it holds a {type(data).__name__}, not named sections")
        return data
    except UnicodeDecodeError:
        raise ArtifactError(f"{path} isn't readable text") from None
    except FileNotFoundError:
        raise ArtifactError(f"File not found: {path}") from None
    except json.JSONDecodeError as exc:
        raise ArtifactError(f"{path} is not valid JSON ({exc.msg} at line {exc.lineno})") from None


def _dict(v) -> dict:
    return v if isinstance(v, dict) else {}


def _parents(node) -> list:
    dep = _dict(_dict(node).get("depends_on")).get("nodes")
    return [d for d in dep if isinstance(d, str)] if isinstance(dep, list) else []


def load_manifest(path: str) -> dict:
    data = _load_json(path)
    nodes = data.get("nodes") or {}
    if not isinstance(nodes, dict):
        raise ArtifactError(f"{path} has no 'nodes' section; is it a dbt manifest.json?")
    models = {}
    for uid, node in nodes.items():
        if not isinstance(node, dict) or node.get("resource_type") != "model":
            continue
        cfg = _dict(node.get("config"))
        dep = _parents(node)
        models[uid] = Model(
            unique_id=uid, name=str(node.get("name") or uid.split(".")[-1]),
            package=str(node.get("package_name") or ""),
            path=str(node.get("original_file_path") or node.get("path") or ""),
            materialized=str(cfg.get("materialized") or ""),
            incremental_strategy=str(cfg.get("incremental_strategy") or ""),
            unique_key=cfg.get("unique_key"),
            raw_code=str(node.get("raw_code") or node.get("raw_sql") or ""),
            depends_on=[d for d in dep if isinstance(d, str)])
    for uid, m in models.items():
        for parent in m.depends_on:
            if parent in models:
                models[parent].children.append(uid)
    for node in nodes.values():
        if isinstance(node, dict) and node.get("resource_type") == "test":
            for parent in _parents(node):
                if parent in models:
                    models[parent].tests += 1
    for eid, exp in _dict(data.get("exposures")).items():
        for parent in _parents(exp):
            if parent in models:
                models[parent].exposures.append(eid)
    return models


def _num(v):
    try:
        n = float(v) if v is not None else None
        return n if n is None or math.isfinite(n) and n >= 0 else None
    except (TypeError, ValueError):
        return None


def load_run_results(path: str) -> list:
    data = _load_json(path)
    results = data.get("results")
    if not isinstance(results, list):
        raise ArtifactError(f"{path} has no 'results' list; is it a dbt run_results.json?")
    run_at = _dict(data.get("metadata")).get("generated_at")
    if not run_at:
        import datetime as dt
        run_at = dt.datetime.fromtimestamp(os.path.getmtime(path), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out = []
    for r in results:
        if not isinstance(r, dict) or not str(r.get("unique_id", "")).startswith("model."):
            continue
        ar = _dict(r.get("adapter_response"))
        out.append(RunTiming(unique_id=r["unique_id"], status=str(r.get("status") or ""),
                             execution_time=_num(r.get("execution_time")) or 0.0, run_at=str(run_at),
                             query_id=str(ar.get("query_id") or ar.get("job_id") or ""),
                             bytes_billed=_num(ar.get("bytes_billed")),
                             time_unreadable=r.get("execution_time") is not None and _num(r["execution_time"]) is None))
    return out


def find_run_results(paths: list) -> list:
    found = []
    for p in paths:
        if os.path.isdir(p):
            found += glob.glob(os.path.join(p, "**", "*run_results*.json"), recursive=True)
        elif any(ch in p for ch in "*?["):
            found += glob.glob(p, recursive=True)
        elif os.path.exists(p):
            found.append(p)
        else:
            raise ArtifactError(f"Not found: {p}")
    found = sorted(set(found))
    if not found:
        raise ArtifactError("No run_results.json found. Run `dbt run` or `dbt build` first.")
    return found


def locate(dbt_path: str):
    """A dbt project or target folder -> (manifest.json, run_results.json)."""
    for folder in (os.path.join(dbt_path, "target"), dbt_path):
        man = os.path.join(folder, "manifest.json")
        if os.path.isfile(man):
            return man, os.path.join(folder, "run_results.json")
    raise ArtifactError(f"No manifest.json in {dbt_path} or {os.path.join(dbt_path, 'target')}.")


# ---------- ranking ----------

def critical_path(models: dict, seconds: dict):
    """Longest chain through the model graph, weighted by run time."""
    ids = [u for u in models if u in seconds]
    idset = set(ids)
    indeg = {u: sum(1 for p in models[u].depends_on if p in idset) for u in ids}
    order, queue = [], [u for u in ids if indeg[u] == 0]
    while queue:
        u = queue.pop()
        order.append(u)
        for c in models[u].children:
            if c in idset:
                indeg[c] -= 1
                if indeg[c] == 0:
                    queue.append(c)
    best, prev = {}, {}
    for u in order:
        parents = [p for p in models[u].depends_on if p in best]
        if parents:
            p = max(parents, key=lambda x: best[x])
            best[u], prev[u] = best[p] + seconds[u], p
        else:
            best[u], prev[u] = seconds[u], None
    if not best:
        return [], 0.0
    end = max(best, key=lambda x: best[x])
    chain, cur = [], end
    while cur:
        chain.append(cur)
        cur = prev[cur]
    return list(reversed(chain)), best[end]


def _in_a_loop(models: dict, seconds: dict) -> list:
    """Models that depend on each other in a circle. dbt refuses these, so the manifest is odd or edited."""
    left = {u for u in models if u in seconds}
    while True:                       # peel off models with no parent, then with no child, until only circles are left
        out = {u for u in left if not any(p in left for p in models[u].depends_on) or not any(c in left for c in models[u].children)}
        if not out:
            return sorted(left)
        left -= out


class RankContext:
    """Everything an add-on needs to enrich a report: the models and every run read."""

    def __init__(self, models: dict, runs: list):
        self.models = models
        self.runs = runs            # oldest first, each a list of RunTiming


def analyze(manifest_path: str, run_paths: list):
    """Returns (RankReport, RankContext). The report ranks the latest run by time."""
    models = load_manifest(manifest_path)
    runs, notes = [], []
    for f in find_run_results(run_paths):
        try:
            rr = load_run_results(f)
        except ArtifactError as exc:
            notes.append(str(exc))
            continue
        if rr:
            runs.append(rr)
    if not runs:
        raise ArtifactError("The run_results files hold no model results.")
    runs.sort(key=lambda r: r[0].run_at)
    latest = {t.unique_id: t for t in runs[-1]}
    secs = {u: t.execution_time for u, t in latest.items()}
    total = sum(secs.values())
    missing = [u for u in latest if u not in models]
    if missing:
        notes.append(f"{len(missing)} models in the run results are not in the manifest (an older manifest?).")
    chain, chain_s = critical_path(models, secs)
    bad = [t.unique_id.split(".")[-1] for t in latest.values() if t.time_unreadable]
    if bad:
        notes.append(f"{len(bad)} model(s) have a run time that isn't a number, counted here as 0: {', '.join(bad[:5])}.")
    loop = _in_a_loop(models, secs)
    if loop:
        notes.append("These models depend on each other, so the slowest chain can't be worked out through them: "
                     + ", ".join(u.split(".")[-1] for u in loop[:8]) + ".")
    on_chain = set(chain)
    stats = []
    for uid, t in latest.items():
        m = models.get(uid)
        stats.append(ModelStats(
            unique_id=uid, name=m.name if m else uid.split(".")[-1], materialized=m.materialized if m else "",
            status=t.status, latest_time=t.execution_time, share_of_time=(t.execution_time / total) if total else 0.0,
            downstream=len(m.children) if m else 0, on_critical_path=uid in on_chain, path=m.path if m else ""))
    stats.sort(key=lambda s: -s.latest_time)
    rep = RankReport(models=stats, total_time=total, critical_path=chain, critical_path_seconds=chain_s,
                     runs_read=len(runs), run_dates=[r[0].run_at for r in runs], notes=notes)
    return rep, RankContext(models, runs)


# ---------- reports ----------

def _s(sec) -> str:
    if sec is None:
        return ""
    if sec >= 3600:
        return f"{sec / 3600:.1f}h"
    if sec >= 60:
        return f"{sec / 60:.1f}m"
    return f"{sec:.1f}s"


def _c(v) -> str:
    return "" if v is None else (f"{v:,.2f}" if v >= 0.01 else f"{v:.4f}")


PRO_LINE = ("Cost per model, slow-down trends and a suggested fix for each model come with PipeHawk Pro: "
            "https://chetan864.github.io/pipehawk/")


def to_text(rep: RankReport, top: int = 15) -> str:
    head = (f"Ranked {len(rep.models)} dbt models. Latest run: {_s(rep.total_time)} of model time")
    if rep.total_cost is not None:
        head += f", cost {_c(rep.total_cost)}"
    lines = [head + "."]
    if rep.critical_path:
        lines.append(f"Slowest chain ({_s(rep.critical_path_seconds)}): "
                     + " -> ".join(u.split(".")[-1] for u in rep.critical_path))
    lines.append("")
    hdr = f"{'#':>3}  {'model':<34} {'time':>7} {'share':>6}"
    if rep.pro:
        hdr += f" {'usual':>7}"
    if rep.total_cost is not None:
        hdr += f" {'cost':>10}"
    hdr += "  " + ("top suggestion" if rep.pro else "note")
    lines.append(hdr)
    for i, m in enumerate(rep.models[:top], 1):
        row = f"{i:>3}  {m.name[:34]:<34} {_s(m.latest_time):>7} {m.share_of_time * 100:>5.1f}%"
        if rep.pro:
            row += f" {_s(m.median_time):>7}"
        if rep.total_cost is not None:
            row += f" {_c(m.cost_latest):>10}"
        if rep.pro:
            row += "  " + (m.suggestions[0]["title"] if m.suggestions else "-")
        else:
            row += "  " + ("slowest chain" if m.on_critical_path else ("failed" if m.status in ("error", "fail", "runtime error", "partial success") else ""))
        lines.append(row.rstrip())
    if len(rep.models) > top:
        lines.append(f"... {len(rep.models) - top} more in the HTML or JSON report.")
    lines += [""] + [n for n in rep.notes]
    if not rep.pro:
        lines.append(PRO_LINE)
    lines.append(("Suggestions only. " if rep.pro else "") + "Nothing in your dbt project was changed, and nothing left your machine.")
    return "\n".join(x for x in lines if x is not None).replace("\n\n\n", "\n\n")


def to_json(rep: RankReport) -> str:
    return json.dumps(asdict(rep), indent=2, default=str)


_CSS = """body{font:14px/1.5 system-ui,sans-serif;margin:24px;color:#1b1f24;background:#fff}
h1{font-size:20px}table{border-collapse:collapse;width:100%}th,td{padding:6px 8px;border-bottom:1px solid #e3e6ea;text-align:left;vertical-align:top}
th{background:#f5f7f9}td.n{text-align:right;white-space:nowrap}.bar{background:#2f6fdb;height:8px;border-radius:4px}
.sug{margin:2px 0}.sug b{font-weight:600}.muted{color:#5b6570}.chain{background:#f5f7f9;padding:8px 10px;border-radius:6px}
.tag{display:inline-block;font-size:12px;padding:0 6px;border-radius:8px;background:#fde7c8;margin-left:4px}
@media (prefers-color-scheme:dark){body{background:#15181c;color:#e6e9ee}th,.chain{background:#22272e}td,th{border-color:#30363d}.muted{color:#9aa4ae}}"""


def to_html(rep: RankReport, title: str = "PipeHawk: slowest dbt models") -> str:
    e = html.escape
    cost_on = rep.total_cost is not None
    maxt = max((m.latest_time for m in rep.models), default=1) or 1
    rows = []
    for i, m in enumerate(rep.models, 1):
        tags = ('<span class="tag">slowest chain</span>' if m.on_critical_path else "") + \
               ('<span class="tag">failed</span>' if m.status in ("error", "fail", "runtime error", "partial success") else "")
        sug = ""
        if rep.pro:
            sug = "<td>" + ("".join(
                f'<div class="sug"><b>{e(s["title"])}:</b> {e(s["why"])} <span class="muted">Try: {e(s["fix"])}</span></div>'
                for s in m.suggestions) or '<span class="muted">No suggestion</span>') + "</td>"
        usual = f"<td class='n'>{e(_s(m.median_time))} ({m.runs})</td>" if rep.pro else ""
        cost = f"<td class='n'>{e(_c(m.cost_latest))}</td>" if cost_on else ""
        rows.append(
            f"<tr><td class='n'>{i}</td><td><b>{e(m.name)}</b>{tags}<br><span class='muted'>{e(m.materialized or '?')} · {e(m.path)}</span></td>"
            f"<td class='n'>{e(_s(m.latest_time))}<div class='bar' style='width:{max(2, int(m.latest_time / maxt * 100))}%'></div></td>"
            f"<td class='n'>{m.share_of_time * 100:.1f}%</td>{usual}{cost}{sug}</tr>")
    heads = "<th>#</th><th>Model</th><th>Time</th><th>Share</th>" + \
            ("<th>Usual (runs)</th>" if rep.pro else "") + ("<th>Cost</th>" if cost_on else "") + \
            ("<th>Suggested fixes</th>" if rep.pro else "")
    chain = " &rarr; ".join(e(u.split(".")[-1]) for u in rep.critical_path) or "n/a"
    total = f"{_s(rep.total_time)} of model time" + (f", cost {e(_c(rep.total_cost))}" if cost_on else "")
    notes = "".join(f"<p class='muted'>{e(n)}</p>" for n in rep.notes)
    upsell = "" if rep.pro else f"<p class='muted'>{e(PRO_LINE)}</p>"
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>{e(title)}</title><style>{_CSS}</style></head><body>
<h1>{e(title)}</h1>
<p>{len(rep.models)} models from {rep.runs_read} run(s). Latest run: {total}.</p>
<p class="chain"><b>Slowest chain ({e(_s(rep.critical_path_seconds))}):</b> {chain}</p>
{notes}
<table><thead><tr>{heads}</tr></thead><tbody>{''.join(rows)}</tbody></table>
{upsell}<p class="muted">Nothing in your dbt project was changed, and nothing left your machine.</p>
</body></html>"""
