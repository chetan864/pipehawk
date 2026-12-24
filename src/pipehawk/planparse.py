"""Reads a Spark physical plan as Spark prints it: df.explain() in any mode, Spark SQL's EXPLAIN, the Spark UI's
"Details" text, or a Spark event log. Opens no network connection and never runs the query."""
from __future__ import annotations

import gzip
import json
import os
import re
from dataclasses import dataclass, field

MAX_TEXT = 5_000_000
MAX_NODES = 3000


class PlanError(ValueError):
    pass


@dataclass
class Node:
    op: str                    # Spark's name for the operator, without its arguments
    args: str = ""             # what follows the name in simple mode
    fields: dict = field(default_factory=dict)      # "Keys", "Condition" and so on in formatted mode
    children: list = field(default_factory=list)
    subs: list = field(default_factory=list)        # subqueries this operator waits for
    num: int = 0               # Spark's own number in formatted mode
    size: float = 0            # bytes and rows, known only after the query has run
    rows: int = -1


@dataclass
class Query:
    id: int
    text: str
    description: str = ""
    seconds: float = -1
    failed: bool = False


_LEAD = re.compile(r"^(?:(?!:- )[ :])*(?:[+:]- )?")
_CODEGEN = re.compile(r"^\*\s*(?:\(\d+\)\s*)?")
_NUMBER = re.compile(r"\s*\((\d+)\)(?:, Statistics\((.*)\))?\s*$")
_STATS = re.compile(r", Statistics\((.*?)\)")
_HEAD = re.compile(r"^== (Final|Current|Initial) Plan ==$")
_FIELD = re.compile(r"^([A-Z][A-Za-z ]{1,40}?)\s*(?:\[\d+\])?\s*: ?(.*)$")
_UNIT = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40, "PiB": 2**50}
_ROOT = re.compile(r"^(?:\*\s*(?:\(\d+\)\s*)?)?[A-Z][A-Za-z]+")


def _stats(node, text):
    m = re.search(r"sizeInBytes=([\d.]+) ([KMGTP]i)?B", text or "")
    if m:
        node.size = float(m[1]) * _UNIT[(m[2] or "") + "B"]
    m = re.search(r"rowCount=([\d.]+)(?:E\+?(\d+))?", text or "")
    if m:
        node.rows = int(float(m[1]) * 10 ** int(m[2] or 0))


def _node(text):
    text = _CODEGEN.sub("", text.strip())
    n = Node("")
    m = _NUMBER.search(text)
    if m:
        n.num = int(m[1])
        _stats(n, m[2])
        text = text[:m.start()]
    else:
        m = _STATS.search(text)
        if m:
            _stats(n, m[1])
            text = text[:m.start()] + text[m.end():]
    m = re.match(r"(?:FileScan|BatchScan|Scan|HiveTableScan|InMemoryTableScan|ReusedSubquery|Subquery|SubqueryBroadcast|"
                 r"ReusedExchange|Execute|[A-Za-z][A-Za-z0-9]*)", text)
    if not m:
        n.op = text[:60]
        return n
    n.op, n.args = m[0], text[m.end():].strip()
    return n


def _tree(lines):
    """The tree Spark draws with "+-" and ":-". A node's parent is the nearest line above that starts further left."""
    root, stack, count = None, [], 0
    for line in lines:
        lead = _LEAD.match(line).end()
        text = line[lead:].rstrip()
        if not text:
            continue
        h = _HEAD.match(text)
        if h:             # Spark draws these headings, and what is under them, without the lines of an outer tree
            while stack and not (stack[-1][1].op == "AdaptiveSparkPlan" and stack[-1][0] <= lead):
                stack.pop()
            if not stack:
                continue
            stack[-1] = (min(stack[-1][0], lead - 1), stack[-1][1])
            n = Node(h[1] + "Plan")
            stack[-1][1].children.append(n)
            stack.append((lead - .5, n))
            continue
        n = _node(text)
        count += 1
        if count > MAX_NODES:
            raise PlanError(f"this plan has more than {MAX_NODES:,} steps. Explain one part of the query at a time")
        while stack and stack[-1][0] >= lead:
            stack.pop()
        if stack:
            p = stack[-1][1]
            (p.subs if n.op in ("Subquery", "ReusedSubquery", "SubqueryBroadcast") else p.children).append(n)
        elif root is None:
            root = n
        else:
            break             # a second tree: not part of this plan
        stack.append((lead, n))
    return root


def _clean(n):
    """Keep only the plan that ran (or will run), not the first draft that adaptive execution replaced."""
    todo = [n]
    while todo:
        x = todo.pop()
        for g in ("children", "subs"):
            kids = []
            for k in getattr(x, g):
                if k.op == "InitialPlan" and any(c.op in ("FinalPlan", "CurrentPlan") for c in getattr(x, g)):
                    continue
                kids += k.children if k.op in ("FinalPlan", "CurrentPlan", "InitialPlan") else [k]
            setattr(x, g, kids)
            todo += kids
    return n


def _walk(n):
    todo, seen = [n], set()
    while todo:
        x = todo.pop()
        if id(x) in seen:
            continue
        seen.add(id(x))
        yield x
        todo += x.children + x.subs


def _details(lines):
    out, cur, last = {}, None, None
    for line in lines:
        m = re.match(r"^\((\d+)\) \S", line)
        if m:
            cur = out.setdefault(int(m[1]), {})
            last = None
            continue
        if cur is None:
            continue
        m = _FIELD.match(line)
        if m:
            last = m[1].strip()
            cur[last] = m[2].strip()
        elif not line.strip():
            last = None
        elif last:                        # a value that itself holds a line break
            cur[last] += " " + line.strip()
    return out


def parse(text: str) -> Node:
    """The physical plan as a tree. Raises PlanError with a plain reason when there is none."""
    if not text or not text.strip():
        raise PlanError("the plan is empty. Paste the output of df.explain()")
    if len(text) > MAX_TEXT:
        raise PlanError("this file is over 5 MB. Save only the output of df.explain(), or pass a Spark event log with --event-log")
    lines = text.lstrip("\ufeff").replace("\r\n", "\n").replace("\t", "    ").split("\n")
    # inside a log or a notebook export, every line can carry the same quoting or spaces in front
    at = next((i for i, x in enumerate(lines) if x.strip().startswith("== Physical Plan ==")), None)
    if at is None:
        at = next((i for i, x in enumerate(lines[:-1]) if _ROOT.match(x.strip()) and re.match(r"^\s*[+:]- ", lines[i + 1])), None)
        if at is None:
            one = [x for x in lines if x.strip()]
            if len(one) == 1 and re.match(r"\s*(\*\(\d+\) )?(LocalTableScan|FileScan|BatchScan|Range|Scan|InMemoryTableScan)\b", one[0]):
                at = lines.index(one[0]) - 1
            elif "== Parsed Logical Plan ==" in text or "== Optimized Logical Plan ==" in text:
                raise PlanError("this has only the logical plan. PipeHawk needs the part that starts with == Physical Plan ==")
            else:
                raise PlanError("no Spark plan found. Save the output of df.explain(\"formatted\"), which starts with == Physical Plan ==")
        else:
            at -= 1
    body = lines[at + 1:]
    first = next((x for x in body if x.strip()), "")
    pad = len(first) - len(first.lstrip())
    if pad:
        body = [x[pad:] if not x[:pad].strip() else x for x in body]
    tree, rest = [], []
    for i, x in enumerate(body):
        if not x.strip() and tree or re.match(r"^== (?!Final|Current|Initial)", x):
            rest = body[i:]
            break
        tree.append(x)
    root = _tree(tree)
    if root is None:
        raise PlanError("the physical plan is empty")
    if root.num:
        parts = re.split(r"(?m)^===== Subqueries =====\s*$", "\n".join(rest), maxsplit=1)
        info = _details(rest)
        by_num = {n.num: n for n in _walk(root)}
        done = set()
        for m in re.finditer(r"(?m)^Subquery:\d+ Hosting operator id = (\d+) Hosting Expression = (.*)$", parts[1] if len(parts) > 1 else ""):
            block = parts[1][m.end():].lstrip("\n").split("\n\n", 1)[0].split("\n")
            sub = _tree(block)
            host = by_num.get(int(m[1]))
            if sub is None or host is None or sub.num in done or m[2].startswith("Reused"):
                continue
            done.add(sub.num)
            wrap = Node("Subquery", m[2], children=[sub])
            host.subs.append(wrap)
            for n in _walk(sub):
                by_num.setdefault(n.num, n)
        for n in _walk(root):
            n.fields = info.get(n.num, {})
    return _clean(root)


# ---------- event logs ----------

def _open(path):
    if path.endswith((".zstd", ".zst", ".lz4", ".snappy", ".lzf")):
        raise PlanError(f"{os.path.basename(path)} is compressed in a way PipeHawk can't read. Unpack it first, or set "
                        "spark.eventLog.compression.codec to zstd and unpack with: zstd -d")
    return gzip.open(path, "rt", encoding="utf-8", errors="replace") if path.endswith(".gz") else open(path, encoding="utf-8", errors="replace")


def event_log(path) -> list:
    """Every SQL query in one application's event log, slowest first. Reads line by line, so a large log is fine."""
    if os.path.isdir(path):
        parts = sorted((f for f in os.listdir(path) if re.match(r"events_\d+", f)), key=lambda f: int(re.match(r"events_(\d+)", f)[1]))
        if not parts:
            raise PlanError(f"{path} is a folder without event files. Give one application's log, not the folder above it")
        files = [os.path.join(path, f) for f in parts]
    elif os.path.isfile(path):
        files = [path]
    else:
        raise PlanError(f"no event log at {path}")
    found, start, any_event = {}, {}, False
    for f in files:
        try:
            with _open(f) as fh:
                for line in fh:
                    if '"Event"' not in line[:20]:
                        continue
                    any_event = True
                    if "SQLExecutionStart" not in line[:120] and "SQLAdaptiveExecutionUpdate" not in line[:120] and "SQLExecutionEnd" not in line[:120]:
                        continue
                    try:
                        e = json.loads(line)
                        i, kind = int(e["executionId"]), e["Event"].rsplit(".", 1)[-1]
                    except (ValueError, KeyError, TypeError):
                        continue
                    if kind == "SparkListenerSQLExecutionEnd":
                        if i in found and i in start and isinstance(e.get("time"), (int, float)):
                            found[i].seconds = max(0.0, (e["time"] - start[i]) / 1000)
                            found[i].failed = bool(e.get("errorMessage"))
                        continue
                    plan = e.get("physicalPlanDescription")
                    if not isinstance(plan, str):
                        continue
                    if kind == "SparkListenerSQLExecutionStart":
                        found[i] = Query(i, plan, str(e.get("description") or "")[:300])
                        if isinstance(e.get("time"), (int, float)):
                            start[i] = e["time"]
                    elif i in found:
                        found[i].text = plan               # the last update is the plan that really ran
        except (EOFError, gzip.BadGzipFile):
            pass                                            # still being written, or cut short: use what is there
    if not found:
        raise PlanError(f"{path} has no SQL or DataFrame queries" if any_event else f"{path} doesn't look like a Spark event log")
    return sorted(found.values(), key=lambda q: (-q.seconds, q.id))
