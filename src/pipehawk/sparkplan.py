"""`pipehawk plan`: a Spark physical plan in plain English, with a picture and the first thing to fix.

Rules only: no AI is called, nothing is sent out and the query is never run. A plan shows what Spark will do, not how
much data flows through it, so findings say "may" unless the plan came from a finished run with real sizes."""
from __future__ import annotations

import html
import json
import re
from dataclasses import asdict, dataclass, field

from .pii import clean
from .planparse import Node, PlanError, parse

HIDE = {"AdaptiveSparkPlan", "ColumnarToRow", "RowToColumnar", "InputAdapter", "WholeStageCodegen", "ShuffleQueryStage", "BroadcastQueryStage",
        "ResultQueryStage", "TableCacheQueryStage", "AQEShuffleRead", "CustomShuffleReader", "SubqueryAdaptiveBroadcast",
        "DeserializeToObject", "SerializeFromObject", "CollectMetrics", "InMemoryRelation", "ResultStage", "ShuffleMapStage",
        "ColumnarExchange_", "AdaptiveSparkPlanExec", "VeloxColumnarToRow", "NativeColumnarToRow", "ColumnarToCarrierRow", "InputIteratorTransformer"}
SMALL = 50 * 2**20                    # a side this small is usually worth sending to every machine
BIG = 2**30
LEVELS = {"high": 0, "medium": 1, "low": 2}


@dataclass
class Step:
    n: int
    kind: str                         # read, filter, columns, join, shuffle, send, group, sort, rank, python, limit, write, combine, other
    title: str
    text: str
    op: str                           # Spark's own name, so it can be found in the Spark UI
    stage: int = 0
    inputs: list = field(default_factory=list)
    rows: int = -1
    size: float = 0


@dataclass
class Finding:
    id: str
    level: str
    title: str
    why: str
    fix: list
    check: str
    steps: list


@dataclass
class PlanReport:
    headline: str
    steps: list
    findings: list
    shuffles: int
    stages: int
    ran: bool                         # the plan came from a finished run
    notes: list = field(default_factory=list)
    name: str = ""
    seconds: float = -1

    def to_dict(self) -> dict:
        return asdict(self)

    def __str__(self) -> str:
        return to_text(self)

    def _repr_html_(self) -> str:     # shown by Jupyter and Databricks notebooks
        return f'<iframe style="width:100%;height:760px;border:0" srcdoc="{html.escape(to_html(self), quote=True)}"></iframe>'


# ---------- turning Spark's expressions into words ----------

def _split(text, seps=(",",)):
    """Split at top level only: not inside brackets."""
    out, depth, cur, i = [], 0, "", 0
    while i < len(text):
        ch = text[i]
        depth += ch in "([{"
        depth -= ch in ")]}"
        hit = next((s for s in seps if depth == 0 and text.startswith(s, i)), None)
        if hit:
            out.append(cur.strip())
            cur, i = "", i + len(hit)
            continue
        cur += ch
        i += 1
    return [x for x in out + [cur.strip()] if x]


def _unwrap(t):
    t = t.strip()
    while t.startswith("(") and t.endswith(")"):
        depth = 0
        for i, ch in enumerate(t):
            depth += (ch == "(") - (ch == ")")
            if depth == 0 and i < len(t) - 1:
                return t
        t = t[1:-1].strip()
    return t


def plain(t) -> str:
    t = re.sub(r"(?:Reused)?Subquery (?:Subquery )?(?:scalar-)?subquery#[\d.]*,? ?(?:\[id=#\d+\])?", "the subquery's result", t or "")
    t = re.sub(r"#\d+L?\b", "", t)
    t = re.sub(r"\bspark_catalog\.", "", t)
    return _unwrap(re.sub(r"\s+", " ", t)).strip()


def short(t, n=150) -> str:
    return t if len(t) <= n else t[:n - 1].rstrip() + "…"


def _condition(t) -> str:
    """A filter without the null checks Spark adds by itself."""
    parts, todo = [], [t or ""]
    while todo:
        x = _unwrap(todo.pop())
        bits = _split(x, (" AND ",))
        if len(bits) > 1:
            todo += reversed(bits)
        elif x and not re.fullmatch(r"isnotnull\([^()]*\)", x):
            parts.append(plain(x))
    return " and ".join(dict.fromkeys(parts))


def _list(t) -> list:
    """[a#1, b#2] -> [a, b]"""
    t = (t or "").strip()
    if t.startswith("[") and t.endswith("]"):
        t = t[1:-1]
    return [plain(x) for x in _split(t)]


def words(items, most=3) -> str:
    items = [x for x in items if x]
    if not items:
        return ""
    more = len(items) - most
    shown = [short(x, 60) for x in items[:most]]
    if more > 0:
        return ", ".join(shown) + f" and {more} more"
    return shown[0] if len(shown) == 1 else ", ".join(shown[:-1]) + " and " + shown[-1]


def count(n, one, many=None) -> str:
    return f"{n:,} {one if n == 1 else many or one + 's'}"


def times(n) -> str:
    return {1: "once", 2: "twice"}.get(n, f"{n:,} times")


def human(b) -> str:
    for u in ("B", "KB", "MB", "GB", "TB"):
        if b < 1024 or u == "TB":
            return f"{b:.0f} {u}" if b >= 10 or u == "B" else f"{b:.1f} {u}"
        b /= 1024
    return ""


# ---------- one operator at a time ----------

def _base(op) -> str:
    """Photon, Comet and Gluten rename Spark's operators. The meaning stays the same."""
    op = re.sub(r"^(Photon|Comet|Columnar|Velox|Native|CHNative)(?=[A-Z])", "", op)
    op = re.sub(r"(ExecTransformer|Transformer|Exec)$", "", op)
    return {"ShuffleExchangeSink": "Exchange", "ShuffleExchangeSource": "", "ShuffleExchange": "Exchange", "GroupingAgg": "HashAggregate", "Agg": "HashAggregate",
            "HashAggregateBase": "HashAggregate", "BroadcastExchange": "BroadcastExchange", "TopK": "TakeOrderedAndProject"}.get(op, op)


def _side(n, key):
    return n.fields.get(key, "")


def _join_parts(n):
    """keys on the left, keys on the right, type, extra condition"""
    if n.fields:
        return _list(_side(n, "Left keys")), _list(_side(n, "Right keys")), _side(n, "Join type"), plain(_side(n, "Join condition")).replace("None", "")
    bits = _split(n.args)
    keys = [b for b in bits if b.startswith("[")]
    kind = next((b for b in bits if re.fullmatch(r"(Inner|Cross|LeftOuter|RightOuter|FullOuter|LeftSemi|LeftAnti|LeftSingle|ExistenceJoin.*)", b)), "")
    rest = [b for b in bits if b not in keys and b != kind and b not in ("BuildRight", "BuildLeft", "true", "false")]
    return _list(keys[0]) if keys else [], _list(keys[1]) if len(keys) > 1 else [], kind, plain(rest[0]) if rest else ""


JOIN = {"Inner": "keeping only the matches", "Cross": "", "LeftOuter": "keeping every row from the left side", "RightOuter": "keeping every row from the right side",
        "FullOuter": "keeping every row from both sides", "LeftSemi": "keeping left rows that have a match", "LeftAnti": "keeping left rows that have no match"}


def _scan(n):
    """name, format, columns, partition filters, pushed filters, data filters"""
    a, f = n.args, n.fields
    m = re.match(r"(?:(parquet|orc|csv|json|text|avro|delta|hive|xml|binaryFile|JDBCRelation|ExistingRDD|OneRowRelation)\b)?\s*([^\s\[(]*)", a, re.I)
    fmt, table = (m[1] or "").lower(), (m[2] or "").replace("`", "")
    loc = _side(n, "Location") or (re.search(r"Location: (.*?)(?:, [A-Z][A-Za-z]+Filters?:|, ReadSchema:|$)", a) or [0, ""])[1]
    path = (re.search(r"\[([^\],]+)", loc) or [0, ""])[1].strip()
    if n.op == "HiveTableScan":
        fmt, table = "hive", ".".join(re.findall(r"`([^`]+)`", a)[:3]) or "a Hive table"
    if "jdbc" in fmt:
        q = re.search(r"JDBCRelation\((.*?)\)\s*\[numPartitions", a) or re.search(r"JDBCRelation\((.*?)\)", a)
        table, fmt = short(plain(q[1]), 60) if q else "a database table", "database"
    name = table.split("spark_catalog.")[-1] or (path.rstrip("/").rsplit("/", 1)[-1] if path else "")
    if "Delta" in loc and fmt in ("parquet", ""):
        fmt = "delta"
    schema = _side(n, "ReadSchema") or (re.search(r"ReadSchema: (struct<.*)", a) or [0, ""])[1]
    cols = [c.split(":")[0] for c in _split(schema[7:].rstrip(">"))] if schema.startswith("struct<") else None

    def grab(k):
        v = _side(n, k) or (re.search(k + r": \[(.*?)\](?:, [A-Z][A-Za-z]+:|$)", a) or [0, ""])[1]
        return [x for x in _list(v if v.startswith("[") else f"[{v}]") if x]
    known = bool(schema or loc)
    return dict(name=name, fmt=fmt, path=path, cols=cols, part=grab("PartitionFilters"), pushed=grab("PushedFilters"), data=grab("DataFilters"), known=known, args=a)


def _pushed(xs) -> list:
    op = {"EqualTo": "=", "GreaterThan": ">", "GreaterThanOrEqual": ">=", "LessThan": "<", "LessThanOrEqual": "<="}
    out = []
    for x in xs:
        m = re.fullmatch(r"\*?(\w+)\((.*)\)", x)
        if not m or m[1] == "IsNotNull":
            continue
        a = _split(m[2])
        out.append(f"{a[0]} {op[m[1]]} {a[1]}" if m[1] in op and len(a) == 2 else plain(x.lstrip("*")))
    return out


def _exchange(n):
    a = n.fields.get("Arguments") or n.args
    keys = re.search(r"(hash|range)partitioning\((.*)\)", a.split(", ENSURE_")[0].split(", REPART")[0].split(", REBAL")[0])
    parts = None
    if keys:
        bits = _split(keys[2])
        if bits and bits[-1].isdigit():
            parts = int(bits.pop())
        return keys[1], [plain(re.sub(r" (ASC|DESC) NULLS (FIRST|LAST)", lambda m: " (largest first)" if m[1] == "DESC" else "", b)) for b in bits], parts, a
    m = re.search(r"RoundRobinPartitioning\((\d+)\)", a)
    if m:
        return "round", [], int(m[1]), a
    return ("single" if "SinglePartition" in a else "other"), [], 1 if "SinglePartition" in a else None, a


def _order(t) -> list:
    return [plain(re.sub(r" (ASC|DESC) NULLS (FIRST|LAST)", lambda m: " (largest first)" if m[1] == "DESC" else "", x)) for x in _list(t)]


def _tidy(xs) -> list:
    """Without the group number (gid) that Spark adds for several DISTINCT counts."""
    return [re.sub(r" FILTER \(WHERE \(gid = \d+\)\)", "", x) for x in xs if x != "gid"]


def _aggregate(n):
    if n.fields:
        return _tidy(_list(_side(n, "Keys"))), _tidy(_list(_side(n, "Functions")))
    k, f = re.search(r"keys=(\[.*?\]), functions=", n.args), re.search(r"functions=(\[.*\])", n.args)
    return _tidy(_list(k[1])) if k else [], _tidy(_list(f[1])) if f else []


PY = {"BatchEvalPython": "one row at a time", "ArrowEvalPython": "in batches", "MapInPandas": "in batches", "MapInArrow": "in batches", "PythonMapInArrow": "in batches",
      "FlatMapGroupsInPandas": "one group at a time", "FlatMapGroupsInArrow": "one group at a time", "FlatMapCoGroupsInPandas": "one group at a time",
      "AggregateInPandas": "one group at a time", "ArrowAggregatePython": "one group at a time", "WindowInPandas": "one group at a time", "ArrowWindowPython": "one group at a time"}


def _describe(n, kids):
    """(kind, title, text) for one operator, or None when it only moves things about inside Spark."""
    op, f = _base(n.op), n.fields
    if op == "Execute":                                         # "Execute InsertInto...Command": the write itself
        op = (re.match(r"\w+", n.args) or [""])[0]
    if op in HIDE or n.op in HIDE or not op:
        return None
    if op in ("FileScan", "Scan", "BatchScan", "HiveTableScan", "ParquetScan", "ScanParquet", "NativeScan", "FileSourceScan"):
        s = _scan(n)
        if s["fmt"] in ("existingrdd", "onerowrelation") or not (s["name"] or s["known"]):
            return "read", "Read data from memory", "Takes rows that your program made or already holds."
        t = f"Reads {s['name'] or 'the data'}" + (f" ({s['fmt']})" if s["fmt"] else "") + "."
        if s["cols"] is not None:
            t += f" Takes {count(len(s['cols']), 'column')}: {words(s['cols'], 6)}." if s["cols"] else " It needs no columns, only the row count."
        if s["part"]:
            t += f" Skips whole folders using {short(_condition(' AND '.join(s['part'])) or words(s['part']), 160)}."
        if _pushed(s["pushed"]):
            t += f" Skips parts of files using {words(_pushed(s['pushed']), 4)}."
        return "read", f"Read {s['name'] or 'data'}", t
    if op in ("LocalTableScan", "Range", "RDDScan", "ExternalRDDScan", "EmptyRelation"):
        return "read", "Make a small table" if op != "Range" else "Make a list of numbers", "Uses rows made inside the program. Nothing is read from storage."
    if op == "InMemoryTableScan":
        return "read", "Read from the cache", "Reads data that an earlier step kept in memory. The steps before it run only the first time."
    if op == "Filter":
        c = _condition(f.get("Condition") or n.args)
        return ("filter", "Keep matching rows", f"Keeps only rows where {short(c, 220)}.") if c else None
    if op == "Project":
        made = [re.sub(r"^(.*) AS (\S+)$", lambda m: f"{m[2]} (from your Python code)" if m[1].startswith("pythonUDF") else f"{m[2]} = {m[1]}", x)
                for x in _list(f.get("Output") or n.args) if " AS " in x]
        return ("columns", "Work out columns", f"Works out {words(made, 3)}.") if made else None
    if op == "Exchange" or op == "ShuffleQueryStageExchange":
        kind, keys, parts, a = _exchange(n)
        if kind == "single":
            return "shuffle", "Bring everything to one task", "Sends every row to a single task on one machine."
        why = {"hash": f"so that rows with the same {words(_tidy(keys))} are on the same machine", "range": f"so that the data can be sorted by {words(keys)} across machines",
               "round": "to spread the rows evenly"}.get(kind, "to a new layout")
        return "shuffle", "Move rows between machines", f"Sends rows over the network {why}" + (f", in {count(parts, 'part')}" if parts else "") + "."
    if op == "BroadcastExchange":
        return "send", "Copy to every machine", "Collects this table and gives every machine a full copy. This avoids a shuffle, as long as the table is small."
    if op == "ReusedExchange":
        return "read", "Use an earlier result again", "Uses rows that another part of this query already moved. Spark doesn't do the work twice."
    if op.endswith("Join") or op == "CartesianProduct":
        lk, rk, kind, extra = _join_parts(n)
        how = JOIN.get(kind.strip(), "")
        pair = words([a if a == b else f"{a} = {b}" for a, b in zip(lk, rk)])
        if op == "CartesianProduct" or op == "BroadcastNestedLoopJoin":
            t = "Compares every row on one side with every row on the other" + (f", using {short(extra, 120)}" if extra else "")
            return "join", "Join by comparing every pair", t + (f", {how}" if how and extra else "") + "."
        name = {"BroadcastHashJoin": ("Join with the copied table", "Looks up each row in the copy that every machine holds"),
                "SortMergeJoin": ("Join two sorted sides", "Walks through both sorted sides together"),
                "ShuffledHashJoin": ("Join using a lookup table", "Builds a lookup table from one side of each part")}.get(op, ("Join two sides", "Matches rows from both sides"))
        return "join", name[0], f"{name[1]}" + (f", matching on {pair}" if pair else "") + (f", {how}" if how else "") + (f". Also checks {short(extra, 120)}" if extra else "") + "."
    if op in ("HashAggregate", "ObjectHashAggregate", "SortAggregate"):
        keys, fns = _aggregate(n)
        part = [x for x in fns if x.startswith(("partial_", "merge_"))]
        names = [re.sub(r"^(partial_|merge_)", "", x).replace("count(1)", "count of rows") for x in fns]
        each = f" for each {words(keys)}" if keys else ""
        if part:
            return "group", "Add up inside each task first", f"Starts working out {words(names)}{each}, so fewer rows have to move."
        if not fns:
            return "group", "Remove duplicates", f"Keeps one row{each or ' of each kind'}."
        return "group", "Finish the totals", f"Works out {words(names)}{each}."
    if op == "Sort":
        by = _order(f.get("Arguments", "").rsplit("]", 1)[0] + "]" if f.get("Arguments") else re.match(r"\[.*\](?=, (?:true|false))", n.args)[0] if re.match(r"\[.*\](?=, (?:true|false))", n.args) else "")
        whole = bool(re.search(r"\], true", f.get("Arguments") or n.args))
        return "sort", "Sort the whole result" if whole else "Sort inside each part", f"Sorts by {words(by)}." if by else "Sorts the rows."
    if op in ("Window", "WindowGroupLimit"):
        if op == "WindowGroupLimit":
            return "rank", "Drop low-ranked rows early", "Removes rows early, before the ranking is finished."
        spec = f.get("Arguments") or n.args
        by = _split(spec)
        part = _list(by[1]) if len(by) > 2 and by[1].startswith("[") else []
        fns = [re.sub(r"\s*windowspecdefinition\(.*$", "", x) for x in _list(by[0])] if by else []
        return "rank", "Rank or run totals", f"Works out {words(fns) or 'a window function'}" + (f" within each {words(part)}." if part else " over the whole table at once.")
    if op in PY:
        fns = re.sub(r"\)#?\d*L?\]?.*$", ")", plain((f.get("Arguments") or n.args).lstrip("[")))
        return "python", "Run your Python code", f"Sends rows to Python {PY[op]} to run {short(fns, 80) or 'your function'}, then brings the answers back."
    if op in ("MapElements", "MapPartitions", "MapGroups", "FlatMapGroupsWithState", "AppendColumns", "CoGroup"):
        return "python", "Run your own function", "Turns rows into objects for your Scala or Java function, then back again."
    if op == "Generate":
        g = plain(_split(f.get("Arguments") or n.args)[0]) if (f.get("Arguments") or n.args) else ""
        g = re.sub(r"^\w+\((.*)\)$", r"\1", g)
        return "combine", "Turn one row into many", f"Makes a row for each item in {short(g, 100) or 'a list'}."
    if op == "Expand":
        return "combine", "Copy each row several times", "Makes one copy of each row for every DISTINCT count, cube or rollup in the query."
    if op == "Union":
        return "combine", "Put tables together", f"Adds the rows of {count(len(kids), 'input')} one after another."
    if op == "TakeOrderedAndProject":
        m = re.search(r"limit=(\d+), orderBy=(\[.*?\])(?:, output|\))", n.args) or re.search(r"(\d+), (\[.*?\])", f.get("Arguments", ""))
        return "limit", "Keep the top rows", (f"Keeps the first {int(m[1]):,} rows by {words(_order(m[2]))}. It doesn't sort everything." if m else "Keeps the first rows, without sorting everything.")
    if op in ("CollectLimit", "GlobalLimit", "LocalLimit", "CollectTail"):
        m = re.search(r"\d+", n.args or f.get("Arguments", ""))
        return ("limit", "Stop early", f"Keeps {count(int(m[0]), 'row')}." if m else "Keeps only a few rows.") if op != "LocalLimit" else None
    if op == "Coalesce":
        m = re.search(r"\d+", n.args or f.get("Arguments", ""))
        return "combine", "Use fewer parts", f"Squeezes the data into {count(int(m[0]), 'part')} without a shuffle." if m else "Uses fewer parts, without a shuffle."
    if op == "Sample":
        return "filter", "Take a sample", "Keeps a random part of the rows."
    if op.startswith(("InsertInto", "WriteFiles", "DataWriting", "SaveInto", "CreateDataSource", "AppendData", "OverwriteBy", "ReplaceData", "WriteDelta", "WriteToDataSource", "OptimizedCreate", "CreateTableAsSelect", "OverwritePartitions")):
        path = re.search(r"((?:file|s3[an]?|abfss?|wasbs?|gs|hdfs|dbfs):/[^\s,\]]+)", n.args + " " + " ".join(f.values()))
        return "write", "Write the result", "Writes the result" + (f" to {short(path[1], 100)}" if path else "") + "."
    return "other", f"Do {re.sub(r'(?<=[a-z])(?=[A-Z])', ' ', op).lower() or 'a step'}", f"Spark calls this step {op}. PipeHawk has no plain description for it yet."


# ---------- the whole plan ----------

def _build(root):
    """Steps in the order the data flows, and for every step the Spark operator behind it."""
    steps, nodes, out = [], {}, {}

    def inputs(n):
        extra = [] if n.op in ("FileScan", "Scan", "BatchScan") else n.subs      # the filter above a scan lists the same subquery
        return n.children + [c for s in extra for c in s.children]

    def visit(n):
        ins = [i for c in inputs(n) for i in out.pop(id(c))]
        d = _describe(n, n.children)
        if d and d[0] == "write" and any(steps[i - 1].kind == "write" for i in ins):
            if " to " in d[2]:                                  # Spark lists one write under two names
                next(steps[i - 1] for i in ins if steps[i - 1].kind == "write").text = d[2]
            d = None
        if d is None:
            if n.size and ins:                                  # sizes sit on the wrapper around a shuffle
                s = steps[ins[-1] - 1]
                s.size, s.rows = n.size, n.rows
            return ins
        s = Step(len(steps) + 1, *d, n.op, inputs=ins, rows=n.rows, size=n.size)
        steps.append(s)
        nodes[s.n] = n
        return [s.n]
    todo = [(root, False)]                                      # a loop, not recursion: a long plan must not overflow the stack
    while todo:
        n, ready = todo.pop()
        if ready:
            out[id(n)] = visit(n)
        else:
            todo.append((n, True))
            todo += [(c, False) for c in reversed(inputs(n))]
    # a stage ends where rows are moved: number stages in the order they finish
    users = {i: s.n for s in steps for i in s.inputs}
    ends = [s.n for s in steps if s.kind in ("shuffle", "send") or s.n not in users]
    num = {e: k + 1 for k, e in enumerate(ends)}
    for s in steps:
        e = s.n
        while e not in num:
            e = users[e]
        s.stage = num[e]
    # tell the story one stage at a time. A stage uses only stages before it, so inputs still come first
    steps.sort(key=lambda s: (s.stage, s.n))
    new = {s.n: i + 1 for i, s in enumerate(steps)}
    nodes = {new[k]: v for k, v in nodes.items()}
    for s in steps:
        s.n, s.inputs = new[s.n], [new[i] for i in s.inputs]
    return steps, nodes, len(ends)


def _above(steps, n):
    return next((s for s in steps if n in s.inputs), None)


def _under(steps, n):
    todo, out = [n], []
    while todo:
        s = steps[todo.pop() - 1]
        out.append(s)
        todo += s.inputs
    return out


def _findings(steps, nodes):
    F, scans = [], {}

    def add(*a):
        F.append(Finding(*a))
    for s in steps:
        n = nodes[s.n]
        op = _base(n.op)
        if op == "CartesianProduct" or op == "BroadcastNestedLoopJoin":
            only_one = op == "BroadcastNestedLoopJoin" and any(x.op == "HashAggregate" and not _aggregate(nodes[x.n])[0] for i in s.inputs for x in _under(steps, i)[:3])
            if not only_one:
                add("every-pair", "high", "A join compares every pair of rows",
                    "Spark found no \"equals\" condition to match on, so it compares each row with every row on the other side. "
                    "Ten thousand rows against ten thousand is already 100 million comparisons.",
                    ["Check that the join has a condition such as a.id = b.id. A missing or wrong ON clause is the usual cause.",
                     "If you join on a range (such as a date between two dates), add an equals condition too, for example on the day or the country.",
                     "If you really want every pair, keep one side very small."],
                    "In the Spark UI, compare this join's output rows with its input rows.", [s.n])
        if s.kind == "shuffle" and _exchange(n)[0] == "single":
            up = _above(steps, s.n)
            while up and up.kind == "sort":
                up = _above(steps, up.n)
            if up and up.kind == "rank":
                tiny = 0 < s.size <= SMALL
                add("one-task-window", "low" if tiny else "high", "One task does all the ranking",
                    "The window has no PARTITION BY, so Spark sends every row to a single task. "
                    + (f"In this run that was only {human(s.size)}, which is fine. It gets slow as the data grows." if tiny else "It can be very slow or run out of memory."),
                    ["Add PARTITION BY to the window, for example per customer or per day.",
                     "If you need only the top rows, use ORDER BY with LIMIT instead.",
                     "If you need only a unique number per row, use monotonically_increasing_id()."],
                    "In the Spark UI, this stage has one task that runs much longer than the rest.", [s.n, up.n])
            elif up and up.kind not in ("group", "limit") and op == "Exchange" and "REPARTITION" in _exchange(n)[3]:
                add("one-part", "medium", "The data is squeezed into one part", "repartition(1) sends every row to one task, so only one core works from here on.",
                    ["Remove repartition(1), or use a larger number.", "If you want one output file, do it only for small results."], "In the Spark UI, look for a stage with one long task.", [s.n])
        if s.kind == "python" and op in PY:
            slow = op == "BatchEvalPython"
            add("python-udf", "medium" if slow else "low", "Rows travel to Python and back",
                "Spark has to pack rows, send them to a Python process" + (" one at a time" if slow else "") + " and read the answers back. It also can't look inside your function, so it can't speed it up.",
                ["Use Spark's own functions (pyspark.sql.functions) where one exists. They cover most text, date and maths work."]
                + (["If you must use Python, switch to a pandas UDF, which works in batches."] if slow else []) + ["Filter and drop columns before the Python step."],
                "In the Spark UI, look at the time spent in this step.", [s.n])
        if op == "SortMergeJoin":
            lk, rk, kind, _ = _join_parts(n)
            sizes = [next((x.size for x in _under(steps, i) if x.size), 0) for i in s.inputs]
            small = [x for x in sizes if x and x <= SMALL]
            if small and max(sizes) > 4 * min(small):
                add("small-side", "high" if max(sizes) >= BIG else "medium", "A small table is shuffled when it could be copied",
                    f"One side of this join is only {human(min(small))}, but both sides are shuffled and sorted. Copying the small side to every machine avoids that.",
                    ["Add a hint: large.join(broadcast(small), \"key\"), or /*+ BROADCAST(small) */ in SQL.",
                     "Or raise spark.sql.autoBroadcastJoinThreshold above that size.", "Update table statistics (ANALYZE TABLE) so Spark can see that it is small."],
                    "After the change, the plan shows BroadcastHashJoin here.", [s.n])
            elif not any(sizes):
                add("sort-merge", "low", "Two big sides are shuffled and sorted to join them",
                    "This is the right choice when both tables are large. If one is small, copying it to every machine is much faster. The plan alone doesn't show sizes.",
                    ["If one side is under about 50 MB after filtering, use broadcast(small) on it.", "Filter both sides and keep only the columns you need before the join."],
                    "In the Spark UI, check the shuffle size of each side of this join.", [s.n])
        if op == "BroadcastExchange" and s.size > BIG:
            add("big-copy", "high", "A large table is copied to every machine", f"This copy is {human(s.size)}. Every machine must hold all of it, and the driver collects it first.",
                ["Remove the broadcast hint, or lower spark.sql.autoBroadcastJoinThreshold.", "Filter this table or keep fewer columns before the join."], "Look for driver memory errors or a broadcast timeout.", [s.n])
        if op.endswith("Join"):
            lk, rk, *_ = _join_parts(n)
            cast = [k for k in lk + rk if re.match(r"(try_)?cast\(", k)]
            if cast:
                add("key-types", "medium", "The join keys have different types",
                    f"Spark converts {words(cast)} for every row before it can compare. This stops some shortcuts, and text that isn't a number is dropped without a warning.",
                    ["Store the key with the same type in both tables.", "Until then, convert it once when you load the data, not in the join."], "Compare the two columns with printSchema().", [s.n])
        if s.kind == "read" and op not in ("InMemoryTableScan", "ReusedExchange", "LocalTableScan", "Range"):
            sc = _scan(n)
            if sc["known"] or sc["fmt"]:
                scans.setdefault((sc["path"] or sc["name"], sc["fmt"]), []).append((s, sc))
            up = _above(steps, s.n)
            cond = _condition(nodes[up.n].fields.get("Condition") or nodes[up.n].args) if up and up.kind == "filter" else ""
            if sc["fmt"] in ("csv", "json", "xml"):
                add("text-files", "medium", f"{sc['name'] or 'The data'} is stored as {sc['fmt'].upper()}",
                    f"Spark must read and understand every character of a {sc['fmt'].upper()} file, even for one column. It can't skip parts of it.",
                    ["Save it once as Parquet or Delta and read that instead.", "Give the schema yourself, so Spark doesn't read the files twice to guess it."], "Compare the size of files read in the Spark UI before and after.", [s.n])
            elif sc["known"] and cond and not sc["part"] and not _pushed(sc["pushed"]) and "the subquery" not in cond:
                fn = re.search(r"\b(\w+)\(([^()]*)", cond)
                add("filter-late", "medium", f"The filter on {sc['name'] or 'this table'} can't skip any files",
                    f"The filter ({short(cond, 120)}) runs after the rows are read" + (f", because {fn[1]}() hides the column from the file reader" if fn and fn[1] not in ("isnotnull", "isnull") else "") + ".",
                    ["Compare the plain column. For example, use day >= '2026-01-01' instead of year(day) = 2026.", "If you filter on this often, partition or cluster the table by that column."],
                    "When it works, the plan shows the condition under PushedFilters or PartitionFilters.", [s.n, up.n])
            if sc["fmt"] == "database" and re.search(r"numPartitions=1\b", sc["args"]):
                add("one-connection", "medium", "The database is read through one connection", "One task copies the whole table while the other cores wait.",
                    ["Set partitionColumn, lowerBound, upperBound and numPartitions when you read it.", "Ask only for the rows and columns you need."], "In the Spark UI, this stage has one task.", [s.n])
            if sc["cols"] and len(sc["cols"]) >= 60:
                add("many-columns", "low", f"{len(sc['cols'])} columns are read from {sc['name'] or 'one table'}", "Each column costs reading time and shuffle size.",
                    ["Select only the columns you use, instead of select *."], "Compare the size read before and after.", [s.n])
        copies = _split(n.fields.get("Arguments") or n.args) if op == "Expand" else []
        if copies and copies[0].startswith("[[") and len(_split(copies[0][1:-1])) > 1:
            add("many-distinct", "low", "Several DISTINCT counts copy every row", "Spark makes one copy of each row for every COUNT(DISTINCT ...), and then shuffles all of them.",
                ["Use approx_count_distinct() where a close answer is enough.", "Or work out each distinct count in its own query."], "Compare rows in and out of this step in the Spark UI.", [s.n])
        if op == "Sort" and s.title == "Sort the whole result":
            up = _above(steps, s.n)
            add("full-sort", "low", "The whole result is sorted", "Sorting everything needs an extra shuffle." + (" Files don't need to be in order for most uses." if up and up.kind == "write" else ""),
                ["Remove ORDER BY if nobody needs the order.", "If you want only the top rows, add LIMIT. Spark then skips the full sort."], "Check whether anything reads the result in order.", [s.n])
    for (path, fmt), xs in scans.items():
        if len(xs) > 1 and path:
            name = xs[0][1]["name"] or "The same table"
            add("read-again", "medium", f"{name} is read {times(len(xs))}", "Each read scans the files again, with everything that follows it.",
                ["Do both calculations in one pass, for example with one GROUP BY that has several totals.", "Or cache the shared part: df.cache(), if it fits in memory."],
                "In the Spark UI, add up the size of files read.", [s.n for s, _ in xs])
    moves = [s.n for s in steps if s.kind == "shuffle"]
    if len(moves) >= 5:
        add("many-shuffles", "medium", f"Rows are shuffled between machines {len(moves)} times", "Shuffles are usually the slowest part of a Spark job, because they use the disk and the network.",
            ["Join and group by the same columns, so Spark can use one shuffle for both.", "Filter and drop columns before the first shuffle.", "Remove repartition() calls that you don't need."],
            "In the Spark UI, look for the stage with the largest shuffle write.", moves)
    extra = [s.n for s in steps if s.kind == "shuffle" and re.search(r"REPARTITION", _exchange(nodes[s.n])[3]) and _exchange(nodes[s.n])[0] != "single"]
    if extra:
        add("repartition", "low", "Your code asks for an extra shuffle", "repartition() moves every row. Spark already chooses the number of parts by itself in most jobs.",
            ["Remove repartition(), unless it fixes a problem you have measured.", "To make fewer output files, coalesce() avoids the shuffle."], "Run it with and without, and compare the time.", extra)
    order = {"every-pair": 0, "one-task-window": 1, "big-copy": 2, "small-side": 3}
    merged = {}
    for x in F:                                        # the same advice about several steps is one finding
        k = (x.id, x.title)
        if k in merged:
            merged[k].steps += [i for i in x.steps if i not in merged[k].steps]
        else:
            merged[k] = x
    return sorted(merged.values(), key=lambda x: (LEVELS[x.level], order.get(x.id, 9), x.steps[0]))


def _headline(steps):
    n = lambda k: sum(s.kind == k for s in steps)       # noqa: E731
    tables = len({s.title for s in steps if s.kind == "read" and not s.inputs and s.op != "ReusedExchange"})
    bits = [f"reads {count(tables, 'table')}" if tables else "makes its own data"]
    if n("join"):
        bits.append(f"joins {times(n('join'))}")
    if any(s.title in ("Finish the totals", "Remove duplicates") for s in steps):
        bits.append("groups rows")
    if n("rank"):
        bits.append("ranks rows")
    if n("python"):
        bits.append("runs your own code")
    if n("send"):
        bits.append(f"copies {count(n('send'), 'table')} to every machine")
    m = n("shuffle")
    bits.append("needs no shuffle" if not m else f"shuffles rows between machines {times(m)}")
    if n("write"):
        bits.append("writes the result")
    text = ", ".join(bits[:-1]) + " and " + bits[-1] if len(bits) > 1 else bits[0]
    return "This query " + text + "."


def explain_plan(plan, mask: bool = True, name: str = "", seconds: float = -1) -> PlanReport:
    """Explain a plan. Give a DataFrame, or the text that df.explain() printed. The query isn't run."""
    if not isinstance(plan, (str, Node)) and hasattr(plan, "explain"):
        import contextlib
        import io
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            plan.explain("formatted")
        plan = out.getvalue()
    if isinstance(plan, bytes):
        plan = plan.decode("utf-8", "replace")
    text = plan if isinstance(plan, str) else ""
    root = parse(clean(text, mask)) if isinstance(plan, str) else plan
    steps, nodes, stages = _build(root)
    if not steps:
        raise PlanError("this plan has no steps PipeHawk can describe")
    ran = "isFinalPlan=true" in text or "== Final Plan ==" in text
    notes = []
    if re.search(r"\.\.\. \d+ more fields|#\.\.\.", text):
        notes.append("Spark shortened some long lists. Set spark.sql.debug.maxToStringFields to 200 and explain again to see them.")
    if not any(s.size for s in steps):
        notes.append("The plan doesn't say how much data each step handles. Check sizes in the Spark UI, or give PipeHawk the event log of a finished run.")
    odd = sorted({s.op for s in steps if s.kind == "other"})
    if odd:
        notes.append("PipeHawk doesn't know " + words(odd, 5) + " yet, so it shows Spark's own name.")
    return PlanReport(_headline(steps), steps, _findings(steps, nodes), sum(s.kind == "shuffle" for s in steps), stages, ran, notes, name, seconds)


# ---------- output ----------

def _sized(s) -> str:
    bits = ([count(s.rows, "row")] if s.rows >= 0 else []) + ([human(s.size)] if s.size and s.size < 2**60 else [])
    return f" [{', '.join(bits)}]" if bits else ""


LEVEL = {"high": "Fix this first", "medium": "Worth fixing", "low": "Good to know"}


def to_text(r) -> str:
    import textwrap

    from .report import WIDTH

    def _wrap(label, text):
        lines = textwrap.wrap(text, WIDTH - 16, break_on_hyphens=False, break_long_words=False) or [""]
        return [f"{label:<16}{lines[0]}"] + [" " * 16 + x for x in lines[1:]]
    head = "PipeHawk  Spark plan" + (f": {short(r.name, 60)}" if r.name else "") + (f"  ({r.seconds:,.1f} s)" if r.seconds >= 0 else "")
    out = [head, "-" * min(len(head), WIDTH)] + _wrap("In short", r.headline)
    if not r.findings:
        out += _wrap("Fix", "Nothing stands out in this plan. If the query is still slow, look at data sizes and uneven tasks in the Spark UI.")
    for i, f in enumerate(r.findings):
        out += [""] + _wrap(LEVEL[f.level] if i == 0 or f.level != r.findings[i - 1].level else "", f.title + f"  (step{'s' if len(f.steps) > 1 else ''} {', '.join(map(str, f.steps[:6]))})")
        if i < 3 or f.level == "high":
            out += _wrap("  Why", f.why)
            for k, x in enumerate(f.fix, 1):
                out += _wrap("  Fix" if k == 1 else "", f"{k}. {x}")
            out += _wrap("  Check", f.check)
    out += ["", "What Spark does, step by step  (stages are numbered here, not as in the Spark UI)"]
    stage = 0
    for s in r.steps:
        if s.stage != stage:
            stage = s.stage
            out.append(f"  Stage {stage}")
        frm = f"  (from {' and '.join(map(str, sorted(s.inputs)))})" if len(s.inputs) > 1 or s.inputs and s.inputs[0] != s.n - 1 else ""
        lines = textwrap.wrap(f"{s.text}{_sized(s)}{frm}", WIDTH - 9, break_long_words=False, break_on_hyphens=False)
        out += [f"  {s.n:>4}. {lines[0]}"] + [" " * 8 + x for x in lines[1:]]
    for x in r.notes:
        out += [""] + _wrap("Note", x)
    return "\n".join(out)


def to_json(r) -> str:
    return json.dumps(r.to_dict(), indent=2, ensure_ascii=False)


W, H, GX, GY = 266, 62, 28, 46
COLOUR = {"read": "a", "shuffle": "b", "send": "b", "join": "c", "sort": "d", "rank": "d", "python": "e", "write": "f"}


def to_svg(r) -> str:
    """The plan as a picture. Data starts at the top and the result is at the bottom."""
    S = {s.n: s for s in r.steps}
    used = {i for s in r.steps for i in s.inputs}
    ends = [s.n for s in r.steps if s.n not in used]
    depth, x, nxt = {}, {}, [0.0]
    level = {}
    for s in r.steps:                                  # inputs always come before the step that uses them
        level[s.n] = 1 + max((level[i] for i in s.inputs), default=-1)

    def place(end):
        todo = [(end, False)]
        while todo:
            n, ready = todo.pop()
            if ready:
                kids = S[n].inputs
                x[n] = sum(x[k] for k in kids) / len(kids)
            elif S[n].inputs:
                todo.append((n, True))
                todo += [(k, False) for k in reversed(S[n].inputs)]
            else:
                x[n] = nxt[0]
                nxt[0] += W + GX
    for e in ends:
        place(e)
    depth = dict(level)
    for s in reversed(r.steps):                        # a short branch starts next to the step that uses it
        for i in s.inputs:
            depth[i] = depth[s.n] - 1
    top = min(depth.values())
    bad = {i: f.level for f in reversed(r.findings) if f.level != "low" for i in f.steps}
    width, height = int(max(x.values()) + W + 24), int((max(depth.values()) - top + 1) * (H + GY) + 4)
    pos = {n: (x[n] + 12, (depth[n] - top) * (H + GY) + 12) for n in S}
    e, o = html.escape, []
    for s in r.steps:
        for i in s.inputs:
            (x1, y1), (x2, y2) = pos[i], pos[s.n]
            x1, y1, x2 = x1 + W / 2, y1 + H, x2 + W / 2
            m = (y1 + y2) / 2
            o.append(f'<path class="{"mv" if S[i].kind in ("shuffle", "send") else "ln"}" d="M{x1:.0f} {y1:.0f}C{x1:.0f} {m:.0f} {x2:.0f} {m:.0f} {x2:.0f} {y2 - 7:.0f}" marker-end="url(#ar)"/>')
    for s in r.steps:
        a, b = pos[s.n]
        t = short(s.title, 30)
        sub = re.sub(r"^(Reads [^.]*\)\. (Takes )?|Keeps only rows where |Works out |Starts working out |Sorts by |Sends rows over the network |Looks up each row in the copy that every machine holds, |Walks through both sorted sides together, )", "", s.text)
        sub = short((sub[:1].upper() + sub[1:] if s.kind in ("shuffle", "join", "read") else sub).split(". Skips")[0].rstrip("."), 37)
        o.append(f'<a href="#s{s.n}"><g class="bx k{COLOUR.get(s.kind, "g")}{" w" + bad[s.n][0] if s.n in bad else ""}"><title>{e(str(s.n))}. {e(s.title)}. {e(s.text)}</title>'
                 f'<rect x="{a:.0f}" y="{b:.0f}" width="{W}" height="{H}" rx="10"/><text x="{a + 13:.0f}" y="{b + 25:.0f}" class="t">{s.n}. {e(t)}</text>'
                 f'<text x="{a + 13:.0f}" y="{b + 45:.0f}" class="u">{e(sub)}</text>'
                 + (f'<circle cx="{a + W - 4:.0f}" cy="{b + 4:.0f}" r="10"/><text x="{a + W - 4:.0f}" y="{b + 9:.0f}" class="ex">!</text>' if s.n in bad else "") + "</g></a>")
    return (f'<svg viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" aria-label="Picture of the plan, from the data at the top to the result at the bottom">'
            '<defs><marker id="ar" viewBox="0 0 8 8" refX="6" refY="4" markerUnits="userSpaceOnUse" markerWidth="12" markerHeight="12" orient="auto"><path d="M0 0L8 4L0 8z" class="ah"/></marker></defs>' + "".join(o) + "</svg>")


CSS = """:root{color-scheme:light dark;--bg:light-dark(#fff,#10151f);--ink:light-dark(#14213d,#eef1f6);--mid:light-dark(#56657a,#a9b4c4);--line:light-dark(#dfe4ec,#2b3547);--soft:light-dark(#f5f7fa,#171e2b);
--red:light-dark(#b3261e,#ff9b93);--amb:light-dark(#8a5a00,#f0bd55)}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 Inter,system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1120px;margin:auto;padding:28px 20px 60px}h1{font-size:15px;color:var(--mid);font-weight:600;margin:0 0 6px}.big{font-size:clamp(22px,3vw,30px);line-height:1.25;font-weight:650;letter-spacing:-.01em;margin:0 0 6px;max-width:30em}
h2{font-size:21px;margin:38px 0 10px;letter-spacing:-.01em}p{margin:0 0 10px;max-width:72ch}.m{color:var(--mid);font-size:15px}
.f{border:1px solid var(--line);border-left:5px solid var(--mid);border-radius:10px;padding:14px 18px;margin:0 0 12px}.f.high{border-left-color:var(--red)}.f.medium{border-left-color:#e5a50a}.f h3{margin:0 0 6px;font-size:18px}.f .lv{font-size:14px;font-weight:600;color:var(--mid)}.high .lv{color:var(--red)}.medium .lv{color:var(--amb)}.f ol{margin:4px 0 10px;padding-left:22px}
.pic{overflow:auto;border:1px solid var(--line);border-radius:12px;background:var(--soft);max-height:80vh}svg{display:block;margin:auto}.bx rect{fill:light-dark(#fff,#1d2636);stroke:light-dark(#c3ccd9,#46536a);stroke-width:1.5}.bx text{fill:var(--ink);font-size:14px}.bx .t{font-weight:650}.bx .u{fill:var(--mid);font-size:12.5px}
.ka rect{fill:light-dark(#e8f1fc,#16304d);stroke:light-dark(#8db4e2,#3f6ea3)}.kb rect{fill:light-dark(#fdf1d8,#3b2f12);stroke:light-dark(#e0b04a,#8f7126)}.kc rect{fill:light-dark(#efeafc,#2c2550);stroke:light-dark(#b3a1ea,#6a58b3)}.kd rect{fill:light-dark(#e2f5f1,#12352f);stroke:light-dark(#79c4b4,#33776a)}.ke rect{fill:light-dark(#fde9ee,#43202b);stroke:light-dark(#e79bb0,#94485d)}.kf rect{fill:light-dark(#e6f5e8,#17361e);stroke:light-dark(#86c593,#3a7a48)}
.wh rect,.wm rect{stroke-width:2.5}.wh rect{stroke:#d0342c}.wm rect{stroke:#d98e04}.wh circle{fill:#b3261e}.wm circle{fill:#8a5a00}.bx .ex{fill:#fff;font-weight:700;text-anchor:middle}.ln,.mv{fill:none;stroke:light-dark(#8a97a9,#7785a0);stroke-width:1.8}.mv{stroke:#d98e04;stroke-width:4}.ah{fill:light-dark(#6c7a8e,#9aa7bf)}a:focus-visible rect{stroke:#1a66ff;stroke-width:3}
.key{display:flex;flex-wrap:wrap;gap:6px 20px;font-size:14px;color:var(--mid);margin:10px 0 0}.key i{display:inline-block;width:14px;height:14px;border-radius:4px;margin-right:6px;vertical-align:-2px;border:1px solid #0003}
.st{list-style:none;margin:0;padding:0}.st li{display:grid;grid-template-columns:40px 1fr;gap:2px 8px;padding:10px 8px;border-top:1px solid var(--line);scroll-margin-top:20px}.st li:target{background:var(--soft)}.st b{display:block}.st .no{font-weight:650;color:var(--mid)}.st small{color:var(--mid);font-size:14px}.sg{font-size:15px;margin:22px 0 6px;color:var(--mid)}@media print{.pic{max-height:none}}"""


def to_html(r) -> str:
    e = html.escape
    fs = "".join(f'<section class="f {f.level}"><div class="lv">{LEVEL[f.level]}</div><h3>{e(f.title)}</h3><p>{e(f.why)}</p><b>How to fix it</b><ol>{"".join(f"<li>{e(x)}</li>" for x in f.fix)}</ol>'
                 f'<p class="m"><b>How to check:</b> {e(f.check)} See ' + ", ".join(f'<a href="#s{i}">step {i}</a>' for i in f.steps[:8]) + ".</p></section>" for f in r.findings)
    if not fs:
        fs = "<p>Nothing stands out in this plan. If the query is still slow, look at data sizes and uneven tasks in the Spark UI.</p>"
    st, stage = [], 0
    for s in r.steps:
        if s.stage != stage:
            if stage:
                st.append("</ol>")
            stage = s.stage
            st.append(f'<h3 class="sg">Stage {stage}</h3><ol class="st">')
        frm = f"Uses step{'s' if len(s.inputs) > 1 else ''} {' and '.join(map(str, sorted(s.inputs)))}. " if s.inputs else ""
        st.append(f'<li id="s{s.n}"><span class="no">{s.n}</span><div><b>{e(s.title)}</b>{e(s.text)}{e(_sized(s))}<br><small>{frm}Spark calls it {e(s.op)}.</small></div></li>')
    st.append("</ol>")
    key = "".join(f'<span class="bx"><i style="background:{c}"></i>{t}</span>' for c, t in (("#8db4e2", "Read"), ("#e0b04a", "Move between machines"), ("#b3a1ea", "Join"), ("#79c4b4", "Sort or rank"), ("#e79bb0", "Your own code"), ("#86c593", "Write"), ("#d0342c", "Has a problem")))
    title = f"Spark plan{': ' + r.name if r.name else ''}"
    return (f'<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{e(title)}</title><style>{CSS}</style></head><body><main>'
            f'<h1>{e(title)}{f", {r.seconds:,.1f} seconds" if r.seconds >= 0 else ""}</h1><p class="big">{e(r.headline)}</p><p class="m">{"This plan is from a finished run." if r.ran else "This is what Spark plans to do. It may adjust while it runs."}</p>'
            f'<h2>What to fix</h2>{fs}<h2>The picture</h2><p class="m">Data starts at the top. Thick lines are data copied over the network. Select a box to read about it.</p><div class="pic">{to_svg(r)}</div><div class="key">{key}</div>'
            f'<h2>The story, step by step</h2><p class="m">A stage is work that runs without moving rows between machines. The Spark UI may number stages differently.</p>{"".join(st)}' + ("<h2>Notes</h2>" + "".join(f"<p>{e(x)}</p>" for x in r.notes) if r.notes else "") +
            '<p class="m" style="margin-top:34px">Made on your own computer by PipeHawk, with fixed rules and no AI. A plan can\'t show everything, so test each change.</p></main></body></html>')
