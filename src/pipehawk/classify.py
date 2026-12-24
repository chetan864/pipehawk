"""Block 2 (Classify) and Block 3 (Explain): find the known pattern in a log and turn it into a
plain-English cause and fix. No AI here: same log in, same answer out."""
from __future__ import annotations

import re

from . import hooks
from .models import Diagnosis, Failure, Match
from .patterns import all_patterns

ERRORISH = re.compile(r"\b(ERROR|CRITICAL|FATAL|Traceback|Exception|Error|failed|Failure)\b")
MAX_LINE = 600


class _Fill(dict):
    """Template values: missing names become a neutral word instead of crashing."""

    def __missing__(self, key):
        return "this"


def _fields(groups: dict, failure: Failure) -> _Fill:
    g = {k: v.strip().strip("'\"`") for k, v in groups.items() if v}
    # merge numbered alternatives (path2, path3, value2 ...) into the base name
    for k in list(g):
        base = k.rstrip("0123456789")
        if base != k and base not in g:
            g[base] = g[k]
    f = _Fill(g)
    f["name"] = failure.name
    f["user_part"] = f" for user '{g['user']}'" if g.get("user") else ""
    f["object_or_resource"] = f"'{g['object']}'" if g.get("object") else "the resource it needs"
    f["type_or_target"] = g.get("type") or "for the column type"
    f["column_part"] = f" ('{g['column']}')" if g.get("column") else ""
    f["host_part"] = f" ({g['host']})" if g.get("host") else ""
    f["path_part"] = f" ({g['path']})" if g.get("path") else ""
    f["code_part"] = f" ({g['code']})" if g.get("code") else ""
    f["token_or_error"] = f"\"{g['token']}\"" if g.get("token") else "the error position"
    f.setdefault("object", "the table")
    f.setdefault("column", "the column")
    f.setdefault("count", "some")
    return f


# dbt's own console output, e.g. inside an Airflow task that runs `dbt run` or `dbt build`
DBT_OUTPUT = re.compile(r"Running with dbt=|Failure in test \S|(?:Database|Compilation|Runtime) Error in "
                        r"(?:model|test|snapshot|seed|macro) \S|Done\. PASS=\d+ WARN=\d+ ERROR=\d+")
DBT_NODE = re.compile(r"(?:Failure in test|(?:Database|Compilation|Runtime) Error in (?:model|test|snapshot|seed))"
                      r" ([A-Za-z0-9_.]+)")


# Lines PipeHawk wrote itself, in a log it explained before. A path or project with that word in it is not one.
OWN = re.compile(r"(?:^|\s)PipeHawk(?:  |: | could not | Pro\b)|\[PipeHawk skipped |\(read by PipeHawk\)")


def find_matches(text: str, source: str = "file") -> list:
    """Every pattern hit in the log, best first."""
    looks_dbt = source == "dbt" or bool(DBT_OUTPUT.search(text or ""))
    pats = [p for p in all_patterns()
            if not p.source or p.source == source or (p.source == "dbt" and looks_dbt)]
    lines = text.splitlines()
    hits = {}
    for i, raw in enumerate(lines, 1):
        line = raw.strip()
        if not line or OWN.search(line):
            continue
        line = line[:MAX_LINE]
        for p in pats:
            for rx in p.compiled:
                m = rx.search(line)
                if not m:
                    continue
                score = p.priority + (8 if ERRORISH.search(line) else 0)
                prev = hits.get(p.id)
                # keep the latest strongest hit per pattern: the root error is usually last
                if prev is None or score >= prev.score:
                    hits[p.id] = Match(p, i, _snippet(line, m), m.groupdict(), score)
                break
    return sorted(hits.values(), key=lambda m: (m.score, m.line_no), reverse=True)


def _snippet(line: str, m) -> str:
    """Long log lines: keep the part around the match, without the timestamp prefix."""
    line = re.sub(r"^\[[^\]]{8,40}\]\s*(\{[^}]*\}\s*)?(INFO|WARNING|ERROR|CRITICAL)?\s*-?\s*", "", line)
    if len(line) <= 200:
        return line
    s = line.find(m.group(0)[:40])
    if s < 0:
        return line[:200] + " ..."
    start = max(0, s - 60)
    return ("... " if start else "") + line[start:start + 200] + (" ..." if start + 200 < len(line) else "")


def diagnose(failure: Failure, enrich: bool = True) -> Diagnosis:
    matches = find_matches(failure.log or "", failure.source)
    if not matches:
        d = Diagnosis(failure, None)
        if _last_error(d):
            d.cause = ("No known failure pattern was found in this log. The last error lines are "
                       "shown below. Add a custom pattern, or turn on AI explain for unknown errors.")
            d.fix = ["Open the full log and read the last ERROR or Traceback lines."]
        else:
            d.title = "No error found in this log"
            d.category = "none"
            d.cause = ("This log has no error lines. It may be from a successful attempt, or the "
                       "error is in another attempt's log.")
            d.fix = ["Check you picked the failed attempt (use --try N, or the newest attempt)."]
    else:
        primary = matches[0]
        others = [m for m in matches[1:] if m.pattern.category != "unknown"][:3]
        p = primary.pattern
        fill = _fields(primary.groups, failure)
        if failure.source != "dbt":
            # dbt output inside another tool's log: name the dbt model or test, not the wrapping task
            node = [n for n in DBT_NODE.findall(failure.log or "")]
            if node:
                fill["name"] = node[-1]
        d = Diagnosis(failure, primary, others, title=p.title, category=p.category,
                      cause=p.cause.format_map(fill), fix=[x.format_map(fill) for x in p.fix])
        d.confidence = ("high" if p.priority >= 70 else "medium" if p.priority >= 30 else "low")
        if p.category == "unknown":
            d.confidence = "low"
    for fn in hooks.enrichers() if enrich else []:
        try:
            fn(d)
        except Exception:      # an add-on must never break the explanation
            pass
    return d


def _last_error(d: Diagnosis) -> bool:
    lines = [ln.strip() for ln in (d.failure.log or "").splitlines()
             if ERRORISH.search(ln) and not OWN.search(ln)]
    if lines:
        d.sections.append(("Last error lines", [ln[:300] for ln in lines[-3:]]))
    return bool(lines)
