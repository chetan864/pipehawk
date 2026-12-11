"""Turn diagnoses into the text people read (terminal, Airflow log, Slack) or JSON (other tools)."""
from __future__ import annotations

import json
import textwrap

WIDTH = 92


def _wrap(label: str, text: str) -> list:
    pad = " " * 12
    lines = textwrap.wrap(text, WIDTH - 12, break_on_hyphens=False, break_long_words=False) or [""]
    return [f"{label:<12}{lines[0]}"] + [pad + ln for ln in lines[1:]]


def render(d) -> str:
    f = d.failure
    if f.source == "file":
        import os
        head = f"PipeHawk  {os.path.basename(f.log_path or 'log')}"
    else:
        mark = "WARNING" if f.status == "warn" else "FAILED"
        kind = f" {f.node_type}" if f.node_type else ""
        head = f"PipeHawk  {mark}{kind}: {f.name}"
        if f.where:
            head += f"  ({f.where})"
    out = [head, "-" * min(len(head), WIDTH)]
    out += _wrap("What", d.title)
    tested = (f.extra or {}).get("attached_node")
    if f.node_type == "test" and tested:
        out += _wrap("Checks", tested.split(".")[2] if tested.count(".") >= 2 else tested)
    out += _wrap("Why", d.cause)
    for i, step in enumerate(d.fix, 1):
        out += _wrap("Fix" if i == 1 else "", f"{i}. {step}")
    if d.primary:
        out += _wrap("Evidence", f"line {d.primary.line_no}: {d.primary.line[:240]}")
    tag = f"{d.category}, confidence {d.confidence}"
    if d.others:
        tag += "; also seen: " + ", ".join(m.pattern.title.lower() for m in d.others)
    out += _wrap("Type", tag)
    for heading, lines in d.sections:
        out.append("")
        out.append(f"{heading}:")
        out += ["  - " + ln for ln in lines]
    return "\n".join(out)


def render_all(diagnoses: list, run_info: dict = None) -> str:
    parts = [render(d) for d in diagnoses]
    if run_info:
        c = run_info.get("counts", {})
        summary = ", ".join(f"{v} {k}" for k, v in sorted(c.items()) if v)
        if summary:
            parts.append(f"dbt run: {summary}.")
        sk = run_info.get("skipped") or []
        if sk:
            names = [s.split(".")[2] if s.count(".") >= 2 else s for s in sk[:12]]
            more = f" (+{len(sk) - 12} more)" if len(sk) > 12 else ""
            parts.append("Skipped because something upstream failed: " + ", ".join(names) + more)
    if not diagnoses:
        parts.append("PipeHawk: no failed tasks or nodes found.")
    return "\n\n".join(parts)


def to_json(diagnoses: list, run_info: dict = None) -> str:
    return json.dumps({"failures": [d.to_dict() for d in diagnoses],
                       "run": run_info or {}}, indent=2, default=str)


def short(d) -> str:
    """One line, for chat messages and ticket titles."""
    return f"{d.failure.name}: {d.title}"
