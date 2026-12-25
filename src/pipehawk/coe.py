"""Write the first draft of a Correction of Errors (COE) for a failed run.

Amazon writes a COE after every incident that mattered: summary, impact, timeline, metrics,
questions on how it was detected, diagnosed, mitigated and how to prevent it, then action items
with owners (AWS Cloud Operations blog, "Why you should develop a correction of error (COE)").
Google SRE runs the same idea as a blameless postmortem.

PipeHawk already knows what failed, why, the evidence line and the fix, so it fills in what it
can and leaves clearly marked blanks for what only your team knows (impact on people, owners,
dates). It writes a file on this machine and sends nothing anywhere. No AI is called."""
from __future__ import annotations

import datetime as dt
import re

_TS = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})")
TODO = "_(to fill in)_"


def _times(log: str) -> tuple:
    """First and last timestamp in the log, if it has any."""
    hits = _TS.findall(log or "")
    if not hits:
        return None, None
    first, last = hits[0], hits[-1]
    return f"{first[0]} {first[1]}", f"{last[0]} {last[1]}"


def _whys(d) -> list:
    """The first answers of the five whys come from the diagnosis; the rest are your team's."""
    out = [f"Why did {d.failure.name} fail? {d.title}."]
    if d.cause:
        out.append(f"Why did that happen? {d.cause}")
    while len(out) < 5:
        out.append(f"Why? {TODO}")
    return out


def draft(diagnoses: list, run_info: dict = None, title: str = None, now: dt.datetime = None) -> str:
    """Markdown COE draft for one incident made of one or more failures."""
    now = now or dt.datetime.now()
    if not diagnoses:
        return "# COE draft\n\nNo failed tasks or nodes were found, so there is nothing to write up.\n"
    lead = diagnoses[0]
    causes: dict = {}
    for d in diagnoses:
        causes.setdefault(d.title, []).append(d.failure.name)
    title = title or f"{lead.failure.name}: {lead.title}"
    skipped = (run_info or {}).get("skipped") or []

    L = [f"# Correction of Errors (draft): {title}", "",
         f"Drafted by PipeHawk on {now:%Y-%m-%d %H:%M}. Blameless: this is about the system and the "
         "process, not about people. Check every line before you share it.", "",
         "## 1. Summary", ""]
    for t, names in causes.items():
        L.append(f"- {len(names)} failed: {', '.join(dict.fromkeys(names))}. Cause: {t}.")
    L += ["", "## 2. Impact", "",
          f"- Failed tasks or models: {len(diagnoses)}.",
          f"- Skipped downstream because of it: {len(skipped)}"
          + (f" ({', '.join(s.split('.')[-1] for s in skipped[:10])}{' ...' if len(skipped) > 10 else ''})." if skipped else "."),
          f"- Who or what was affected (reports, dashboards, customers, SLA): {TODO}",
          f"- How late was the data, and was anything wrong published: {TODO}", "",
          "## 3. Timeline", ""]
    for d in diagnoses:
        first, last = _times(d.failure.log)
        where = f" ({d.failure.where})" if d.failure.where else ""
        if first:
            L.append(f"- {first}: {d.failure.name}{where} started logging.")
            L.append(f"- {last}: last log line; it failed with: {d.title}.")
        else:
            L.append(f"- {TODO}: {d.failure.name}{where} failed with: {d.title}.")
    L += [f"- {TODO}: someone noticed (alert, user report, PipeHawk).",
          f"- {TODO}: fixed and re-run.", "",
          "## 4. Metrics", "",
          f"- Time to detect: {TODO}",
          f"- Time to fix: {TODO}",
          f"- Re-runs needed: {TODO}", "",
          "## 5. Questions", "",
          "Detection", f"- How did we find out, and could an alert have told us sooner? {TODO}",
          "Diagnosis", "- What PipeHawk found:"]
    for d in diagnoses:
        ev = f" Evidence, line {d.primary.line_no}: `{d.primary.line[:200]}`" if d.primary else ""
        L.append(f"  - {d.failure.name}: {d.title} (confidence {d.confidence}).{ev}")
    L += ["Mitigation", f"- What did we do to get the data flowing again? {TODO}",
          "Prevention", "- Five whys for the main cause:"]
    L += [f"  {i}. {w}" for i, w in enumerate(_whys(lead), 1)]
    L += ["", "## 6. Action items", "",
          "| Action | Type | Owner | Due |", "|---|---|---|---|"]
    seen = set()
    for d in diagnoses:
        for step in d.fix:
            if step not in seen:
                seen.add(step)
                L.append(f"| {step.replace('|', '/')} | fix | {TODO} | {TODO} |")
    L += [f"| Add a check or alert that would have caught this earlier | detect | {TODO} | {TODO} |",
          f"| Add a test so this cause can't come back unnoticed | prevent | {TODO} | {TODO} |",
          "", "## 7. Related items", "", f"- Tickets, earlier COEs, runbooks: {TODO}", ""]
    return "\n".join(L)
