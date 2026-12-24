"""Read failed dbt nodes from target/run_results.json (dbt Core), with names and dependencies from
target/manifest.json when it is there."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from ..models import Failure
from . import read_text

FAILED = {"error", "fail", "runtime error", "partial success"}      # partial success: some batches are missing
PASSED = {"success", "pass"}
QUIET = {"skipped", "warn", "no-op", "reused"}                       # neither; any status dbt adds later counts as failed


class DbtError(RuntimeError):
    pass


def find_target(path) -> Path:
    """Accept the project folder, the target folder, or run_results.json itself."""
    p = Path(path).expanduser()
    if p.is_file():
        return p.parent
    if (p / "run_results.json").exists():
        return p
    if (p / "target" / "run_results.json").exists():
        return p / "target"
    raise DbtError(f"No run_results.json found in {p} (or {p / 'target'}). Run dbt first.")


def load_manifest(target: Path) -> Optional[dict]:
    m = target / "manifest.json"
    if not m.exists():
        return None
    try:
        man = json.loads(m.read_bytes())           # bytes: json finds UTF-16 and a byte order mark by itself
    except ValueError:
        return None
    return man if isinstance(man, dict) and isinstance(man.get("nodes", {}), dict) else None


def failures(path, include_warn: bool = False) -> tuple:
    """Return (failures, run_info). run_info has counts and the skipped nodes."""
    target = find_target(path)
    try:
        rr = json.loads((target / "run_results.json").read_bytes())
    except ValueError:
        raise DbtError("run_results.json is not valid JSON (was the run interrupted?).") from None
    if not isinstance(rr, dict) or not isinstance(rr.get("results") or [], list):
        raise DbtError("run_results.json doesn't look like a dbt run_results file.")
    manifest = load_manifest(target) or {}
    nodes = manifest.get("nodes", {})
    out, skipped, passed, counts = [], [], [], {}
    for r in rr.get("results") or []:
        if not isinstance(r, dict):
            continue
        status = str(r.get("status", "")).lower()
        counts[status] = counts.get(status, 0) + 1
        uid = r.get("unique_id", "")
        if status == "skipped":
            skipped.append(uid)
            continue
        if status in PASSED:
            passed.append(uid)
            continue
        if status in QUIET and not (status == "warn" and include_warn):
            continue
        node = nodes.get(uid)
        node = node if isinstance(node, dict) else {}
        dep = node.get("depends_on")
        ntype = node.get("resource_type") or uid.split(".")[0]
        msg = r.get("message") or ""
        log = msg
        if status in ("fail", "warn") and ntype == "test" and r.get("failures") is not None:
            # make the test count visible to the patterns even when the message is short
            if "Got " not in msg:
                log = f"Got {r['failures']} results, configured to fail if != 0\n{msg}"
        compiled = node.get("compiled_path") or ""
        f = Failure(source="dbt", log=log, node=uid, node_type=ntype, status=status,
                    log_path=str(target / "run_results.json"))
        f.extra = {
            "relation": r.get("relation_name") or node.get("relation_name"),
            "file": node.get("original_file_path"),
            "compiled": compiled,
            "depends_on": (dep.get("nodes") or []) if isinstance(dep, dict) else [],
            "attached_node": node.get("attached_node"),
            "target": str(target),
        }
        out.append(f)
    info = {"counts": counts, "skipped": skipped, "passed": passed, "target": str(target),
            "has_manifest": bool(nodes), "invocation_id": (rr.get("metadata") or {}).get("invocation_id")}
    if not out and not rr.get("results"):
        # fall back to the plain log when run_results has nothing useful
        log = target.parent / "logs" / "dbt.log"
        if log.exists():
            out.append(Failure(source="dbt", log=read_text(log), log_path=str(log)))
    return out, info
