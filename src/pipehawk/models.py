"""The two objects every block passes along: a Failure (what broke) and a Diagnosis (why)."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Failure:
    """One failed task or dbt node, with the log text that explains it."""

    source: str                      # "airflow", "dbt" or "file"
    log: str = ""                    # full log text (or the error message)
    dag_id: Optional[str] = None
    task_id: Optional[str] = None
    run_id: Optional[str] = None
    try_number: Optional[int] = None
    node: Optional[str] = None       # dbt unique_id, e.g. model.shop.orders
    node_type: Optional[str] = None  # model, test, seed, snapshot, source
    status: Optional[str] = None     # error, fail, warn ...
    log_path: Optional[str] = None
    extra: dict = field(default_factory=dict)
    label: Optional[str] = None      # a name you choose (pipehawk explain --name), for plain logs

    @property
    def name(self) -> str:
        if self.label:
            return self.label
        if self.task_id:
            return self.task_id
        if self.node:
            parts = self.node.split(".")
            if parts[0] == "source" and len(parts) >= 4:
                return ".".join(parts[2:4])
            return parts[2] if len(parts) >= 3 else parts[-1]
        if self.log_path:
            # a plain log is named after its file, so unrelated logs keep separate histories
            return self.log_path.replace("\\", "/").rstrip("/").rsplit("/", 1)[-1] or "log"
        return "log"

    @property
    def where(self) -> str:
        parts = []
        if self.dag_id:
            parts.append(f"dag {self.dag_id}")
        if self.run_id:
            parts.append(f"run {self.run_id}")
        if self.try_number:
            parts.append(f"try {self.try_number}")
        if self.node:
            parts.append(self.node)
        if self.log_path and not parts:
            parts.append(self.log_path)
        return ", ".join(parts)


@dataclass
class Match:
    pattern: "object"                # patterns.Pattern
    line_no: int                     # 1-based
    line: str
    groups: dict
    score: int = 0


@dataclass
class Diagnosis:
    failure: Failure
    primary: Optional[Match]
    others: list = field(default_factory=list)
    title: str = "Cause not recognised"
    category: str = "unknown"
    cause: str = ""
    fix: list = field(default_factory=list)
    confidence: str = "low"
    sections: list = field(default_factory=list)   # (heading, [lines]) added by add-ons

    @property
    def known(self) -> bool:
        return self.primary is not None and self.category != "unknown"

    def to_dict(self) -> dict:
        f = self.failure
        return {
            "source": f.source,
            "name": f.name,
            "dag_id": f.dag_id,
            "task_id": f.task_id,
            "run_id": f.run_id,
            "try_number": f.try_number,
            "node": f.node,
            "status": f.status,
            "log_path": f.log_path,
            "known": self.known,
            "pattern": getattr(self.primary.pattern, "id", None) if self.primary else None,
            "category": self.category,
            "title": self.title,
            "cause": self.cause,
            "fix": list(self.fix),
            "confidence": self.confidence,
            "evidence": ({"line": self.primary.line_no, "text": self.primary.line}
                         if self.primary else None),
            "also_seen": [getattr(m.pattern, "id", "") for m in self.others],
            "sections": [{"heading": h, "lines": list(ls)} for h, ls in self.sections],
        }
