"""PipeHawk: explains why your Airflow task or dbt model failed, in plain English, with the fix.
Runs locally. No account, no server; your logs stay on your machine."""
from __future__ import annotations

__version__ = "0.7.0"

from .brief import brief_text
from .callback import on_failure, on_success
from .classify import diagnose, find_matches
from .models import Diagnosis, Failure
from .sparkplan import explain_plan


def explain_text(text: str, source: str = "file") -> Diagnosis:
    """Explain a log you already have as a string."""
    return diagnose(Failure(source=source, log=text))


__all__ = ["on_failure", "on_success", "diagnose", "find_matches", "explain_text", "brief_text", "explain_plan", "Failure", "Diagnosis",
           "__version__"]
