"""Airflow plug-in point. In a DAG:

    from pipehawk import on_failure

    default_args = {"on_failure_callback": on_failure}

When a task fails, Airflow calls this. PipeHawk explains the failure in the task log and hands it
to any notifiers (Slack, Teams ... from the add-on). It never raises: a broken explainer must not
hide the original failure."""
from __future__ import annotations

import logging

log = logging.getLogger("pipehawk")


def on_failure(context: dict) -> None:
    try:
        from .classify import diagnose
        from .collect.airflow import from_context
        from .hooks import notify
        from .report import render

        f = from_context(context)
        if not (f.log or "").strip():
            log.warning("PipeHawk: Airflow passed no error text for %s.%s (normal under "
                        "`airflow dags test`). Explain it afterwards with: pipehawk explain "
                        "--airflow-url <url> --dag %s", f.dag_id, f.task_id, f.dag_id)
            return
        d = diagnose(f)
        text = render(d)
        log.error("\n%s", text)
        for name, err in notify([d]):
            log.warning("PipeHawk could not send to %s: %s", name, err)
    except Exception as e:  # pragma: no cover - last line of defence
        log.warning("PipeHawk could not explain this failure: %s", e)
