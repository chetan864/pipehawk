"""Airflow plug-in point. In a DAG:

    from pipehawk import on_failure, on_success

    default_args = {"on_failure_callback": on_failure,
                    "on_success_callback": on_success}   # optional: marks incidents fixed (Pro)

When a task fails, Airflow calls this. PipeHawk explains the failure in the task log and hands it
to any notifiers (Slack, Teams ... from the add-on). It never raises: a broken explainer must not
hide the original failure.

Personal data (emails, phones, PAN, Aadhaar, cards, SSNs) is masked in what PipeHawk writes and
sends. Set PIPEHAWK_SHOW_PII=1 to turn masking off."""
from __future__ import annotations

import logging
import os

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
        from .pii import mask_diagnosis
        show = os.environ.get("PIPEHAWK_SHOW_PII", "").strip().lower() in ("1", "true", "yes")
        d = mask_diagnosis(diagnose(f), pii=not show)          # passwords and keys go either way
        text = render(d)
        log.error("\n%s", text)
        for name, err in notify([d]):
            log.warning("PipeHawk could not send to %s: %s", name, err)
    except Exception as e:  # pragma: no cover - last line of defence
        log.warning("PipeHawk could not explain this failure: %s", e)


def on_success(context: dict) -> None:
    """Optional. Tells PipeHawk a task succeeded, so PipeHawk Pro can mark its open incident fixed
    and measure the time to fix. Does nothing without the add-on. Never raises."""
    try:
        from .hooks import resolve
        from .models import Failure

        ti = context.get("task_instance") or context.get("ti")
        dag = context.get("dag")
        dag_id = getattr(ti, "dag_id", None) or getattr(dag, "dag_id", None)
        task_id = getattr(ti, "task_id", None)
        if not (dag_id and task_id):
            return
        run_id = getattr(ti, "run_id", None) or getattr(context.get("dag_run"), "run_id", None)
        ok = Failure(source="airflow", dag_id=dag_id, task_id=task_id, run_id=run_id,
                     try_number=getattr(ti, "try_number", None), status="success")
        for name, err in resolve([ok]):
            log.warning("PipeHawk could not update %s: %s", name, err)
    except Exception as e:  # pragma: no cover - last line of defence
        log.warning("PipeHawk could not record this success: %s", e)
