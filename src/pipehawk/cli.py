"""pipehawk command line."""
from __future__ import annotations

import argparse
import os
import sys

from . import __version__
from . import feedback
from .classify import diagnose
from .collect import from_file, from_text
from .hooks import notify
from .report import render_all, to_json

EXAMPLES = """examples:
  pipehawk explain task.log
  pipehawk explain --airflow-logs ~/airflow/logs --dag daily_sales --task load_orders
  pipehawk explain --airflow-url http://localhost:8080 --dag daily_sales
  pipehawk explain --dbt ./my_dbt_project
  pipehawk explain --airflow-url https://airflow.example.com --all-dags --since 24h
  pipehawk explain --spark ./yarn-logs/application_1700000000000_0042
  pipehawk explain --databricks-run 123456
  cat task.log | pipehawk explain -
  pipehawk brief task.log        (a short version of the log for an AI assistant)
  pipehawk rank --dbt ./my_dbt_project   (which dbt models make the run slow)
  pipehawk flow --dbt ./my_dbt_project   (what the whole run does, with a picture)
  pipehawk plan plan.txt        (a Spark plan in plain English, with a picture)

Airflow API login: set PIPEHAWK_AIRFLOW_USER and PIPEHAWK_AIRFLOW_PASSWORD,
or PIPEHAWK_AIRFLOW_TOKEN. Databricks: set PIPEHAWK_DATABRICKS_HOST and PIPEHAWK_DATABRICKS_TOKEN."""


def since_iso(text: str) -> str:
    """24h, 7d, 90m or a date/time -> an ISO time in UTC for the Airflow API."""
    import datetime as dt
    import re
    t = str(text).strip()
    m = re.fullmatch(r"(\d+)\s*([mhd])", t)
    if m:
        n, unit = int(m.group(1)), m.group(2)
        delta = {"m": dt.timedelta(minutes=n), "h": dt.timedelta(hours=n), "d": dt.timedelta(days=n)}[unit]
        when = dt.datetime.now(dt.timezone.utc) - delta
    else:
        try:
            when = dt.datetime.fromisoformat(t.replace("Z", "+00:00"))
        except ValueError:
            raise SystemExit(f"--since must look like 24h, 7d or 2026-12-21 (got {t!r}).") from None
        if when.tzinfo is None:
            when = when.replace(tzinfo=dt.timezone.utc)
    return when.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _collect(a):
    """Return (failures, run_info)."""
    if a.dbt:
        from .collect.dbt import failures
        return failures(a.dbt, include_warn=a.include_warn)
    if a.spark:
        from .collect.spark import from_spark_logs
        return [from_spark_logs(a.spark, a.name)], None
    if a.databricks_run:
        from .collect.spark import DatabricksRuns
        runs = DatabricksRuns(os.environ.get("PIPEHAWK_DATABRICKS_HOST", ""),
                              os.environ.get("PIPEHAWK_DATABRICKS_TOKEN", ""))
        return runs.failures(a.databricks_run), None
    if a.airflow_url and (a.since or a.all_dags):
        from .collect.airflow import AirflowAPI
        api = AirflowAPI(a.airflow_url,
                         user=os.environ.get("PIPEHAWK_AIRFLOW_USER"),
                         password=os.environ.get("PIPEHAWK_AIRFLOW_PASSWORD"),
                         token=os.environ.get("PIPEHAWK_AIRFLOW_TOKEN"))
        fails = api.failures_since(since_iso(a.since or "24h"), None if a.all_dags else a.dag, most=a.max)
        if len(fails) >= a.max:
            print(f"pipehawk: showing the first {a.max} failed tasks; raise --max to see more.", file=sys.stderr)
        return fails, None
    if a.airflow_url:
        from .collect.airflow import AirflowAPI
        api = AirflowAPI(a.airflow_url,
                         user=os.environ.get("PIPEHAWK_AIRFLOW_USER"),
                         password=os.environ.get("PIPEHAWK_AIRFLOW_PASSWORD"),
                         token=os.environ.get("PIPEHAWK_AIRFLOW_TOKEN"))
        return api.failures(a.dag, a.run, a.task, a.try_number), None
    if a.airflow_logs:
        from .collect.airflow import from_log_folder
        if not a.task:
            raise SystemExit("--airflow-logs needs --task (use --airflow-url to find failed tasks).")
        return [from_log_folder(a.airflow_logs, a.dag, a.task, a.run, a.try_number)], None
    if a.log == "-":
        return [from_text(sys.stdin.read())], None
    if a.log:
        if not os.path.isfile(a.log):
            raise SystemExit(f"File not found: {a.log}")
        return [from_file(a.log)], None
    raise SystemExit("Give a log file, '-' for stdin, --airflow-logs, --airflow-url or --dbt. "
                     "See: pipehawk explain --help")


def _failures(a):
    """_collect with the checks and names that explain and brief share."""
    if (a.airflow_url or a.airflow_logs) and not a.dag and not (a.airflow_url and a.all_dags):
        raise SystemExit("Airflow sources need --dag (or --all-dags with --airflow-url).")
    try:
        fails, info = _collect(a)
    except (RuntimeError, OSError) as e:
        raise SystemExit(f"pipehawk: {e}")
    if a.name:
        for f in fails:
            if not (f.task_id or f.node):
                f.label = a.name
    return fails, info


def cmd_brief(a) -> int:
    from .brief import make_brief
    fails, _ = _failures(a)
    briefs = [make_brief(f, a.max_tokens, a.mask) for f in fails]
    if a.json:
        import json
        print(json.dumps(briefs, indent=2))
    elif briefs:
        print("\n\n".join(b["text"] for b in briefs))
    else:
        print("pipehawk: no failures found, so there is nothing to brief.", file=sys.stderr)
    if briefs:        # on stderr, so the brief can be piped into another tool
        was, now = sum(b["log_tokens"] for b in briefs), sum(b["brief_tokens"] for b in briefs)
        print(f"pipehawk: about {was:,} tokens of log, {now:,} in the brief (estimates). "
              "Read it before sharing: masking can miss things.", file=sys.stderr)
    return 0


def cmd_explain(a) -> int:
    fails, info = _failures(a)
    diags = [diagnose(f) for f in fails]
    from .pii import mask_diagnosis
    shown = [mask_diagnosis(d, a.mask) for d in diags]      # --show-pii keeps personal data; secrets always go
    _pattern_problems()
    print(to_json(shown, info) if a.json else render_all(shown, info))
    if getattr(a, "coe", None):
        from .coe import draft
        with open(a.coe, "w", encoding="utf-8") as fh:
            fh.write(draft(shown, info))
        print(f"pipehawk: Correction of Errors draft written to {a.coe} (fill in the marked blanks)",
              file=sys.stderr)
    if a.notify and shown:
        for name, err in notify(shown):
            print(f"pipehawk: could not send to {name}: {err}", file=sys.stderr)
    if info and info.get("passed"):
        from .hooks import resolve
        from .models import Failure
        ok = [Failure(source="dbt", node=uid, status="success") for uid in info["passed"]]
        for name, err in resolve(ok):
            print(f"pipehawk: could not update {name}: {err}", file=sys.stderr)
    if not diags:
        return 0
    return 0 if all(d.known for d in diags) else 1


def cmd_rank(a) -> int:
    from . import ranking
    from .hooks import rank_enrichers
    try:
        if a.manifest:
            manifest, default_runs = a.manifest, os.path.join(os.path.dirname(a.manifest) or ".", "run_results.json")
        else:
            manifest, default_runs = ranking.locate(a.dbt or ".")
        rep, ctx = ranking.analyze(manifest, a.runs or [default_runs])
    except (ranking.ArtifactError, OSError) as e:
        raise SystemExit(f"pipehawk: {e}")
    code = 0
    for fn in rank_enrichers():
        try:
            code = max(code, fn(rep, ctx, a) or 0)
        except SystemExit:
            raise
        except ValueError as e:          # a wrong option, such as an unknown warehouse size
            raise SystemExit(f"pipehawk: {e}")
        except Exception as e:           # an add-on must never break the free ranking
            rep.notes.append(f"An add-on could not run: {e}")
    if a.json:
        print(ranking.to_json(rep))
    else:
        print(ranking.to_text(rep, top=a.top))
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        with open(os.path.join(a.out, "rank.html"), "w", encoding="utf-8") as fh:
            fh.write(ranking.to_html(rep))
        with open(os.path.join(a.out, "rank.json"), "w", encoding="utf-8") as fh:
            fh.write(ranking.to_json(rep))
        print(f"Saved {os.path.join(a.out, 'rank.html')} and rank.json", file=sys.stderr)
    return code


def cmd_flow(a) -> int:
    from . import flow, ranking
    try:
        if a.airflow_url:
            if not a.dag:
                raise SystemExit("--airflow-url needs --dag, the name of the DAG to explain.")
            from .collect.airflow import AirflowAPI
            api = AirflowAPI(a.airflow_url, user=os.environ.get("PIPEHAWK_AIRFLOW_USER"), password=os.environ.get("PIPEHAWK_AIRFLOW_PASSWORD"),
                             token=os.environ.get("PIPEHAWK_AIRFLOW_TOKEN"))
            rep = flow.airflow_flow_from(api, a.dag, a.run, a.mask)
        else:
            rep = flow.dbt_flow_from(a.dbt or ".", a.mask)
    except (ranking.ArtifactError, RuntimeError, OSError) as e:
        raise SystemExit(f"pipehawk: {e}")
    print(flow.to_json(rep) if a.json else flow.to_text(rep))
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        path = os.path.join(a.out, "flow.html")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(flow.to_html(rep))
        print(f"\nSaved the picture and the story: {path}", file=sys.stderr)
    return 1 if a.fail_on_problem and any(f.level == "high" for f in rep.findings) else 0


def cmd_plan(a) -> int:
    from . import planparse, sparkplan
    if bool(a.file) == bool(a.event_log):
        raise SystemExit("Give the saved output of df.explain(), '-' for stdin, or --event-log PATH. See: pipehawk plan --help")
    try:
        if a.event_log:
            qs = []
            for q in planparse.event_log(a.event_log):
                try:
                    r = sparkplan.explain_plan(q.text, a.mask, _query_name(q, a.mask), q.seconds)
                except planparse.PlanError:
                    continue
                if any(s.kind != "other" for s in r.steps):      # leave out commands such as CREATE VIEW
                    qs.append((q, r))
            if not qs:
                raise SystemExit("pipehawk: this log has no queries with a plan to explain.")
            if a.list:
                print(f"{'QUERY':>5}  {'SECONDS':>9}  {'TO FIX':>6}  WHAT")
                for q, r in qs[:a.top]:
                    print(f"{q.id:>5}  {f'{q.seconds:,.1f}' if q.seconds >= 0 else 'not done':>9}  {sum(f.level != 'low' for f in r.findings):>6}  {r.name[:70]}")
                if len(qs) > a.top:
                    print(f"{len(qs) - a.top} more. Raise --top to see them.")
                return 0
            rep = next((r for q, r in qs if q.id == a.query), None) if a.query is not None else qs[0][1]
            if rep is None:
                raise SystemExit(f"pipehawk: no query {a.query} in this log. See them with --list.")
            if a.query is None and len(qs) > 1 and not a.json:
                print(f"This log has {len(qs)} queries. Here is the slowest. See the others with --list, then --query NUMBER.\n", file=sys.stderr)
        else:
            if a.file == "-":
                text = sys.stdin.read()
            else:
                if not os.path.isfile(a.file):
                    raise SystemExit(f"File not found: {a.file}")
                if os.path.getsize(a.file) > planparse.MAX_TEXT * 4:
                    raise SystemExit("pipehawk: this file is too large for one plan. For a Spark event log, use --event-log.")
                with open(a.file, "rb") as fh:
                    raw = fh.read()
                text = raw.decode("utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig", errors="replace")
            if text[:300].lstrip().startswith('{"Event"'):
                raise SystemExit("pipehawk: this is a Spark event log. Use: pipehawk plan --event-log " + (a.file if a.file != "-" else "FILE"))
            rep = sparkplan.explain_plan(text, a.mask, "" if a.file == "-" else os.path.splitext(os.path.basename(a.file))[0])
    except (planparse.PlanError, OSError) as e:
        raise SystemExit(f"pipehawk: {e}")
    print(sparkplan.to_json(rep) if a.json else sparkplan.to_text(rep))
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        path = os.path.join(a.out, "plan.html")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(sparkplan.to_html(rep))
        print(f"\nSaved the picture and the story: {path}", file=sys.stderr)
    limit = {"high": ("high",), "medium": ("high", "medium")}.get(a.fail_on, ())
    return 1 if any(f.level in limit for f in rep.findings) else 0


def _query_name(q, mask) -> str:
    from .pii import clean
    return clean(" ".join(q.description.split()), mask) or f"query {q.id}"


def _pattern_problems() -> None:
    from .patterns import load_custom
    problems: list = []
    load_custom(problems=problems)
    for p in problems:
        print(f"pipehawk: {p}", file=sys.stderr)


def cmd_patterns(a) -> int:
    from .patterns import CUSTOM_HELP, all_patterns
    if a.help_custom:
        print(CUSTOM_HELP)
        return 0
    _pattern_problems()
    for p in all_patterns():
        src = f" [{p.source}]" if p.source else ""
        print(f"{p.id:<24} {p.category:<14} {p.title}{src}")
    return 0


def _source_args(e) -> None:
    e.add_argument("log", nargs="?", help="a log file, or '-' to read stdin")
    e.add_argument("--airflow-logs", metavar="DIR", help="Airflow base log folder")
    e.add_argument("--airflow-url", metavar="URL", help="Airflow web server URL (REST API)")
    e.add_argument("--dag", help="DAG id")
    e.add_argument("--task", help="task id (default with --airflow-url: every failed task)")
    e.add_argument("--run", help="run id (default: the newest / latest failed run)")
    e.add_argument("--try", dest="try_number", type=int, help="attempt number")
    e.add_argument("--all-dags", action="store_true",
                   help="with --airflow-url: every failed task in every DAG (see --since)")
    e.add_argument("--since", help="with --airflow-url: failed runs since 24h, 7d or a date (default 24h)")
    e.add_argument("--max", type=int, default=200, help="most failed tasks to explain at once (default 200)")
    e.add_argument("--spark", metavar="PATH",
                   help="a Spark driver log, or a folder of YARN, EMR or Databricks cluster logs (.gz too)")
    e.add_argument("--databricks-run", metavar="RUN_ID", help="a failed Databricks job run (REST API, read only)")
    e.add_argument("--dbt", metavar="PATH", help="dbt project or target folder")
    e.add_argument("--include-warn", action="store_true", help="dbt: also explain warnings")
    e.add_argument("--name", help="a name for a plain log (default: the file name), used in history")


def _main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pipehawk",
                                 description="Explain why an Airflow task or dbt model failed.")
    ap.add_argument("--version", action="version", version=f"pipehawk {__version__}")
    sub = ap.add_subparsers(dest="cmd")

    e = sub.add_parser("explain", help="explain a failure",
                       formatter_class=argparse.RawDescriptionHelpFormatter, epilog=EXAMPLES)
    _source_args(e)
    e.add_argument("--json", action="store_true", help="print JSON for other tools")
    e.add_argument("--mask", dest="mask", action="store_true", default=True,
                   help="hide personal data (emails, phones, PAN, Aadhaar, cards, SSNs) in the output "
                        "and in notifications (on by default; kept so older commands still work)")
    e.add_argument("--show-pii", dest="mask", action="store_false",
                   help="show personal data unmasked (only for a log that stays on your machine)")
    e.add_argument("--coe", metavar="FILE.md",
                   help="also write a Correction of Errors (postmortem) draft, Amazon style, to this file")
    e.add_argument("--notify", action="store_true",
                   help="also send to configured notifiers (Slack etc., add-on)")
    e.set_defaults(fn=cmd_explain)

    b = sub.add_parser("brief", help="shorten a failed run's log for an AI assistant (no AI is called)")
    _source_args(b)
    b.add_argument("--max-tokens", type=int, default=2000,
                   help="most tokens in each failure's brief, estimated (default 2000, at least 500)")
    b.add_argument("--json", action="store_true", help="print JSON for other tools")
    b.add_argument("--show-pii", dest="mask", action="store_false", default=True,
                   help="keep personal data (secrets are still removed)")
    b.set_defaults(fn=cmd_brief)

    r = sub.add_parser("rank", help="which dbt models make your run slow (reads dbt's run files)")
    r.add_argument("--dbt", metavar="PATH", help="dbt project or target folder (default: this folder)")
    r.add_argument("--manifest", help="path to manifest.json (instead of --dbt)")
    r.add_argument("--runs", nargs="+", metavar="PATH",
                   help="run_results files, folders or patterns (default: the target folder's run_results.json)")
    r.add_argument("--top", type=int, default=15, help="rows to show (default 15)")
    r.add_argument("--json", action="store_true", help="print JSON for other tools")
    r.add_argument("--out", default="pipehawk-rank", help="folder for rank.html and rank.json ('' to skip)")
    r.set_defaults(fn=cmd_rank)

    w = sub.add_parser("flow", help="explain a whole dbt run or Airflow DAG from start to end, with a picture (no AI is called)",
                       formatter_class=argparse.RawDescriptionHelpFormatter, epilog="""dbt, however you run it (by hand, in CI or from Airflow):
  pipehawk flow --dbt ./my_dbt_project      after dbt build, dbt run or dbt compile
Airflow 2 or 3:
  pipehawk flow --airflow-url http://localhost:8080 --dag daily_sales      its latest run
Airflow API login: set PIPEHAWK_AIRFLOW_USER and PIPEHAWK_AIRFLOW_PASSWORD, or PIPEHAWK_AIRFLOW_TOKEN.""")
    w.add_argument("--dbt", metavar="PATH", help="dbt project folder or target folder (default: current folder)")
    w.add_argument("--airflow-url", metavar="URL", help="Airflow web server URL (REST API, read only)")
    w.add_argument("--dag", help="with --airflow-url: the DAG to explain")
    w.add_argument("--run", metavar="RUN_ID", help="with --airflow-url: this run (default: the latest)")
    w.add_argument("--json", action="store_true", help="print JSON for other tools")
    w.add_argument("--out", default="pipehawk-flow", help="folder for flow.html, which has the picture ('' to skip)")
    w.add_argument("--fail-on-problem", action="store_true", help="exit with code 1 if something failed, for CI")
    w.add_argument("--show-pii", dest="mask", action="store_false", default=True, help="keep personal data from messages and descriptions (secrets are still removed)")
    w.set_defaults(fn=cmd_flow)

    s = sub.add_parser("plan", help="explain a Spark plan in plain English, with a picture (no AI is called)",
                       formatter_class=argparse.RawDescriptionHelpFormatter, epilog="""save the plan first, in your notebook or script:
  df.explain("formatted")          copy what it prints into plan.txt
  EXPLAIN FORMATTED SELECT ...     the same, in Spark SQL or Databricks SQL
then:
  pipehawk plan plan.txt
  pipehawk plan --event-log ./spark-events/app-20261224 --list
  pipehawk plan --event-log ./spark-events/app-20261224 --query 7""")
    s.add_argument("file", nargs="?", help="a file with the output of df.explain(), or '-' to read stdin")
    s.add_argument("--event-log", metavar="PATH", help="a finished application's Spark event log (file or folder). Shows real sizes")
    s.add_argument("--list", action="store_true", help="with --event-log: list the queries, slowest first")
    s.add_argument("--query", type=int, metavar="NUMBER", help="with --event-log: explain this query (default: the slowest)")
    s.add_argument("--top", type=int, default=20, help="with --list: queries to show (default 20)")
    s.add_argument("--json", action="store_true", help="print JSON for other tools")
    s.add_argument("--out", default="pipehawk-plan", help="folder for plan.html, which has the picture ('' to skip)")
    s.add_argument("--fail-on", choices=["high", "medium"], help="exit with code 1 if there is a problem of this level or worse, for CI")
    s.add_argument("--show-pii", dest="mask", action="store_false", default=True, help="keep personal data from filters (secrets are still removed)")
    s.set_defaults(fn=cmd_plan)

    from .server import setup as api_setup
    api_setup(sub)

    p = sub.add_parser("patterns", help="list the failure patterns PipeHawk knows")
    p.add_argument("--help-custom", action="store_true", help="how to add your own patterns")
    p.set_defaults(fn=cmd_patterns)

    try:      # the paid add-on adds its commands (history, note, notify setup ...)
        import pipehawk_pro
        pipehawk_pro.register(sub)
    except ImportError:
        pass

    a = ap.parse_args(argv)
    if not getattr(a, "fn", None):
        ap.print_help()
        return 0
    return a.fn(a)


def main(argv=None):
    code = _main(argv)
    feedback.after_run(argv, code)   # one feedback line for a person at a terminal; sends nothing
    return code


if __name__ == "__main__":
    sys.exit(main())
