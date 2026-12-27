# PipeHawk

[Website](https://chetan864.github.io/pipehawk/) · [Guide](https://chetan864.github.io/pipehawk/guide.html) · [Runbook](https://chetan864.github.io/pipehawk/guide.html#runbook) · [Plans](https://chetan864.github.io/pipehawk/#pricing)

**Features:** [Dashboard demo](https://chetan864.github.io/pipehawk/dashboard-demo.html) · [Slow-model ranking](https://chetan864.github.io/pipehawk/#rank) · [Whole runs as a story](https://chetan864.github.io/pipehawk/#flow) · [Spark plans in plain English](https://chetan864.github.io/pipehawk/#plan) · [Agents](https://chetan864.github.io/pipehawk/#agents)

**Get from a red pipeline to a fix without digging through logs.**

When an Airflow task or dbt model fails, you get what broke, why, how to fix it and what else it affects, in plain English. It runs on your own machine.

It's 2 a.m. and a pipeline failed. Instead of scrolling through hundreds of log lines, you get this:

```
PipeHawk  FAILED: load_orders  (dag daily_sales, run scheduled__2026-12-09T02:00:00+00:00, try 2)
--------------------------------------------------------------------------------------------
What        Login failed (wrong or expired credentials)
Why         The system rejected the login for user 'etl_user'. The password, key or token in
            the connection is wrong, expired or was rotated.
Fix         1. Check the credentials in the Airflow connection (or dbt profile / env vars)
            used by this task.
            2. If secrets are rotated automatically, make sure the new value reached Airflow.
            3. Test the login outside Airflow, then clear the task to re-run it.
Evidence    line 14: psycopg2.OperationalError: ... password authentication failed for user "etl_user"
Type        credentials, confidence high
```

- **Local only.** No account, no server, no telemetry. Your logs never leave your machine.
- **Privacy-ready.** Personal data is masked by default (`--mask`, on unless you pass `--show-pii`):
  emails, phone numbers, PAN, Aadhaar, card numbers and SSNs, in the output and in notifications
  (Aadhaar and cards only when their check digits are valid, so ids and dates stay readable).
- **No AI needed.** Known failures are matched by rules: same log in, same answer out.
- **Zero dependencies.** Pure Python 3.9+.
- Works with **Airflow 2 and 3** (log files, REST API, or automatically on failure) and **dbt Core**.

## Install

```bash
pip install pipehawk
```

## Use it

```bash
# any log file
pipehawk explain task.log

# Airflow log folder
pipehawk explain --airflow-logs ~/airflow/logs --dag daily_sales --task load_orders

# Airflow REST API: explains every failed task in the latest failed run
export PIPEHAWK_AIRFLOW_USER=admin PIPEHAWK_AIRFLOW_PASSWORD=...   # or PIPEHAWK_AIRFLOW_TOKEN
pipehawk explain --airflow-url http://localhost:8080 --dag daily_sales

# dbt: reads target/run_results.json (and manifest.json for names)
pipehawk explain --dbt ./my_dbt_project

# every failed task in every DAG over the last day, grouped by cause (pages through the API)
pipehawk explain --airflow-url https://airflow.example.com --all-dags --since 24h

# Spark: a driver log, or a folder of YARN, EMR or Databricks cluster logs (.gz too).
# Only the files with errors are read, the driver first.
pipehawk explain --spark ./application_1700000000000_0042

# a failed Databricks job run (read-only REST API)
export PIPEHAWK_DATABRICKS_HOST=adb-123.azuredatabricks.net PIPEHAWK_DATABRICKS_TOKEN=...
pipehawk explain --databricks-run 123456

# JSON for other tools
pipehawk explain --dbt . --json

# personal data (emails, phone numbers, PAN, Aadhaar, card numbers) is masked by default;
# --mask still works, and --show-pii turns masking off for a log that stays on your machine
pipehawk explain task.log --mask
pipehawk explain task.log --show-pii

# give a plain log a name for PipeHawk Pro's history (default: the file name)
pipehawk explain export.log --name nightly_export
```

Exit code is 0 when every failure was recognised and 1 when one wasn't, which is handy in CI.

Big logs: a log over 5 MB is read as its first 1 MB and its last 4 MB, so memory stays small
(a 1 GB log takes about 30 MB) and the first error, often the real cause in Spark and Java logs,
is still seen.

## Ask an AI assistant without pasting the whole log

The error is one PipeHawk does not know, so you want to ask an AI assistant. The log has 40,000
lines. Pasting it is slow and expensive, and it may hold passwords. Make a brief instead:

```bash
pipehawk brief task.log > brief.txt      # then give brief.txt to the assistant
```

You get PipeHawk's own finding, the lines around the main error, and every repeated line folded
into one pattern with a count, errors first:

```
1x error, line 21001: load finished table refunds status FAILED
4667x warning, lines 1-41999: retry <n> for table <*> after <n>s
27998x other, lines 2-42004: fetched <n> rows from part-<n>.parquet in <n>s
```

- **Same sources as `explain`:** log files, Airflow, Spark, Databricks and dbt.
- **Size limit:** about 2,000 tokens per failure; change it with `--max-tokens`. If patterns are left
  out, the brief says how many. Token counts are estimates.
- **Secrets are always removed**, and personal data is masked unless you pass `--show-pii`. Masking
  can miss things, so read the brief before you share it.
- **Prompt-injection protection:** log text sits between marked lines and is labelled as evidence, not
  instructions. Lines that read like orders to an AI are flagged. This lowers the risk; it cannot
  remove it, so do not let an assistant run commands from a log unchecked.
- **No AI is called.** PipeHawk makes the brief on your machine; you choose where it goes.

In Python: `pipehawk.brief_text(log)`.

| If | Then |
|---|---|
| The brief shows the whole log | The log was short, so folding it would not have saved anything |
| It says part of the log was skipped | The log is over 5 MB; run `brief` on the part you need |
| It says patterns were left out | Raise `--max-tokens` |

## Write the postmortem draft for you

After an incident that mattered, Amazon teams write a Correction of Errors (COE) and Google SRE
teams a blameless postmortem. PipeHawk already knows what failed, why and how to fix it, so it
drafts one:

```
pipehawk explain --dbt ./my_dbt_project --coe incident.md
```

You get the seven COE sections (summary, impact, timeline, metrics, questions, action items,
related items), with the cause, the evidence line, log times, skipped downstream models, the first
two of the five whys and the fixes as action items already filled in. What only your team knows
(who was affected, owners, dates) is marked to fill in. Personal data stays masked, the file stays
on your machine, and no AI is called.

## Find the dbt models that make your run slow

Your dbt run takes too long, but which models should you fix first? After `dbt run` or `dbt build`:

```bash
pipehawk rank --dbt ./my_dbt_project
```

You get the models ranked by run time, each one's share of the run, and the slowest chain: the
chain of models that decides how long the whole run takes, so you know where speeding up a model
actually shortens the run. It also saves `pipehawk-rank/rank.html` and `rank.json`. It reads only
dbt's own `manifest.json` and `run_results.json`, opens no network connection and changes nothing.

PipeHawk Pro adds cost per model (from your warehouse's query history, BigQuery's bytes billed, or
an estimate), which models are getting slower across runs, a suggested fix for each model, and a
CI check that fails when a model gets much slower.

## See what a whole run does

New to a dbt project, or looking at a run that half finished?

```bash
pipehawk flow --dbt ./my_dbt_project                               # dbt, with or without Airflow
pipehawk flow --airflow-url http://localhost:8080 --dag daily_sales   # the latest run of an Airflow DAG
```

```
In short        This run built 2 of 5 models from 2 source tables in 1.0 s. 1 check failed, so 3 later steps didn't run.

Fix this first  stg_customers: customer_id has duplicates (3 rows)
  Why           ... Because of this, 3 later steps didn't run: fct_orders, daily_sales and top_customers.
```

You also get every step from start to end in plain English, and `pipehawk-flow/flow.html` with a picture
([sample](https://chetan864.github.io/pipehawk/flow-sample.html)). It uses fixed rules, calls no AI and only reads.
Tested with dbt Core 1.12 and a live Airflow 3.1.

## Understand a Spark plan

Your Spark query is slow and its plan is a wall of operator names. Print the plan with `df.explain("formatted")`
(or `EXPLAIN FORMATTED SELECT ...`), save it as `plan.txt`, then:

```bash
pipehawk plan plan.txt
```

```
In short        This query reads 2 tables, joins once, groups rows and shuffles rows between machines 3 times.

Worth fixing    A small table is shuffled when it could be copied  (step 7)
  Why           One side of this join is only 31 KB, but both sides are shuffled and sorted.
  Fix           1. Add a hint: large.join(broadcast(small), "key"), or /*+ BROADCAST(small) */ in SQL.
```

You also get every step in order, in plain English, and `pipehawk-plan/plan.html` with a picture of the whole plan
([sample](https://chetan864.github.io/pipehawk/plan-sample.html)). For real sizes, use the event log of a finished run:
`pipehawk plan --event-log PATH --list`, then `--query NUMBER`. In a notebook, `pipehawk.explain_plan(df)` shows the
report under the cell. It uses fixed rules, calls no AI and never runs your query. Tested on 124 plans from Spark 3.5 and 4.x.

## Explain automatically when a task fails

Add one line to your DAG. When a task fails, Airflow itself calls PipeHawk and the explanation
appears in the task log. Nothing polls and nothing runs in the background.

```python
from pipehawk import on_failure, on_success

with DAG("daily_sales", default_args={"on_failure_callback": on_failure,
                                      "on_success_callback": on_success}, ...):
    ...
```

`on_success` is optional. With PipeHawk Pro it marks the task's open incident as fixed, so the
dashboard can show time to fix. Without Pro it does nothing.

Running dbt from Airflow (a `dbt run`, `dbt build` or `dbt test` task)? PipeHawk spots dbt's
output inside the Airflow log and explains the failed model or test by name, the same as
`pipehawk explain --dbt`.

Under `airflow dags test`, Airflow 3 does not pass the error to callbacks, so PipeHawk says so and
points you to `pipehawk explain`. Real scheduler runs work normally.

## What it recognises

`pipehawk patterns` lists them all. Among others:

| Type | Examples |
|---|---|
| Configuration | Airflow connection or variable missing, no Snowflake warehouse, Python package missing |
| Credentials and permissions | password failed, expired AWS/OAuth token, permission denied |
| Schema | table/view missing, column missing (schema change), bad `ref()` in dbt |
| Data | bad value for column type, duplicate key, NULL in required column, **dbt test failures** |
| Resources | out of memory (Python, Kubernetes, YARN/Spark), disk full, deadlock |
| Spark and Delta | result too big for the driver, lost executors and shuffle data, broadcast join timeout, data skew, Delta write conflicts |
| Network | host not found, connection refused, rate limited (429) |
| Airflow | sensor timeout, task timeout, task killed externally / zombie |

Error wording is covered for Postgres, Redshift, MySQL, SQL Server, Snowflake, BigQuery,
Databricks/Spark, Trino and DuckDB.

### Add your own patterns

Put them in `~/.pipehawk/patterns.json`. They are checked before the built-in ones.
Run `pipehawk patterns --help-custom` for the format.

## Python API

```python
import pipehawk

d = pipehawk.explain_text(open("task.log").read())
print(d.title, d.cause, d.fix)

print(pipehawk.explain_plan(df))                    # a Spark DataFrame, or the text of df.explain()
```

## PipeHawk Pro

Paid add-on, same local-first design:

- **Pro / Team:** blast radius (which dbt models, dashboards or Airflow tasks are now broken),
  incident memory ("seen 3 times; last fix was ..."), a local dashboard (failures, top causes,
  repeat offenders, time to fix), Slack and Microsoft Teams messages, ticket drafts, cost and
  slow-down trends per dbt model with a suggested fix for each
- **Enterprise:** Jira or GitHub issues, PagerDuty events, and AI explain for errors no pattern
  knows (off by default; uses your own API key; secrets are removed before anything is sent)

## Use it from your own systems (API)

```
pipehawk api
```

This starts an open API on your own computer and prints its token. From any language:

```
curl http://127.0.0.1:8702/v1/explain \
  -H "Authorization: Bearer YOUR-TOKEN" -H "Content-Type: application/json" \
  -d '{"log": "ERROR - Task failed\nModuleNotFoundError: No module named '\''pandas'\''", "dag_id": "daily_sales", "task_id": "load_orders", "source": "airflow"}'
```

It listens only on your computer unless you choose otherwise. `/openapi.json` describes every call. With `--keys` each app gets
its own token, allowed calls, speed limit and end date. Long work can run in the background: send `Prefer: respond-async`.
[All the calls, a beginner guide and a runbook](https://chetan864.github.io/api.html#pipehawk)

`/v1/explain` also returns `general`: the same explanation without any value from the log. Use it to pass an answer on to a place that must never receive data. [RowHawk](https://chetan864.github.io/rowhawk/) does this: when one of its pipelines fails, the reason and the fix appear next to the run.

## Feedback

After a normal run at a terminal, PipeHawk prints one line on stderr with a link to
[its GitHub issues page](https://github.com/chetan864/pipehawk/issues), where you can say what worked, what broke
or what you'd want next. That's all it does: it makes no network call and sends nothing. The line stays off with
`--json` or `--quiet`, in CI, and when output goes to a file or pipe. To turn it off, set `PIPEHAWK_NO_FEEDBACK=1`
(or `HAWK_NO_FEEDBACK=1` for every Hawk tool).

## Licence

MIT. Made by Chetan Kakkireni.
