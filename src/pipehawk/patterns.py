"""Block 2 data: the known failure patterns. Each pattern is a few regexes plus a plain-English
cause and fix. Named groups in a regex (like ?P<conn_id>) fill {conn_id} in the text.

To add your own patterns without editing this file, put them in ~/.pipehawk/patterns.json
(see `pipehawk patterns --help-custom`)."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Optional

from .paths import home


@dataclass
class Pattern:
    id: str
    category: str
    title: str
    regexes: tuple
    cause: str
    fix: tuple
    priority: int = 50
    source: Optional[str] = None      # only match logs from this source ("dbt", "airflow")

    def __post_init__(self):
        self.compiled = [re.compile(r, re.IGNORECASE) for r in self.regexes]


# What a placeholder becomes when no value from the log may be shown
PLAIN = {"object": "a table or view", "column": "a column", "conn_id": "this connection", "var": "this variable", "module": "a Python package", "node": "a model", "name": "this task",
         "count": "some", "type_or_target": "for the column's type", "token_or_error": "the place named in the error", "object_or_resource": "something it needs"}


def general(p) -> dict:
    """The explanation without any value from the log. Safe to pass on to a place that must never see data."""
    def plain(text):
        return re.sub(r"(['\"`]?)\{(\w+)\}\1", lambda m: "" if m.group(2).endswith("_part") else PLAIN.get(m.group(2), "it"), text).replace("column a column", "a column")
    return {"title": plain(p.title), "cause": plain(p.cause), "fix": [plain(x) for x in p.fix]}


def P(id, category, title, regexes, cause, fix, priority=50, source=None):
    return Pattern(id, category, title, tuple(regexes), cause, tuple(fix), priority, source)


BUILTIN = [
    # ---------------- configuration ----------------
    P("airflow_conn_missing", "configuration", "Airflow connection is not defined",
      [r"The conn_id `(?P<conn_id>[^`]+)` isn't defined",
       r"conn_id[ =]+['\"]?(?P<conn_id>[\w.-]+)['\"]? (?:is not defined|not found)"],
      "The task asks for the Airflow connection '{conn_id}', but no connection with that id exists "
      "in this Airflow (or in its secrets backend).",
      ["Check the spelling of '{conn_id}' in the DAG code.",
       "Create it: Admin > Connections in the UI, or `airflow connections add {conn_id} ...`.",
       "If you use a secrets backend (Vault, AWS Secrets Manager), check the secret exists there."],
      priority=92),
    P("airflow_variable_missing", "configuration", "Airflow variable is missing",
      [r"Variable (?P<var>[\w.-]+) does not exist", r"KeyError: 'Variable (?P<var>[\w.-]+) does not exist'"],
      "The task reads the Airflow variable '{var}', which has not been created.",
      ["Create it: Admin > Variables, or `airflow variables set {var} <value>`.",
       "Or give it a default in the code: Variable.get('{var}', default_var=...)."],
      priority=92),
    P("snowflake_no_warehouse", "configuration", "No Snowflake warehouse selected",
      [r"No active warehouse selected"],
      "The query ran without a warehouse. The connection or role has no default warehouse.",
      ["Set 'warehouse' in the Airflow connection extras or dbt profile.",
       "Or grant the role a default warehouse: ALTER USER ... SET DEFAULT_WAREHOUSE = ..."],
      priority=88),
    P("python_module_missing", "environment", "Python package is not installed",
      [r"No module named '(?P<module>[^']+)'", r"ModuleNotFoundError: No module named (?P<module>\S+)"],
      "The code imports '{module}', but that package is not installed where the task runs "
      "(the worker, the Docker image or the virtualenv).",
      ["Add the package to requirements.txt (or the Docker image) used by the workers.",
       "Redeploy the workers, then clear the task to re-run it.",
       "If it is your own module, check it is inside the dags/ or plugins/ folder."],
      priority=88),

    # ---------------- credentials and permissions ----------------
    P("auth_failed", "credentials", "Login failed (wrong or expired credentials)",
      [r"password authentication failed for user \\?\"?(?P<user>[^\"\\\s]+)",
       r"Access denied for user '(?P<user>[^']+)'",
       r"Incorrect username or password",
       r"Login failed for user '(?P<user>[^']+)'",
       r"InvalidAccessKeyId|SignatureDoesNotMatch|UnrecognizedClientException",
       r"(?:Expired|Invalid)Token|security token included in the request is (?:expired|invalid)",
       r"\b401 (?:Client Error|Unauthorized)|invalid_grant|authentication token has expired"],
      "The system rejected the login{user_part}. The password, key or token in the connection is "
      "wrong, expired or was rotated.",
      ["Check the credentials in the Airflow connection (or dbt profile / env vars) used by this task.",
       "If secrets are rotated automatically, make sure the new value reached Airflow.",
       "Test the login outside Airflow, then clear the task to re-run it."],
      priority=82),
    P("permission_denied", "permissions", "Permission denied",
      [r"permission denied for (?:table|relation|schema|database|sequence|view) (?P<object>\S+)",
       r"Insufficient privileges to operate on (?P<object>.+)",
       r"\b403 Access Denied: (?P<object>(?:Table|Dataset|Project) [\w:.-]+)|does not have (?:permission|bigquery\.[\w.]+)",
       r"\bAccessDenied\b|AccessDeniedException|\b403 (?:Client Error|Forbidden)",
       r"PermissionError: \[Errno 13\] Permission denied: '(?P<object>[^']+)'",
       r"Permission denied"],
      "The login worked, but the account is not allowed to use {object_or_resource}.",
      ["Grant the missing privilege to the role or user the task runs as.",
       "If it worked before, check whether grants or IAM policies changed recently.",
       "For files, check the folder owner and permissions on the worker."],
      priority=76),

    # ---------------- schema / data ----------------
    P("dbt_ref_missing", "schema", "dbt reference points to a missing model",
      [r"depends on a node named '(?P<node>[^']+)' which (?:was not found|is disabled)"],
      "A model uses ref('{node}') or source(...) that does not exist (renamed, deleted or disabled).",
      ["Search the project for '{node}' and fix the name in ref()/source().",
       "If the model was renamed, update every ref to the new name.",
       "Run `dbt parse` to check before re-running."],
      priority=92, source="dbt"),
    P("table_missing", "schema", "Table or view does not exist",
      [r"(?<!of )relation \"(?P<object>[^\"]+)\" does not exist",
       r"Object '(?P<object>[^']+)' does not exist or not authorized",
       r"Table or view not found: (?P<object>\S+)",
       r"\[TABLE_OR_VIEW_NOT_FOUND\][^`]*`?(?P<object>[^`\s.]+(?:\.[^`\s]+)*)",
       r"Invalid object name '(?P<object>[^']+)'",
       r"Table '(?P<object>[^']+)' doesn't exist",
       r"Table '(?P<object>[^']+)' does not exist",
       r"Table with name (?P<object>[\w.\"]+) does not exist",
       r"Not found: Table (?P<object>\S+)"],
      "The query reads '{object}', which does not exist (or this account cannot see it).",
      ["Check whether the upstream job that builds '{object}' ran and succeeded.",
       "Check the database/schema name: dev vs prod targets often differ.",
       "If the table was renamed or dropped, update the query."],
      priority=84),
    P("column_missing", "schema", "Column does not exist (schema changed)",
      [r"UndefinedColumn: column (?P<column>[\w.]+) does not exist",
       r"column \"(?P<column>[^\"]+)\" (?:of relation \"[^\"]+\" )?does not exist",
       r"invalid identifier '(?P<column>[^']+)'",
       r"\[UNRESOLVED_COLUMN[^\]]*\][^`]*`(?P<column>[^`]+)`",
       r"cannot resolve '`?(?P<column>[^'`]+)`?'",
       r"Unrecognized name: (?P<column>\w+)",
       r"Unknown column '(?P<column>[^']+)'",
       r"Invalid column name '(?P<column>[^']+)'",
       r"Referenced column \"(?P<column>[^\"]+)\" not found",
       r"Column '(?P<column>[^']+)' cannot be resolved"],
      "The query uses column '{column}', which is not in the table. The source schema most likely "
      "changed (column renamed, dropped or not yet added).",
      ["Compare the table's current columns with what the query expects.",
       "Ask the source team whether '{column}' was renamed or removed.",
       "Update the model/query, or add a schema test so this is caught earlier."],
      priority=84),
    P("type_mismatch", "data", "Bad value for the column type",
      [r"invalid input syntax for (?:type )?(?P<type>[\w ]+?):",
       r"Numeric value '(?P<value>[^']*)' is not recognized",
       r"Date '(?P<value>[^']*)' is not recognized|Timestamp '(?P<value2>[^']*)' is not recognized",
       r"\[CAST_INVALID_INPUT\]",
       r"Conversion Error: (?:Could not convert|Type |invalid)|Bad (?:int64|double|bool) value|Could not cast literal|Invalid (?:date|timestamp|NUMERIC value)",
       r"cannot be cast to|could not convert string to float|invalid literal for int\(\)"],
      "A value in the data does not fit the column type (for example text in a number or date "
      "column). New or bad data arrived from the source.",
      ["Find the bad rows: look for values that are not valid {type_or_target}.",
       "Use TRY_CAST / SAFE_CAST, or clean the value in staging.",
       "Tell the source owner if the format changed."],
      priority=74),
    P("duplicate_key", "data", "Duplicate key",
      [r"duplicate key value violates unique constraint \"(?P<constraint>[^\"]+)\"",
       r"Duplicate entry '(?P<value>[^']*)'",
       r"Duplicate row detected during DML action",
       r"MERGE statement attempted to UPDATE or DELETE the same row more than once",
       r"Violation of PRIMARY KEY constraint"],
      "The load tried to insert a row whose key already exists, or the source sent the same key "
      "twice.",
      ["Check the source for duplicate keys in this batch.",
       "Deduplicate before the insert/merge (ROW_NUMBER() ... = 1).",
       "If this is a retry of a half-finished load, make the load idempotent (delete+insert or MERGE)."],
      priority=78),
    P("not_null_violation", "data", "Missing value in a required column",
      [r"null value in column \"(?P<column>[^\"]+)\".*violates not-null constraint",
       r"NULL result in a non-nullable column",
       r"Cannot insert the value NULL into column '(?P<column>[^']+)'"],
      "A required column{column_part} received an empty (NULL) value.",
      ["Find the rows with the missing value in the source.",
       "Fill it with a default, filter those rows, or fix the upstream join."],
      priority=78),
    P("sql_syntax", "code", "SQL syntax error",
      [r"syntax error at or near \"(?P<token>[^\"]+)\"",
       r"SQL compilation error:\s*syntax error",
       r"\[PARSE_SYNTAX_ERROR\]|ParseException",
       r"You have an error in your SQL syntax|Incorrect syntax near"],
      "The SQL text is not valid. Usually a recent code change (missing comma, bad Jinja output).",
      ["Look at the compiled SQL (dbt: target/compiled/...) near {token_or_error}.",
       "Run the query by hand to see the exact error position.",
       "Check the last commit that touched this task or model."],
      priority=68),

    # ---------------- dbt ----------------
    P("dbt_test_failed", "data-quality", "dbt test failed",
      [r"Got (?P<count>\d+) results?, configured to (?:fail|warn) if (?P<cond>.+)"],
      "The data check '{name}' found {count} bad row(s). The model built fine, but the data broke "
      "a rule.",
      ["See the bad rows: `dbt test --select {name} --store-failures`, then query the stored table.",
       "Decide: fix the data upstream, or change the test if the rule is wrong.",
       "If you ran `dbt build`, models downstream were skipped; re-run them after the fix."],
      priority=86, source="dbt"),
    P("dbt_compile", "code", "dbt compilation error",
      [r"(?<!SQL )Compilation Error"],
      "dbt could not turn the model into SQL (bad Jinja, macro or YAML).",
      ["Run `dbt parse` or `dbt compile --select {name}` to see the full message.",
       "Check recent changes to macros and schema.yml files."],
      priority=40, source="dbt"),

    # ---------------- resources / infrastructure ----------------
    P("out_of_memory", "resources", "Out of memory",
      [r"\bMemoryError\b", r"OutOfMemoryError", r"OOMKilled", r"Out of Memory Error|OutOfMemoryException|Resources exceeded during query execution",
       r"Container killed by YARN for exceeding (?:physical )?memory limits",
       r"Negsignal\.SIGKILL|return code -9\b|exit code 137\b|Killed\s*$"],
      "The task used more memory than the worker or container allows, so it was killed.",
      ["Process the data in smaller chunks, or push the work down to the database/Spark.",
       "Raise the memory limit (pod resources, executor memory, worker size).",
       "Check whether today's input is much bigger than usual."],
      priority=74),
    P("disk_full", "resources", "Disk is full",
      [r"No space left on device"],
      "The worker or database ran out of disk space.",
      ["Free space on the worker (old logs, temp files) or increase the volume.",
       "Write temp files to a bigger volume or to object storage."],
      priority=80),
    P("deadlock", "contention", "Lock or deadlock",
      [r"deadlock detected", r"Lock wait timeout exceeded", r"could not obtain lock",
       r"was deadlocked on lock"],
      "Two jobs tried to change the same table at the same time and the database stopped one.",
      ["Clear the task to retry; this is often temporary.",
       "If it repeats, stop overlapping jobs from writing the same table (pools, schedules)."],
      priority=76),
    P("dns_failed", "network", "Host name not found",
      [r"could not translate host name \"(?P<host>[^\"]+)\"",
       r"Name or service not known|Temporary failure in name resolution",
       r"nodename nor servname provided|getaddrinfo failed"],
      "The worker could not look up the server name{host_part}. Wrong host name, or DNS/VPN is down.",
      ["Check the host name in the connection.",
       "Test from the worker: `nslookup <host>`.",
       "Check VPN, private DNS or network changes."],
      priority=72),
    P("connection_refused", "network", "Cannot reach the server",
      [r"Connection refused", r"could not connect to server",
       r"Can't connect to (?:MySQL )?server on '(?P<host>[^']+)'",
       r"Failed to establish a new connection", r"ECONNREFUSED",
       r"Connection reset by peer|server closed the connection unexpectedly"],
      "The worker reached the network but the server did not answer{host_part}. It may be down, "
      "restarting, or blocked by a firewall.",
      ["Check that the database/API is up.",
       "Check host and port in the connection, and firewall/security-group rules.",
       "If it was a short outage, clear the task to retry; consider task retries with a delay."],
      priority=62),
    P("quota_exceeded", "resources", "Quota or spending limit reached",
      [r"Quota exceeded", r"exceeded quota", r"quotaExceeded|billingTierLimitExceeded|bytesBilledLimitExceeded", r"exceeded the resource monitor quota|resource monitor .* has exceeded"],
      "The cloud service refused the query because a quota or a spending limit is used up.",
      ["Look at the service's quota page, and see which limit it was and when it starts again.",
       "Check whether one query reads far more than usual, for example without a filter on the partition.",
       "Raise the limit only if this use is expected."],
      priority=80),
    P("setting_missing", "configuration", "A setting or password is missing where the job runs",
      [r"environment variable (?P<var>\w+) is not set", r"KeyError: '(?P<var>(?-i:[A-Z][A-Z0-9]*_[A-Z0-9_]+))'",
       r"Vault can't be reached|Vault, [\w./-]+: (?:it|there)|Set VAULT_ADDR"],
      "The job looks for a setting or a password, and it isn't there or can't be read.",
      ["Set it on the machine or in the job where the work runs, not only on your own computer.",
       "If it comes from Vault or a secret manager, check that the job's login is valid and may read that path.",
       "Restart the job, because it reads its environment only at the start."],
      priority=86),
    P("columns_dont_match", "schema", "The number of columns doesn't match",
      [r"table \"?[\w.]+\"? has \d+ columns but \d+ values", r"INSERT has more (?:expressions|target columns)", r"Inserted row has wrong column count",
       r"\[INSERT_COLUMN_ARITY_MISMATCH", r"Insert value list does not match column list"],
      "The rows to load have more or fewer columns than the target table.",
      ["Compare the target table's columns with the columns of the query.",
       "Add the new column to the target table, or name the columns in the INSERT."],
      priority=80),
    P("rate_limited", "external", "Rate limited by an API",
      [r"\b429 (?:Client Error|Too Many Requests)", r"Too Many Requests",
       r"ThrottlingException|Rate exceeded|SlowDown|RequestLimitExceeded"],
      "An external API refused requests because too many were sent too fast.",
      ["Add retries with exponential backoff.",
       "Lower parallelism (Airflow pools) for tasks calling this API."],
      priority=72),
    P("sensor_timeout", "upstream", "Sensor gave up waiting",
      [r"AirflowSensorTimeout", r"Sensor has timed out", r"Snap\. Time is OUT"],
      "The sensor waited for its condition (file, partition, other DAG) and it never became true in "
      "time. The real problem is upstream.",
      ["Check the upstream job or data delivery this sensor waits for.",
       "If upstream is just late, raise the sensor timeout or use mode='reschedule'."],
      priority=86),
    P("task_timeout", "timeout", "Task ran too long",
      [r"AirflowTaskTimeout", r"\bTimeout(?:Error|Exception)\b", r"\btimed out\b",
       r"canceling statement due to statement timeout", r"statement timeout"],
      "The task or one of its calls took longer than allowed and was stopped.",
      ["Check whether the input is bigger than usual or a query got slower.",
       "Raise execution_timeout only if the longer run is expected.",
       "Check the remote system for slowness or locks."],
      priority=54),
    P("file_missing", "input", "File not found",
      [r"No such file or directory: '(?P<path>[^']+)'",
       r"FileNotFoundError", r"\bNoSuchKey\b|\bNoSuchBucket\b",
       r"\[PATH_NOT_FOUND\] Path does not exist: (?P<path2>\S+)",
       r"Path does not exist: (?P<path3>\S+)"],
      "The task expected a file{path_part} that is not there. The upstream delivery may be late, "
      "or the path/date in the name is wrong.",
      ["Check that the file was delivered for this run's date.",
       "Check the path template (dates, time zone) against the real file name.",
       "Consider a sensor in front of this task."],
      priority=66),
    P("killed_externally", "infrastructure", "Task was stopped from outside",
      [r"State of this instance has been externally set to (?P<state>\w+)",
       r"Received SIGTERM", r"Detected zombie job", r"Task received SIGTERM signal"],
      "Airflow or the platform stopped the task: someone marked it, the worker was restarted, or "
      "the task stopped sending heartbeats (zombie).",
      ["Check whether someone cleared or marked the task, or a deploy restarted the workers.",
       "If it was a zombie, check worker health and memory around that time.",
       "Clear the task to re-run it."],
      priority=58),
    P("spark_max_result_size", "spark", "Spark result too big for the driver",
      [r"is bigger than spark\.driver\.maxResultSize", r"Total size of serialized results"],
      "A collect(), toPandas() or broadcast sent more data to the driver than it allows.",
      ["Write the result to a table or files instead of collecting it to the driver.",
       "If the driver really needs it, raise spark.driver.maxResultSize and driver memory together."],
      priority=88),
    P("spark_shuffle_fetch", "spark", "Spark lost shuffle data (executor lost)",
      [r"FetchFailedException", r"MetadataFetchFailedException", r"Missing an output location for shuffle",
       r"ExecutorLostFailure", r"Lost executor \d+", r"Container from a bad node"],
      "An executor died or was taken away (memory, spot or preemptible node, node failure), so the "
      "shuffle data it held was lost.",
      ["Look at that executor's own stderr for the reason it died (often out of memory).",
       "Raise executor memory or memoryOverhead, or use more, smaller partitions.",
       "On spot or preemptible nodes, turn on decommissioning or use on-demand nodes for this job."],
      priority=70),   # below out_of_memory: when the line says memory, memory is the cause
    P("spark_broadcast_timeout", "spark", "Spark broadcast join timed out",
      [r"Could not execute broadcast in \d+ secs", r"spark\.sql\.broadcastTimeout"],
      "Spark tried to send a whole table to every executor for a join and it took too long, "
      "usually because the table is bigger than expected.",
      ["Turn off the broadcast for this join (remove the hint, or set "
       "spark.sql.autoBroadcastJoinThreshold=-1).",
       "Check why the smaller side of the join grew."],
      priority=84),
    P("delta_conflict", "contention", "Delta table changed by another job",
      [r"ConcurrentAppendException", r"ConcurrentDeleteReadException", r"ConcurrentDeleteDeleteException",
       r"ConcurrentTransactionException", r"MetadataChangedException", r"ProtocolChangedException"],
      "Two jobs wrote to the same Delta table at the same time and Delta stopped this one to keep "
      "the table correct.",
      ["Retry the task; it usually passes once the other write is done.",
       "Stop the two jobs from overlapping, or make them write to different partitions "
       "(add the partition to the MERGE or UPDATE condition)."],
      priority=82),
    P("spark_skew_or_spill", "spark", "One Spark task far slower than the rest (data skew)",
      [r"Spill(?:ing)? .* to disk .* times so far", r"spark\.sql\.adaptive\.skewJoin",
       r"Task \d+ in stage .* has been running for .* longer than"],
      "A few keys hold most of the rows, so one task does most of the work and runs out of time "
      "or memory.",
      ["Turn on adaptive skew join handling (spark.sql.adaptive.enabled and skewJoin.enabled).",
       "Salt the skewed key, or filter its hot values out and handle them separately."],
      priority=48),
    P("spark_stage_failure", "spark", "Spark job failed",
      [r"Job aborted due to stage failure"],
      "A Spark stage failed. The real reason is usually a few lines further down the stack trace.",
      ["Read the 'Caused by:' line under this error.",
       "Open the Spark UI for the failed stage and look at the failed task's error."],
      priority=30),
    P("bash_nonzero", "code", "Shell command failed",
      [r"Bash command failed\. The command returned a non-zero exit code (?P<code>\d+)",
       r"Command exited with return code (?P<code2>[1-9]\d*)"],
      "The shell command returned an error code{code_part}. The script's own error is just above.",
      ["Read the lines printed by the command just before this message.",
       "Run the same command by hand on the worker."],
      priority=22),
    P("generic_exception", "unknown", "Error in the task code",
      [r"^(?:[\w.]+\.)?(?P<exc>[A-Z]\w*(?:Error|Exception)): (?P<msg>.{3,})$"],
      "The task raised {exc}: {msg}",
      ["Open the full traceback; the last line of your own code in it is where it failed.",
       "If this keeps happening, add a custom pattern for it (`pipehawk patterns --help-custom`)."],
      priority=5),
]


# A repeat inside a repeated group, like (a+)+, can take hours on one long line.
_HEAVY = re.compile(r"\((?:[^()\\]|\\.)*[+*](?:[^()\\]|\\.)*\)(?:[+*]|\{\d+,)")


def load_custom(path=None, problems: Optional[list] = None) -> list:
    """Load user patterns from ~/.pipehawk/patterns.json (a list of objects with the same fields). What had to be left
    out, and why, goes into problems."""
    p = path or (home() / "patterns.json")
    problems = problems if problems is not None else []
    try:
        raw = json.loads(p.read_bytes())
    except FileNotFoundError:
        return []
    except (OSError, ValueError) as e:
        problems.append(f"{p} can't be used, so your own patterns are off: {e}")
        return []
    if not isinstance(raw, list):
        problems.append(f"{p} must be a list of patterns. See: pipehawk patterns --help-custom")
        return []
    out = []
    for n, item in enumerate(raw, 1):
        try:
            regexes = item["regexes"]
            if not isinstance(regexes, list) or not regexes or not all(isinstance(r, str) for r in regexes):
                raise TypeError('"regexes" must be a list of texts')
            heavy = next((r for r in regexes if _HEAVY.search(r)), None)
            if heavy:
                raise TypeError(f"{heavy!r} repeats a repeat, which can hang on a long line")
            out.append(Pattern(id=item["id"], category=item.get("category", "custom"),
                               title=item["title"], regexes=tuple(regexes),
                               cause=item.get("cause", ""), fix=tuple(item.get("fix", [])),
                               priority=int(item.get("priority", 95)), source=item.get("source")))
        except KeyError as e:
            problems.append(f"patterns.json entry {n} was skipped: it has no {e.args[0]!r}")
        except re.error as e:
            problems.append(f"patterns.json entry {n} was skipped: a regex isn't valid ({e})")
        except (TypeError, ValueError, AttributeError) as e:
            problems.append(f"patterns.json entry {n} was skipped: {e}")
    return out


def all_patterns() -> list:
    return load_custom() + BUILTIN


CUSTOM_HELP = """Add your own patterns in ~/.pipehawk/patterns.json, for example:

[
  {
    "id": "vendor_feed_late",
    "category": "upstream",
    "title": "Vendor feed not delivered",
    "regexes": ["NoSuchKey.*vendor/(?P<day>\\\\d{8})"],
    "cause": "The vendor file for {day} has not arrived.",
    "fix": ["Check the vendor SFTP drop", "Re-run after the file lands"],
    "priority": 95
  }
]

Custom patterns are checked before the built-in ones."""
