"""One quiet line, after a normal run, inviting feedback.

It makes no network call and collects nothing: it only prints a link. It shows
only when a person is watching (stdout and stderr are terminals), never with
--json or --quiet, never in CI, and never when PIPEHAWK_NO_FEEDBACK=1 or HAWK_NO_FEEDBACK=1.
"""
import os
import sys

ISSUES_URL = "https://github.com/chetan864/pipehawk/issues"
OFF_ENV = "PIPEHAWK_NO_FEEDBACK"
LINE = ("PipeHawk: tell us what worked, broke or is missing: " + ISSUES_URL
        + " (nothing is sent; hide this with " + OFF_ENV + "=1)")

# Commands that do a real run, and the exit codes that mean the run finished normally.
COMMANDS = frozenset({'plan', 'flow', 'rank', 'brief', 'explain'})
NORMAL_CODES = frozenset({0, 1})
_QUIET_FLAGS = ("--json", "--quiet", "-q")
_CI_VARS = ("CI", "GITHUB_ACTIONS", "GITLAB_CI", "BUILDKITE", "JENKINS_URL", "TF_BUILD", "AIRFLOW_CTX_DAG_ID")


def _isatty(stream) -> bool:
    try:
        return bool(stream.isatty())
    except Exception:  # noqa: BLE001  closed or odd streams
        return False


def _command(argv):
    for tok in argv:
        if not tok.startswith("-"):
            return tok
    return None


def should_show(argv, code, stdout=None, stderr=None, environ=None) -> bool:
    env = os.environ if environ is None else environ
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    if env.get(OFF_ENV) or env.get("HAWK_NO_FEEDBACK"):
        return False
    if any(env.get(v) for v in _CI_VARS):
        return False
    if code not in NORMAL_CODES:
        return False
    args = list(argv)
    if any(a in _QUIET_FLAGS or a.startswith("--json=") for a in args):
        return False
    if _command(args) not in COMMANDS:
        return False
    return _isatty(out) and _isatty(err)


def after_run(argv, code, stdout=None, stderr=None, environ=None) -> None:
    """Print the feedback line to stderr when should_show() says so. Never raises."""
    try:
        argv = sys.argv[1:] if argv is None else argv
        if should_show(argv, code, stdout, stderr, environ):
            err = sys.stderr if stderr is None else stderr
            print(LINE, file=err)
    except Exception:  # noqa: BLE001  a feedback hint must never break a run
        pass
