"""The feedback line: shown once after a normal run at a terminal, never sent anywhere."""
import io
import socket

import pytest

from pipehawk import cli, feedback


class _Tty(io.StringIO):
    def isatty(self):
        return True


def _show(argv, code=0, out=None, err=None, env=None):
    return feedback.should_show(argv, code, out or _Tty(), err or _Tty(), env or {})


def test_line_names_public_issues_page_and_off_switch():
    assert feedback.ISSUES_URL == "https://github.com/chetan864/pipehawk/issues"
    assert feedback.ISSUES_URL in feedback.LINE
    assert feedback.OFF_ENV in feedback.LINE
    assert "\n" not in feedback.LINE


def test_shown_after_normal_run_at_terminal():
    assert _show(["explain"])


def test_printed_to_stderr_only():
    out, err = _Tty(), _Tty()
    feedback.after_run(["explain"], 0, out, err, {})
    assert out.getvalue() == ""
    assert err.getvalue() == feedback.LINE + "\n"


@pytest.mark.parametrize("env", [{"PIPEHAWK_NO_FEEDBACK": "1"}, {"HAWK_NO_FEEDBACK": "1"}, {"CI": "true"},
                                 {"GITHUB_ACTIONS": "true"}])
def test_hidden_by_env(env):
    assert not _show(["explain"], env=env)


@pytest.mark.parametrize("flag", ["--json", "--quiet"])
def test_hidden_for_machine_output(flag):
    assert not _show(["explain", flag])


def test_hidden_when_not_a_terminal():
    assert not _show(["explain"], out=io.StringIO())
    assert not _show(["explain"], err=io.StringIO())


def test_hidden_after_error_help_and_other_commands():
    assert not _show(["explain"], code=2)
    assert not _show([])
    assert not _show(["not-a-run-command"])


def test_makes_no_network_call(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("feedback must not touch the network")
    monkeypatch.setattr(socket, "socket", boom)
    monkeypatch.setattr(socket, "create_connection", boom)
    feedback.after_run(["explain"], 0, _Tty(), _Tty(), {})


def test_main_prints_nothing_extra_in_tests(capsys):
    # pytest's captured output is not a terminal, so a normal CLI run stays unchanged
    with pytest.raises(SystemExit):
        cli.main(["--version"])
    assert feedback.ISSUES_URL not in capsys.readouterr().err
