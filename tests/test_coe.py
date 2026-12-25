import datetime as dt
from pathlib import Path

import pytest

from pipehawk import cli
from pipehawk.classify import diagnose
from pipehawk.coe import draft
from pipehawk.models import Failure

S = Path(__file__).parent / "samples"


@pytest.fixture(autouse=True)
def iso_home(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPEHAWK_HOME", str(tmp_path / "home"))


def test_draft_has_every_coe_section_and_the_fix():
    f = Failure(source="file", log=(S / "airflow_pg_auth.log").read_text(), log_path="airflow_pg_auth.log")
    d = diagnose(f)
    md = draft([d], {"skipped": ["model.shop.daily_sales"]}, now=dt.datetime(2026, 12, 25, 10, 0))
    for h in ("## 1. Summary", "## 2. Impact", "## 3. Timeline", "## 4. Metrics", "## 5. Questions",
              "## 6. Action items", "## 7. Related items"):
        assert h in md
    assert d.title in md and "Blameless" in md
    assert "daily_sales" in md
    assert all(step.replace("|", "/") in md for step in d.fix)
    assert md.count("Why") >= 5


def test_timeline_uses_log_times():
    log = "2026-12-24 01:00:03 INFO start\n2026-12-24T01:07:41 ERROR relation \"orders\" does not exist\n"
    md = draft([diagnose(Failure(source="file", log=log, log_path="x.log"))])
    assert "2026-12-24 01:00:03" in md and "2026-12-24 01:07:41" in md


def test_empty_run():
    assert "nothing to write up" in draft([])


def test_cli_writes_masked_coe(tmp_path, capsys):
    log = tmp_path / "t.log"
    log.write_text("ERROR: password authentication failed for user \"etl\" contact ravi@example.com\n")
    out = tmp_path / "coe.md"
    cli.main(["explain", str(log), "--coe", str(out)])
    md = out.read_text()
    assert "Correction of Errors" in md
    assert "ravi@example.com" not in md       # personal data stays masked in the draft
    assert "draft written" in capsys.readouterr().err
