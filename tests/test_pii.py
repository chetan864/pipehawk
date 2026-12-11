import json

import pytest

import pipehawk
from pipehawk import cli
from pipehawk.pii import luhn_ok, mask, mask_diagnosis, verhoeff_ok

VALID_AADHAAR = "234123412346"
INVALID_AADHAAR = "234123412340"


@pytest.mark.parametrize("raw,label", [
    ("ValueError: bad row for priya.sharma+test@example.co.in", "<email>"),
    ("customer phone +91 98765 43210 rejected", "<phone>"),
    ("mobile=9876543210,", "<phone>"),
    ("contact 09876543210", "<phone>"),
    ("call +1 415 555 0132 for support", "<phone>"),
    ("pan ABCPE1234F invalid", "<PAN>"),
    ("aadhaar " + VALID_AADHAAR[:4] + " " + VALID_AADHAAR[4:8] + " " + VALID_AADHAAR[8:], "<aadhaar>"),
    ("aadhaar=" + VALID_AADHAAR, "<aadhaar>"),
    ("card 4111 1111 1111 1111 declined", "<card>"),
    ("card=4111111111111111", "<card>"),
    ("ssn 123-45-6789", "<ssn>"),
])
def test_masks_personal_data(raw, label):
    out = mask(raw)
    assert label in out, out


@pytest.mark.parametrize("keep", [
    "run scheduled__2026-12-09T02:00:00+00:00, try 2",
    "[2026-12-10, 02:00:05 UTC] {taskinstance.py:1851} ERROR",
    'connection to server at "pg-prod.internal" (10.0.4.12), port 5432 failed',
    "Got 3 results, configured to fail if != 0",
    "order_id=" + INVALID_AADHAAR,
    "invocation b7e1c0d2-3f4a-4c55-9e21-0a1b2c3d4e5f",
    "card 4111 1111 1111 1112",              # fails Luhn: not a card
    "elapsed 1234567 ms, rows 9876543",
    "user etl_user on schema RAW.SHOP.ORDERS",
    "s3://bucket/vendor/20261210/prices.csv",
])
def test_keeps_debugging_details(keep):
    assert mask(keep) == keep


def test_check_digits():
    assert luhn_ok("4111111111111111") and not luhn_ok("4111111111111112")
    assert verhoeff_ok(VALID_AADHAAR) and not verhoeff_ok(INVALID_AADHAAR)


def test_mask_diagnosis_leaves_original_alone():
    d = pipehawk.explain_text("ERROR: duplicate key value violates unique constraint \"users_email_key\" "
                              "DETAIL: Key (email)=(asha@example.com) already exists.")
    m = mask_diagnosis(d)
    assert "asha@example.com" in d.primary.line or "asha@example.com" in d.failure.log
    assert "asha@example.com" not in json.dumps(m.to_dict()) and "asha@example.com" not in m.failure.log


def test_cli_mask_flag(tmp_path, capsys):
    f = tmp_path / "t.log"
    f.write_text("psycopg2.errors.UniqueViolation: duplicate key value violates unique constraint "
                 "\"customers_pkey\" DETAIL: Key (phone)=(9876543210) already exists.")
    cli.main(["explain", str(f)])
    assert "9876543210" in capsys.readouterr().out
    cli.main(["explain", str(f), "--mask"])
    out = capsys.readouterr().out
    assert "9876543210" not in out and "<phone>" in out
