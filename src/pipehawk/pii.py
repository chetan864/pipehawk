"""Mask personal data (emails, phone numbers, PAN, Aadhaar, card numbers, US SSNs) in text before
it leaves the machine. Built for privacy laws such as India's DPDP Act and GDPR: share the
explanation, not your customers' personal data.

Numbers are only masked when they look real: card numbers must pass the Luhn check and Aadhaar
numbers the Verhoeff check, so ordinary ids, dates and counts stay readable."""
from __future__ import annotations

import copy
import re

EMAIL = re.compile(r"(?<![\w.+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b")
PAN = re.compile(r"\b[A-Z]{3}[ABCFGHJLPT][A-Z]\d{4}[A-Z]\b")
AADHAAR = re.compile(r"(?<![\d-])([2-9]\d{3})[ -]?(\d{4})[ -]?(\d{4})(?![\d-])")
CARD = re.compile(r"(?<![\d-])(?:\d[ -]?){12,18}\d(?![\d-])")
SSN = re.compile(r"(?<!\d)(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}(?!\d)")
PHONE_IN = re.compile(r"(?<![\w+])(?:\+91[ -]?|0)?[6-9]\d{4}[ -]?\d{5}(?!\d)")
PHONE_INTL = re.compile(r"(?<![\w])\+\d{1,3}[ -]?\(?\d{1,4}\)?(?:[ -]?\d{2,4}){2,4}(?!\d)")

# Verhoeff tables (Aadhaar check digit)
_D = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 2, 3, 4, 0, 6, 7, 8, 9, 5], [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
      [3, 4, 0, 1, 2, 8, 9, 5, 6, 7], [4, 0, 1, 2, 3, 9, 5, 6, 7, 8], [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
      [6, 5, 9, 8, 7, 1, 0, 4, 3, 2], [7, 6, 5, 9, 8, 2, 1, 0, 4, 3], [8, 7, 6, 5, 9, 3, 2, 1, 0, 4],
      [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]]
_P = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 5, 7, 6, 2, 8, 3, 0, 9, 4], [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
      [8, 9, 1, 6, 0, 4, 3, 5, 2, 7], [9, 4, 5, 3, 1, 2, 6, 8, 7, 0], [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
      [2, 7, 9, 3, 8, 0, 6, 4, 1, 5], [7, 0, 4, 6, 9, 1, 3, 2, 5, 8]]


def verhoeff_ok(digits: str) -> bool:
    c = 0
    for i, ch in enumerate(reversed(digits)):
        c = _D[c][_P[i % 8][int(ch)]]
    return c == 0


def luhn_ok(digits: str) -> bool:
    total, alt = 0, False
    for ch in reversed(digits):
        n = int(ch)
        if alt:
            n = n * 2 - 9 if n > 4 else n * 2
        total += n
        alt = not alt
    return total % 10 == 0


def _card(m):
    d = re.sub(r"\D", "", m.group(0))
    return "<card>" if 13 <= len(d) <= 19 and luhn_ok(d) else m.group(0)


def _aadhaar(m):
    return "<aadhaar>" if verhoeff_ok("".join(m.groups())) else m.group(0)


def mask(text: str) -> str:
    """Replace personal data in text with labels like <email>. Safe to call on any string."""
    if not text:
        return text
    text = EMAIL.sub("<email>", text)
    text = CARD.sub(_card, text)
    text = AADHAAR.sub(_aadhaar, text)
    text = SSN.sub("<ssn>", text)
    text = PAN.sub("<PAN>", text)
    text = PHONE_IN.sub("<phone>", text)
    text = PHONE_INTL.sub("<phone>", text)
    return text


# Passwords, keys and tokens. These never belong in a report, so they go even when personal data may stay.
_PEM = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"
                  r"(?:.{0,10000}?-----END [A-Z ]*PRIVATE KEY-----|(?:\s*[A-Za-z0-9+/=]{30,})*)", re.S)
_SECRETS = [
    (re.compile(r"""\b([a-z][a-z0-9+.-]{1,30}://[^\s:/@]{0,200}):[^\s"\'<>]{1,400}@""", re.I), r"\1:<secret>@"),
    (re.compile(r"\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}", re.I), r"\1 <secret>"),
    (re.compile(r"\beyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]*"), "<secret>"),
    (re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), "<secret>"),
    (re.compile(r"\b(?:gh[pousr]_|github_pat_|glpat-|xox[abeprs]-|sk-|sk_live_|rk_live_|dapi|AIza)[\w-]{16,}"),
     "<secret>"),
    (re.compile(r"""((?:password|passwd|passphrase|pwd|secret|token|api[_-]?key|access[_-]?key(?:[_-]?id)?|"""
                r"""private[_-]?key|account[_-]?key|credentials?|sig|signature)\\?["']?\s*[=:]\s*)"""
                r"""(?:\\?"[^"]*"|'[^']*'|(?!<secret>)[^\s;&"']+)""", re.I), r"\1<secret>"),
]


def clean(line: str, pii: bool = True) -> str:
    """Text without secrets and, unless pii is False, without personal data."""
    if not line:
        return line
    line = _PEM.sub(lambda m: "<secret>" + "\n" * m.group(0).count("\n"), line)
    for rx, to in _SECRETS:
        line = rx.sub(to, line)
    return mask(line) if pii else line


def mask_diagnosis(d, pii: bool = True):
    """A copy of a Diagnosis without secrets and, unless pii is False, with personal data masked, in everything
    people will read. The original (used locally) is not changed."""
    def c(x):
        return clean(x, pii) if isinstance(x, str) else x
    m = copy.copy(d)
    m.title, m.cause = c(d.title), c(d.cause)
    m.fix = [c(x) for x in d.fix]
    m.sections = [(h, [c(x) for x in ls]) for h, ls in d.sections]

    def match(x):
        x = copy.copy(x)
        x.line, x.groups = c(x.line), {k: c(v) for k, v in (x.groups or {}).items()}
        return x
    m.primary = match(d.primary) if d.primary is not None else None
    m.others = [match(x) for x in d.others]
    f = copy.copy(d.failure)
    f.log, f.label, f.log_path = c(f.log), c(f.label), c(f.log_path)
    m.failure = f
    return m
