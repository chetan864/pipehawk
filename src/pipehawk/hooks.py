"""Where add-ons plug in (the lego studs).

- enrichers: run on every Diagnosis before it is shown (blast radius, incident memory, AI explain)
- notifiers: run after a Diagnosis is shown (Slack, Teams, Jira, PagerDuty)
"""
from __future__ import annotations

_enrichers: list = []
_notifiers: list = []


def add_enricher(fn) -> None:
    if fn not in _enrichers:
        _enrichers.append(fn)


def add_notifier(fn) -> None:
    if fn not in _notifiers:
        _notifiers.append(fn)


def enrichers() -> list:
    _load_addons()
    return list(_enrichers)


def notifiers() -> list:
    _load_addons()
    return list(_notifiers)


def notify(diagnoses: list) -> list:
    """Send diagnoses to every notifier. Returns a list of (name, error) for failures."""
    problems = []
    for fn in notifiers():
        try:
            fn(diagnoses)
        except Exception as e:     # a broken webhook must not break the run
            problems.append((getattr(fn, "__name__", "notifier"), str(e)))
    return problems


_loaded = False


def _load_addons() -> None:
    """Load the paid add-on if it is installed. The free core works without it."""
    global _loaded
    if _loaded:
        return
    _loaded = True
    try:
        import pipehawk_pro  # noqa: F401  (registers its enrichers/notifiers on import)
        pipehawk_pro.install()
    except ImportError:
        pass
    except Exception:
        pass
