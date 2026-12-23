"""Where add-ons plug in (the lego studs).

- enrichers: run on every Diagnosis before it is shown (blast radius, incident memory, AI explain)
- notifiers: run after a Diagnosis is shown (Slack, Teams, Jira, PagerDuty)
- resolvers: told when a task or model succeeds, so open incidents can be marked fixed
- rank enrichers: add cost, trends and suggested fixes to `pipehawk rank` (0.4.0+)
"""
from __future__ import annotations

_enrichers: list = []
_notifiers: list = []
_resolvers: list = []
_rank_enrichers: list = []


def add_enricher(fn) -> None:
    if fn not in _enrichers:
        _enrichers.append(fn)


def add_notifier(fn) -> None:
    if fn not in _notifiers:
        _notifiers.append(fn)


def add_resolver(fn) -> None:
    if fn not in _resolvers:
        _resolvers.append(fn)


def add_rank_enricher(fn) -> None:
    """fn(report, context, args) may add costs, trends and suggestions to a RankReport."""
    if fn not in _rank_enrichers:
        _rank_enrichers.append(fn)


def rank_enrichers() -> list:
    _load_addons()
    return list(_rank_enrichers)


def resolvers() -> list:
    _load_addons()
    return list(_resolvers)


def resolve(successes: list) -> list:
    """Tell every resolver which tasks or models succeeded. Returns (name, error) for failures."""
    problems = []
    if not successes:
        return problems
    for fn in resolvers():
        try:
            fn(successes)
        except Exception as e:     # bookkeeping must never break a run
            problems.append((getattr(fn, "__name__", "resolver"), str(e)))
    return problems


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
