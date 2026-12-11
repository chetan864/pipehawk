from __future__ import annotations

import os
from pathlib import Path


def home() -> Path:
    """PipeHawk's own folder (settings, custom patterns, add-on data). Override with PIPEHAWK_HOME."""
    p = Path(os.environ.get("PIPEHAWK_HOME") or (Path.home() / ".pipehawk"))
    p.mkdir(parents=True, exist_ok=True)
    return p
