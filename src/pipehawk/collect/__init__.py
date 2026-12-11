"""Block 1 (Collect): read a failed run from wherever it lives and return Failure objects."""
from __future__ import annotations

from pathlib import Path

from ..models import Failure

MAX_BYTES = 5_000_000   # read at most the last 5 MB of a huge log


def read_text(path) -> str:
    p = Path(path)
    size = p.stat().st_size
    with open(p, "rb") as fh:
        if size > MAX_BYTES:
            fh.seek(size - MAX_BYTES)
        data = fh.read()
    return data.decode("utf-8", errors="replace")


def from_file(path) -> Failure:
    return Failure(source="file", log=read_text(path), log_path=str(path))


def from_text(text: str, name: str = "stdin") -> Failure:
    return Failure(source="file", log=text, log_path=name)
