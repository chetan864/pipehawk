"""Block 1 (Collect): read a failed run from wherever it lives and return Failure objects."""
from __future__ import annotations

from pathlib import Path

from ..models import Failure

MAX_BYTES = 5_000_000   # a bigger log is read as its first HEAD_BYTES and its last part
HEAD_BYTES = 1_000_000  # Spark and Java put the first, real error near the top of a long log


def _encoding(head: bytes) -> str:
    """PowerShell's `>` saves UTF-16, which read as UTF-8 shows no errors at all."""
    if head.startswith(b"\xff\xfe"):
        return "utf-16-le"
    if head.startswith(b"\xfe\xff"):
        return "utf-16-be"
    if len(head) > 3 and head[:2000].count(0) * 4 > len(head[:2000]):        # no mark, but every other byte is zero
        return "utf-16-le" if head[1] == 0 else "utf-16-be"
    return "utf-8"


def _decode(data: bytes, enc: str = "utf-8", at: int = 0) -> str:
    if enc != "utf-8" and at % 2:              # cut in the middle of a character
        data = data[1:]
    text = data.decode(enc, errors="replace")
    return text[1:] if text.startswith("\ufeff") else text


def read_text(path, max_bytes: int = None) -> str:
    """The log's text. A huge log is read as its start and its end, so memory stays small and
    both the first error (often the cause) and the last one are seen. .gz logs (EMR, YARN
    aggregation in S3) are read too."""
    max_bytes = MAX_BYTES if max_bytes is None else max_bytes
    head_bytes = min(HEAD_BYTES, max_bytes // 5)
    p = Path(path)
    if p.suffix == ".gz":
        import gzip
        head, tail, total = b"", _Tail(max_bytes - head_bytes), 0
        with gzip.open(p, "rb") as fh:
            head = fh.read(head_bytes)
            total = len(head)
            while True:
                chunk = fh.read(1 << 20)
                if not chunk:
                    break
                total += len(chunk)
                tail.add(chunk)
        rest = tail.get()
        if total <= max_bytes:
            return _decode(head + rest, _encoding(head))
        enc = _encoding(head)
        return _decode(head, enc) + _gap(total - len(head) - len(rest)) + _decode(rest, enc, total - len(rest))
    size = p.stat().st_size
    with open(p, "rb") as fh:
        if size <= max_bytes:
            data = fh.read()
            return _decode(data, _encoding(data))
        head = fh.read(head_bytes)
        fh.seek(size - (max_bytes - head_bytes))
        tail = fh.read()
    enc = _encoding(head)
    return _decode(head, enc) + _gap(size - len(head) - len(tail)) + _decode(tail, enc, size - len(tail))


def _gap(n: int) -> str:
    # the word PipeHawk keeps this line out of the pattern search
    return f"\n... [PipeHawk skipped {n / 1e6:.1f} MB in the middle of this log] ...\n"


class _Tail:
    """The last `limit` bytes of a stream, kept in memory as a few chunks."""

    def __init__(self, limit: int):
        self.limit, self.parts, self.size = limit, [], 0

    def add(self, chunk: bytes):
        self.parts.append(chunk)
        self.size += len(chunk)
        while self.parts and self.size - len(self.parts[0]) >= self.limit:
            self.size -= len(self.parts.pop(0))

    def get(self) -> bytes:
        data = b"".join(self.parts)
        return data[-self.limit:] if len(data) > self.limit else data


def from_file(path) -> Failure:
    return Failure(source="file", log=read_text(path), log_path=str(path))


def from_text(text: str, name: str = "stdin") -> Failure:
    return Failure(source="file", log=text, log_path=name)
