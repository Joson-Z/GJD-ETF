"""Explicit local snapshots only. No path discovery or upstream error text in results."""
from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import os
from pathlib import Path
import sqlite3
import stat

from tools.personal_cio.market_feed import instant
from tools.personal_cio.models import loads
from tools.personal_cio.signal_receipts import PROTOCOL, receipt_digest, source_current, source_deadline


class InvalidPath(ValueError):
    """Caller supplied a non-local, aliased or protected input."""


class Gap(ValueError):
    """Only constant, adapter-defined diagnostic codes go here."""


def check(ok, reason="invalid_snapshot"):
    if not ok:
        raise Gap(reason)


def local_input(value):
    """Reject aliases lexically before touching even a parent of a protected path."""
    raw = os.fspath(value)
    if not isinstance(raw, str) or not raw or "\0" in raw or raw.replace("\\", "/").startswith("//"):
        raise InvalidPath()
    path = Path(raw)
    if (path.drive and not path.is_absolute()) or (os.name != "nt" and "\\" in raw):
        raise InvalidPath()
    path = Path.cwd() / path
    parts = tuple(p.casefold() for p in path.parts[1:])
    for i, name in enumerate(parts):
        if (name.endswith((".", " ")) or ":" in name or "~" in name
                or (i and parts[i-1] == "data" and name == "personal")
                or (os.name == "nt" and (os.path.isreserved(name) if hasattr(os.path, "isreserved")
                                         else Path(name).is_reserved()))):
            raise InvalidPath()
    return path


def checked_path(path, *, directory=False):
    """Check each component before opening it. Never follow a directory junction."""
    here = Path(path.anchor)
    for part in path.parts[1:]:
        here /= part
        meta = here.lstat()
        if stat.S_ISLNK(meta.st_mode) or getattr(meta, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise InvalidPath()
    if here == Path(path.anchor):
        raise InvalidPath()
    if directory:
        if not stat.S_ISDIR(meta.st_mode):
            raise InvalidPath()
    elif not stat.S_ISREG(meta.st_mode) or meta.st_nlink != 1:
        raise InvalidPath()
    return meta.st_dev, meta.st_ino, meta.st_size, meta.st_mtime_ns


def _regular(path):
    return checked_path(path)


def document(path):
    path = local_input(path)
    before = _regular(path)
    check(0 < before[2] <= 8 * 1024 * 1024, "invalid_size")
    result = loads(path.read_text(encoding="utf-8-sig"))
    check(isinstance(result, dict) and _regular(path) == before)
    return result


def _sealed(path):
    stamp = _regular(path)
    for suffix in ("-wal", "-shm", "-journal"):
        try:
            path.with_name(path.name + suffix).lstat()
        except FileNotFoundError:
            continue
        raise Gap("live_database")
    return stamp


@contextmanager
def read_transaction(path, tables, *, immutable):
    """The caller guards file identity and sidecars for its own open mode."""
    uri = path.as_uri()+"?mode=ro"+("&immutable=1" if immutable else "")
    with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        check(db.execute("PRAGMA query_only").fetchone()[0] == 1)
        physical = {r["name"] for r in db.execute("PRAGMA main.table_list") if r["type"] == "table"}
        check(set(tables) <= physical, "missing_table")
        yield db


@contextmanager
def snapshot(path, tables):
    """A closed backup only. immutable avoids even read-side creation of SQLite files."""
    path = local_input(path)
    before = _sealed(path)
    with read_transaction(path, tables, immutable=True) as db:
        yield db
    check(_sealed(path) == before, "changed_database")


@dataclass
class Source:
    name: str
    day: str
    observed: str
    session: str
    updated: str | None = None
    expires: str | None = None
    state: str = "complete"
    reason: str = "ok"
    rows: list = field(default_factory=list)

    def clock(self, stamp):
        updated = instant(stamp)
        check(updated[:10] == self.day, "wrong_day")
        check(updated <= self.observed, "future_update")
        self.updated = updated
        if self.session == "intraday":
            end = min(datetime.fromisoformat(updated) + timedelta(minutes=15),
                      datetime.fromisoformat(self.day+"T14:59:59.999999+08:00"))
            self.expires = end.isoformat()
        else:
            self.expires = source_deadline(updated)
            check(updated[11:16] >= "15:00", "early_update")
        check(source_current(updated, self.expires, self.observed, self.session), "expired")

    def partial(self, reason):
        self.state, self.reason = "partial", reason

    def fail(self, reason):
        self.state, self.reason = "error", reason
        self.rows.clear()
        # No upstream clock means a gap. Never stamp a missing source with the import time.
        if not self.expires or self.expires < self.updated:
            self.updated = self.expires = None

    def emit(self, uid, code, direction, stage, summary, **extra):
        check(self.updated and self.expires, "missing_clock")
        self.rows.append(dict(signal_id=uid, source=self.name, symbol=code, direction=direction,
                              stage=stage, signal_day=self.day, observed_at=self.updated,
                              expires_at=self.expires, summary=summary, **extra))

    def receipt(self):
        body = dict(protocol=PROTOCOL, origin="offline", source=self.name, as_of=self.day,
                    updated_at=self.updated, observed_at=self.observed, valid_until=self.expires,
                    state=self.state, row_count=len(self.rows))
        return dict(body, digest=receipt_digest(body, self.rows))
