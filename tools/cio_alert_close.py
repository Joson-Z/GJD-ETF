"""Capture the last proven close poll without writing to the monitor or sending alerts.

watch runs once in the bounded Beijing closing window. verify reads only a finished copy.
No path defaults, catch-up, backdating, account input, network or scheduler installation.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import time

from etf_monitor.calendar import official_days
from tools.cio_alert_evidence import (
    ALERT_TABLES, APP_ID, COLUMNS, META, WATCH_END, alert_time, close_time, project,
)
from tools.cio_signal_alerts import inspect_poll, read_alerts
from tools.cio_signal_inputs import (
    Gap, InvalidPath, Source, check, checked_path, local_input, read_transaction, snapshot,
)
from tools.personal_cio.cli import SafeParser
from tools.personal_cio.market_feed import ZONE
from tools.personal_cio.models import dumps, iso

BAD_DATA = (LookupError, ValueError, TypeError, AttributeError, ArithmeticError, RecursionError)


def _now():
    return datetime.now(ZONE)


def _trading(day):
    holidays = official_days()
    check(day.year in holidays, "calendar_unknown")
    return day.weekday() < 5 and day not in holidays[day.year]


def _file(path):
    try:
        return checked_path(path)
    except FileNotFoundError:
        return None


def _companions(path):
    return tuple(_file(path.with_name(path.name+s)) for s in ("-wal", "-shm", "-journal"))


@contextmanager
def _reader(path):
    """One read transaction. Never ignore committed WAL frames or copy raw pages."""
    identity = checked_path(path)[:2]
    wal, shm, journal = _companions(path)
    check(not journal and bool(wal) == bool(shm), "journal_transition")
    if not wal:
        # The monitor closes its connection between polls. A quiescent file can
        # be read only if no sidecar appears and file stats stay unchanged.
        with snapshot(path, ALERT_TABLES) as db:
            yield db
        return
    # During an open poll use normal SQLite locking, not immutable or a file copy.
    # At deployment the source volume must also be mounted read-only.
    with read_transaction(path, ALERT_TABLES, immutable=False) as db:
        check(db.execute("PRAGMA journal_mode").fetchone()[0] == "wal", "unexpected_journal")
        yield db
        after = _companions(path)
        check(checked_path(path)[:2] == identity and not after[2] and after[0] and after[1]
              and after[0][:2] == wal[:2] and after[1][:2] == shm[:2], "journal_transition")


def _candidate(path, start, previous, now):
    source = Source("price_alerts", start.date().isoformat(), start.isoformat(), "post_close")
    with _reader(path) as db:
        deadline = time.monotonic() + 0.5
        db.set_progress_handler(lambda: int(time.monotonic() > deadline), 2000)
        check(db.execute("PRAGMA application_id").fetchone()[0] != APP_ID, "not_monitor")
        if previous:
            row = db.execute("SELECT updated_at FROM alert_runtime WHERE key='status'").fetchone()
            check(row, "missing_poll")
            if alert_time(row[0]).isoformat() <= previous["heartbeat_at"]:
                return None
        poll = inspect_poll(db, source)
    finished = now()
    check(start <= finished, "clock_rollback")
    source.observed = finished.isoformat()
    candidate = project(source, poll, source.observed)
    check(not previous or candidate[0]["checked_at"] >= previous["checked_at"], "older_poll")
    return candidate


@contextmanager
def _writer_lock(folder):
    # Independent from production locks. The OS releases it on process exit.
    path = folder/".alert-close.lock"
    _file(path)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        check(os.fstat(fd).st_nlink == 1, "lock_alias")
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Gap("already_running") from None
        yield
    finally:
        os.close(fd)


def _check_copy(path, day, at):
    source = Source("price_alerts", day, at.isoformat(), "post_close")
    meta = read_alerts(source, path)
    check(meta and source.state == "complete", "not_verified_copy")
    return meta


def _write(path, meta, tables):
    with closing(sqlite3.connect(path, timeout=0)) as db:
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
        db.execute(f"PRAGMA application_id={APP_ID}")
        for name, columns in COLUMNS.items():
            db.execute(f"CREATE TABLE {name} ({','.join(columns)}, PRIMARY KEY({columns[0]}))")
            db.executemany(f"INSERT INTO {name} VALUES ({','.join('?'*len(columns))})", tables[name])
        db.execute(f"CREATE TABLE alert_close ({','.join(META)})")
        db.execute(f"INSERT INTO alert_close VALUES ({','.join('?'*len(META))})",
                   [meta[k] for k in META])
        db.commit()


def _publish(dest, candidate, previous, at):
    meta, tables = candidate
    check(not previous or (meta["heartbeat_at"] > previous["heartbeat_at"]
                           and meta["checked_at"] >= previous["checked_at"]), "older_poll")
    with TemporaryDirectory(prefix=".alert-close-", dir=dest.parent) as tmp:
        path = Path(tmp)/dest.name
        with os.fdopen(os.open(path, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600), "wb"):
            pass
        _write(path, meta, tables)
        check(_check_copy(path, meta["day"], at) == meta, "write_mismatch")
        check(not any(_companions(dest)), "busy_destination")
        if _file(dest):
            check(previous and _check_copy(dest, meta["day"], at) == previous, "destination_changed")
        else:
            check(not previous, "destination_changed")
        os.replace(path, dest)
        if os.name == "posix":
            fd = os.open(dest.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)


def _output(folder, day):
    folder = local_input(folder)
    checked_path(folder, directory=True)
    return folder/f"alert-close-{iso(day)}.sqlite"


def verify(output_dir, day, *, now=_now):
    """Offline verification does not peek at the producer. A checksum is not proof of origin."""
    path = _output(output_dir, day)
    check(_trading(datetime.fromisoformat(day).date()), "not_session")
    before = checked_path(path)
    meta = _check_copy(path, day, now())
    with path.open("rb") as stream:
        digest = sha256()
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    check(checked_path(path) == before and not any(_companions(path)), "copy_changed")
    return dict(status="verified", day=day, checked_at=meta["checked_at"],
                heartbeat_at=meta["heartbeat_at"], captured_at=meta["captured_at"],
                signals=meta["signals"], sha256=digest.hexdigest())


def watch(monitor_db, output_dir, *, now=_now, sleep=time.sleep):
    start = now()
    day = start.date().isoformat()
    if not _trading(start.date()):
        return dict(status="non_trading_day", day=day)
    close = close_time(day)
    end = close+WATCH_END
    check(close-timedelta(seconds=30) <= start <= end, "outside_window")
    path, dest = local_input(monitor_db), _output(output_dir, day)
    if path.parent == dest.parent:
        raise InvalidPath()
    with _writer_lock(dest.parent):
        previous = _check_copy(dest, day, start) if _file(dest) else None
        last, reason = start, "no_verified_poll"
        writes = attempts = 0
        # Both bounds matter under clock jumps or a stalled system clock.
        deadline = time.monotonic() + (end-start).total_seconds() + 2
        for _ in range(100):
            at = now()
            check(at >= last, "clock_rollback")
            if at > end or time.monotonic() > deadline:
                break
            last = at
            if at >= close:
                attempts += 1
                try:
                    candidate = _candidate(path, at, previous, now)
                except InvalidPath:
                    raise
                except Gap as exc:
                    reason = exc.args[0]
                except (OSError, sqlite3.Error):
                    reason = "source_unavailable"
                except BAD_DATA:
                    reason = "invalid_source"
                else:
                    if candidate:
                        _publish(dest, candidate, previous, now())
                        previous = candidate[0]
                        writes += 1
            remaining = (end-now()).total_seconds()
            if remaining <= 0:
                break
            sleep(min(1, remaining))
        if not previous:
            return dict(status="unavailable", day=day, attempts=attempts, reason=reason)
        result = verify(dest.parent, day, now=now)
        return dict(result, attempts=attempts, published=writes)


def main(argv=None):
    parser = SafeParser(prog="cio_alert_close", description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    capture = commands.add_parser("watch", allow_abbrev=False)
    capture.add_argument("--monitor-db", required=True)
    receipt = commands.add_parser("verify", allow_abbrev=False)
    receipt.add_argument("--day", required=True)
    for p in (capture, receipt):
        p.add_argument("--output-dir", required=True)
    try:
        args = parser.parse_args(argv)
        if args.command == "watch":
            result = watch(args.monitor_db, args.output_dir, now=_now)
        else:
            result = verify(args.output_dir, iso(args.day), now=_now)
        code = int(result["status"] == "unavailable")
    except InvalidPath:
        result, code = dict(status="rejected", reason="invalid_path"), 2
    except Gap as exc:
        result, code = dict(status="unavailable", reason=exc.args[0]), 1
    except (OSError, sqlite3.Error):
        result, code = dict(status="unavailable", reason="storage_error"), 1
    except BAD_DATA:
        result, code = dict(status="rejected", reason="invalid_input"), 2
    print(dumps(result))
    return code


if __name__ == "__main__":
    sys.exit(main())
