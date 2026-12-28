"""Publish only the five raw Sina daily bars from a stopped collector.

The caller holds the worker lock. The paper process checks the official
calendar and price/volume alignment again before consuming a pair.
"""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import time


BEIJING = timezone(timedelta(hours=8))
CODES = ('510300', '512480', '515980', '562500', '588170')
MAX_DB_BYTES = 2 * 1024**3


def _size(path, limit):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= limit:
        raise ValueError('unsafe file')
    return info.st_size


@contextmanager
def _history(build, limit):
    path = build / 'data/history.sqlite'
    if build.is_symlink() or path.parent.is_symlink():
        raise ValueError('unsafe archive path')
    size = _size(path, limit)
    # immutable=1 must not silently omit a transaction still in a sidecar.
    if any(os.path.lexists(str(path) + suffix) for suffix in ('-wal', '-journal')):
        raise ValueError('unsealed archive')
    db = sqlite3.connect(path.absolute().as_uri() + '?mode=ro&immutable=1', uri=True)
    try:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA query_only=ON')
        deadline = time.monotonic() + 3
        db.set_progress_handler(lambda: time.monotonic() > deadline, 10000)
        if not db.execute("""SELECT 1 FROM sqlite_master WHERE name='daily'
                             AND type='table' AND sql LIKE 'CREATE TABLE %'""").fetchone():
            raise ValueError('no physical daily table')
        yield db, size
    finally:
        db.close()


def _rows(db, symbol, count):
    columns = 'day,close' if symbol == 'sh000300' else 'day,open,high,low,close,volume'
    rows = db.execute(f"""SELECT {columns} FROM daily
                         WHERE symbol=? ORDER BY day DESC LIMIT ?""", (symbol, count)).fetchall()
    if len(rows) != count:
        raise ValueError('missing daily bar')
    for day, *values in rows:
        parsed = date.fromisoformat(day)
        if parsed.isoformat() != day or parsed.weekday() >= 5:
            raise ValueError('invalid day')
        if not all(type(x) in (int, float) and math.isfinite(x) and x > 0 for x in values):
            raise ValueError('invalid values')
        if symbol == 'sh000300':
            continue
        op, high, low, close, volume = values
        if not (low <= op <= high and low <= close <= high and volume == int(volume)):
            raise ValueError('invalid daily bar')
    return rows


def _packet(candidate, source, now):
    if now.utcoffset() is None:
        raise ValueError('missing timezone')
    now = now.astimezone(BEIJING)
    cutoff = now.date() - timedelta(days=int(now.hour < 16))
    while cutoff.weekday() >= 5:
        cutoff -= timedelta(days=1)
    day = cutoff.isoformat()
    bars = {}
    with _history(source.resolve(strict=True), MAX_DB_BYTES) as (old, size), \
            _history(candidate, min(MAX_DB_BYTES, size + 64 * 1024**2)) as (new, _):
        anchor_day = _rows(old, 'sh000300', 1)[0][0]
        if anchor_day >= day:
            raise ValueError('archive already current')
        for code in ('000300', *CODES):
            symbol = 'sh' + code
            latest, anchor = _rows(new, symbol, 2)
            if (latest[0] != day or anchor[0] != anchor_day
                    or anchor != _rows(old, symbol, 1)[0]):
                raise ValueError('date or anchor mismatch')
            if code in CODES:
                bars[code] = [list(anchor[1:]), list(latest[1:])]
    return dict(version=1, source='sina_daily', day=day, anchor_day=anchor_day,
                captured_at=now.isoformat(timespec='seconds'), bars=bars)


def _write(folder, packet):
    folder.mkdir(mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(folder.lstat().st_mode):
        raise ValueError('unsafe daily channel')
    path = folder / 'daily.json'
    if os.path.lexists(path):
        _size(path, 16384)
        previous = json.loads(path.read_bytes())
        if previous['day'] >= packet['day']:
            # Preserve the first capture time and never revise a published day in place.
            if previous != {**packet, 'captured_at': previous['captured_at']}:
                raise ValueError('conflicting daily packet')
            return
    out = tempfile.NamedTemporaryFile(dir=folder, delete=False)
    tmp = Path(out.name)
    try:
        with out:
            out.write(json.dumps(packet, allow_nan=False, sort_keys=True).encode())
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, path)
        if os.name == 'posix':
            fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        tmp.unlink(missing_ok=True)


def publish_daily(candidate: Path, source: Path, root: Path, now: datetime) -> bool:
    """Best effort only. Leave the main refresh failure and its retry policy intact."""
    try:
        packet = _packet(candidate, source, now)
        _write(root / 'daily-channel', packet)
    except Exception as exc:
        print('daily channel skipped', type(exc).__name__, flush=True)
        return False
    print('daily channel ready', packet['day'], len(packet['bars']), flush=True)
    return True
