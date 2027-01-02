"""Append-only B1 journal. Use Ledger(path, readonly=True) for all consumer code."""
from __future__ import annotations

import hashlib
import sqlite3

from .events import local_path, normalize, read_rows
from .models import dumps, loads, require
from .reconcile import reconcile, replay, validate

DDL = """
CREATE TABLE events (
    seq INTEGER PRIMARY KEY,
    event_id TEXT UNIQUE NOT NULL,
    body TEXT NOT NULL,
    fingerprint TEXT NOT NULL
);
CREATE TRIGGER immutable_update BEFORE UPDATE ON events
BEGIN SELECT RAISE(ABORT,'append only'); END;
CREATE TRIGGER immutable_delete BEFORE DELETE ON events
BEGIN SELECT RAISE(ABORT,'append only'); END;
CREATE TRIGGER immutable_replace BEFORE INSERT ON events
WHEN EXISTS (SELECT 1 FROM events WHERE event_id=NEW.event_id OR seq=NEW.seq)
BEGIN SELECT RAISE(ABORT,'append only'); END;
PRAGMA user_version=1;
PRAGMA application_id=1110526257;
"""


def fingerprint(body):
    return hashlib.sha256(body.encode("utf8")).hexdigest()


class Ledger:
    def __init__(self, path, *, readonly=False):
        self.readonly = readonly
        path = local_path(path)
        uri = path.as_uri() + ("?mode=ro" if readonly else "?mode=rwc")
        db = sqlite3.connect(uri, uri=True)
        try:
            db.execute("PRAGMA trusted_schema=OFF")
            if readonly:
                db.execute("PRAGMA query_only=ON")
            else:
                db.execute("BEGIN IMMEDIATE")
                if not db.execute("SELECT 1 FROM sqlite_master").fetchone():
                    require(db.execute("PRAGMA application_id").fetchone()[0] == 0, "foreign database")
                    # Execute statements individually to keep the existing write transaction.
                    statement = ""
                    for line in DDL.splitlines(True):
                        statement += line
                        if sqlite3.complete_statement(statement):
                            db.execute(statement)
                            statement = ""
            require(db.execute("PRAGMA application_id").fetchone()[0] == 1110526257
                    and db.execute("PRAGMA user_version").fetchone()[0] == 1, "not a B1 journal")
            db.commit()
        except BaseException:
            db.close()
            raise
        self._db = db

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self._db.close()

    def pin_read(self):
        """Keep multiple versions of one brief on the same SQLite read transaction until close."""
        require(self.readonly and not self._db.in_transaction, "fresh read-only journal required")
        self._db.execute("BEGIN")

    def history(self):
        result = []
        for seq, uid, body, digest in self._db.execute(
                "SELECT seq,event_id,body,fingerprint FROM events ORDER BY seq"):
            require(seq == len(result)+1 and fingerprint(body) == digest, "journal integrity failure")
            row = normalize(loads(body))
            require(uid == row["event_id"] and dumps(row) == body, "invalid journal row")
            result.append(row)
        return result

    def append(self, rows):
        require(not self.readonly, "read only")
        with self._db as db:
            db.execute("BEGIN IMMEDIATE")
            events = self.history()
            seen = {row["event_id"]: dumps(row) for row in events}
            count = 0
            for raw in rows:
                row = normalize(raw)
                uid, body = row["event_id"], dumps(row)
                if uid in seen:
                    require(seen[uid] == body, "event_id conflict")
                    continue
                db.execute("INSERT INTO events(event_id,body,fingerprint) VALUES (?,?,?)",
                           (uid, body, fingerprint(body)))
                seen[uid] = body
                events.append(row)
                count += 1
            if count:
                validate(events)
        return count

    def import_file(self, path):
        return self.append(read_rows(path))

    def checkpoint(self, event_id, day, *, balances, prices, equity, reason, positions=None):
        return self.append([dict(kind="checkpoint", event_id=event_id, day=day,
                                 balances=balances, prices=prices, equity=equity, reason=reason,
                                 **({} if positions is None else {"positions": positions}))])

    def snapshot(self, as_of, prices, *, corrected_through=None):
        return replay(self.history(), as_of, prices, corrected_through)

    def reconcile(self, day, prices, previous_prices, **options):
        return reconcile(self.history(), day, prices, previous_prices, **options)
