"""Allowlisted, verifiable close evidence shared by capture and offline import."""
from __future__ import annotations

from datetime import datetime, timedelta, time
from hashlib import sha256
import re

from tools.cio_signal_inputs import check
from tools.personal_cio.market_feed import ZONE, instant
from tools.personal_cio.models import dumps, iso

APP_ID = 0x47434131  # GCA1. Not a monitor database.
PROTOCOL = "alert-close-v1"
COLUMNS = {
    "alert_runtime": ("key", "value", "updated_at"),
    "alert_rules": ("id", "code", "direction", "frequency", "target_price", "version",
                    "status", "expires_on", "last_triggered_day", "updated_at"),
    "alert_events": ("id", "rule_id", "rule_version", "dedup_period", "code", "direction",
                     "frequency", "target_price", "quote_price", "quote_time", "sample_time",
                     "created_at", "delivery_mode", "state"),
}
ALERT_TABLES = tuple(COLUMNS)
META = ("protocol", "day", "checked_at", "heartbeat_at", "captured_at", "signals", "digest")
# A valid final poll can sample up to +30s and finish dispatch up to another 30s later.
WATCH_END = timedelta(seconds=65)


def alert_time(value):
    # The producer writes naive Beijing timestamps.
    if re.fullmatch(r"[0-9-]{10}T[0-9:]{8}(?:\.[0-9]{1,6})?", value):
        value += "+08:00"
    return datetime.fromisoformat(instant(value))


def close_time(day):
    return datetime.combine(datetime.fromisoformat(iso(day)).date(), time(15), ZONE)


def _row(row, table):
    # The inspector has already checked codes, directions, modes, dates and prices.
    values = []
    for col in COLUMNS[table]:
        v = row[col]
        if col in ("updated_at", "quote_time", "sample_time", "created_at"):
            v = alert_time(v).isoformat()
        if col == "last_triggered_day" and v is not None:
            v = iso(v)
        if col in ("id", "rule_id", "rule_version", "target_price", "quote_price", "version"):
            check(type(v) is int and v > 0, "invalid_identifier")
        values.append(v)
    return values


def project(source, poll, captured_at):
    """Never persist upstream JSON, SQL schemas, notes, reasons, deliveries or unrelated rules."""
    status, rules, events = poll
    check(source.name == "price_alerts" and source.state == "complete", "incomplete_poll")
    close = close_time(source.day)
    sample = alert_time(status["checked_at"])
    heartbeat = datetime.fromisoformat(source.updated)
    captured = datetime.fromisoformat(instant(captured_at))
    check(close <= sample <= close+timedelta(seconds=30) and sample <= heartbeat <= captured
          and captured <= close+WATCH_END and captured.isoformat() <= source.observed, "capture_time")
    triggered = status.get("triggered", [])
    check(set(triggered) <= {e["id"] for e in events}, "unverified_trigger")
    kept = {e["rule_id"] for e in events}
    kept.update(n for n, r in rules.items() if r["status"] == "active")
    states = {code: dict(state=v["state"], quote_time=alert_time(v["quote_time"]).isoformat())
              for code, v in status["code_states"].items()}
    runtime = dict(checked_at=sample.isoformat(), heartbeat_at=source.updated, triggered=triggered,
                   monitoring_open=status["monitoring_open"], calendar_ok=status["calendar_ok"],
                   quote_ok=status["quote_ok"], code_states=states)
    tables = {
        "alert_runtime": [["status", dumps(runtime), source.updated]],
        "alert_rules": [_row(rules[n], "alert_rules") for n in sorted(kept)],
        "alert_events": [_row(e, "alert_events") for e in events],
    }
    meta = dict(protocol=PROTOCOL, day=source.day, checked_at=sample.isoformat(),
                heartbeat_at=source.updated, captured_at=captured.isoformat(), signals=len(source.rows))
    meta["digest"] = sha256(dumps([meta, tables]).encode("utf8")).hexdigest()
    return meta, tables


def verify_if_sealed(db, source, poll):
    """Legacy monitor copies still use the usual three-table validation."""
    app = db.execute("PRAGMA application_id").fetchone()[0]
    names = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if app != APP_ID and "alert_close" not in names:
        original = tuple(r[1] for r in db.execute("PRAGMA table_xinfo(alert_rules)"))
        check(original != COLUMNS["alert_rules"], "missing_copy_header")
        return None
    check(app == APP_ID and names == set(ALERT_TABLES) | {"alert_close"}, "copy_schema")
    for table, columns in {**COLUMNS, "alert_close": META}.items():
        check(tuple(r[1] for r in db.execute(f"PRAGMA table_xinfo({table})")) == columns, "copy_schema")
    check(db.execute("PRAGMA quick_check").fetchone()[0] == "ok", "damaged_copy")
    rows = db.execute(f"SELECT {','.join(META)} FROM alert_close LIMIT 2").fetchall()
    check(len(rows) == 1, "copy_header")
    meta, tables = project(source, poll, rows[0]["captured_at"])
    check(dict(rows[0]) == meta, "copy_digest")
    # Bind every persisted field, including rows an edited status would otherwise hide.
    for table, expected in tables.items():
        cur = db.execute(f"SELECT {','.join(COLUMNS[table])} FROM {table} ORDER BY 1")
        check([list(row) for row in cur] == expected, "copy_contents")
    return meta
