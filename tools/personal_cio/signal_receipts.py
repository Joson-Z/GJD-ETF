"""Offline scope for four external signal feeds. No I/O or inferred empty snapshots.

A receipt binds the source's own update time, local capture time, declared
completeness and exact normalized rows *before* filtering by any private plan.
The checksum detects drift. It does not prove source identity.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from .ledger import fingerprint
from .market_feed import instant
from .models import dumps, iso, require
from .signals import SOURCES, _parse

FEEDS = tuple(sorted(SOURCES - {"registered_plans"}))
PROTOCOL = "cio-signal-scope-v1"
FIELDS = {"protocol", "origin", "source", "as_of", "updated_at", "observed_at",
          "valid_until", "state", "row_count", "digest"}
ISSUES = {"missing": "缺回执", "invalid": "回执与明细不符", "duplicate": "回执重复",
          "partial": "只取到部分数据", "error": "来源失败", "wrong_day": "日期不符",
          "late": "截止时尚不可见", "expired": "来源已过期", "early": "缺收盘后更新",
          "rollback": "来源时间倒退", "conflict": "同一时点出现不同版本"}

# Keep this verifier pure. The export test pins these ranges to etf_monitor.calendar.OFFICIAL.
_HOLIDAYS = {
    2025: ("01-01", "01-28/02-04", "04-04/04-06", "05-01/05-05", "05-31/06-02", "10-01/10-08"),
    2026: ("01-01/01-03", "02-15/02-23", "04-04/04-06", "05-01/05-05", "06-19/06-21",
           "09-25/09-27", "10-01/10-07"),
    2027: ("01-01/01-03", "02-05/02-13", "04-03/04-05", "05-01/05-05", "06-09",
           "09-15", "10-01/10-07"),
}


def _open(day):
    md = day.isoformat()[5:]
    return day.weekday() < 5 and not any(h[:5] <= md <= h[-5:] for h in _HOLIDAYS[day.year])


def source_deadline(updated):
    """Same version at close and next pre-open. Unknown years never extend the clock."""
    stamp = datetime.fromisoformat(updated)
    normal = (stamp + timedelta(days=1)).isoformat()
    day = stamp.date()
    if stamp.hour < 15 or day.year not in _HOLIDAYS or not _open(day):
        return normal
    day += timedelta(days=1)
    while day.year in _HOLIDAYS and not _open(day):
        day += timedelta(days=1)
    if day.year not in _HOLIDAYS:
        return normal
    return max(normal, day.isoformat()+"T09:29:59.999999+08:00")


def source_current(updated, expires, cutoff, session):
    if cutoff > expires:
        return False
    if datetime.fromisoformat(cutoff) - datetime.fromisoformat(updated) <= timedelta(days=1):
        return True
    return session == "pre_open" and cutoff[:10] == source_deadline(updated)[:10]


@dataclass(frozen=True)
class SourceCheck:
    source: str
    state: str
    as_of: str | None = None
    updated_at: str | None = None
    observed_at: str | None = None
    valid_until: str | None = None
    row_count: int | None = None
    digest: str | None = None
    # Retain last accepted snapshot across gaps. Re-stamping an old import
    # cannot move the upstream clock or alter its deadline.
    last_update: str | None = None
    last_version: str | None = None
    last_capture: str | None = None


def receipt_digest(body, rows):
    """Hash a normalized envelope and its complete row set, independent of row order."""
    return fingerprint(dumps([body, sorted(dumps(r) for r in rows)]))


def synthetic_silence(day, observed_at, valid_until):
    """Explicit fixtures only. These receipts cannot authorize non-synthetic evidence."""
    result = []
    for feed in FEEDS:
        body = dict(protocol=PROTOCOL, origin="synthetic", source=feed, as_of=day,
                    updated_at=observed_at, observed_at=observed_at, valid_until=valid_until,
                    state="complete", row_count=0)
        result.append(dict(body, digest=receipt_digest(body, [])))
    return result


def _verify(header, rows, synthetic):
    require(set(header) == FIELDS and header["protocol"] == PROTOCOL
            and header["origin"] == ("synthetic" if synthetic else "offline")
            and header["state"] in ("complete", "partial", "error"), "invalid source receipt")
    require(type(header["row_count"]) is int and header["row_count"] == len(rows)
            and (header["state"] != "error" or not rows), "signal count mismatch")
    day = iso(header["as_of"])
    observed = instant(header["observed_at"])
    body = {k: header[k] for k in FIELDS-{"digest"}}
    if (not synthetic and header["state"] == "error" and header["updated_at"] is None
            and header["valid_until"] is None):
        # A missing file has no upstream clock. Validate the empty gap's shape
        # and checksum, never accept rows or advance the last good source cursor.
        require(day <= observed[:10] and header["digest"] == receipt_digest(body, []),
                "invalid unclocked source error")
        return day, None, observed, None, None
    updated, expires = instant(header["updated_at"]), instant(header["valid_until"])
    require(updated[:10] == day and updated <= observed and updated <= expires, "invalid source chronology")
    require(expires <= source_deadline(updated), "unbounded source lifetime")
    require(header["digest"] == receipt_digest(body, rows), "invalid receipt digest")
    seen, symbols = set(), {}
    for row in rows:
        s = _parse(row, updated)
        require(s is not None and (s.signal_id, s.observed_at) not in seen, "invalid signal timing")
        require(symbols.setdefault(s.signal_id, s.symbol) == s.symbol, "changed signal symbol")
        seen.add((s.signal_id, s.observed_at))
    # Source version excludes local re-observation. Represent offsets consistently.
    body.pop("observed_at")
    body.update(updated_at=updated, valid_until=expires)
    return day, updated, observed, expires, receipt_digest(body, rows)


def _inspect(feed, receipts, rows, previous, day, cutoff, session, synthetic, minutes):
    cursor = (dict(last_update=previous.last_update, last_version=previous.last_version,
                   last_capture=previous.last_capture) if previous else {})

    def gap(reason):
        return SourceCheck(feed, reason, **cursor)

    if not receipts:
        return gap("missing")
    if len(receipts) != 1:
        return gap("duplicate")
    header = receipts[0]
    try:
        value_day, updated, observed, expires, version = _verify(header, rows, synthetic)
    except (ValueError, TypeError, OverflowError, ArithmeticError, RecursionError):
        return gap("invalid")
    if observed > cutoff:
        return gap("late")
    if value_day != day:
        return gap("wrong_day")
    if updated is None:
        return gap("error")
    if session != "intraday" and updated[11:16] < "15:00":
        return gap("early")
    if previous and previous.last_update:
        if updated < previous.last_update or observed < previous.last_capture:
            return gap("rollback")
        if updated == previous.last_update and version != previous.last_version:
            return gap("conflict")
    if header["state"] != "complete":
        return gap(header["state"])
    if session == "intraday":
        # A long declared lifetime cannot turn a delayed morning scan into a later live signal.
        span = datetime.fromisoformat(cutoff)-datetime.fromisoformat(updated)
        if span > timedelta(minutes=minutes):
            return gap("expired")
        expires = min(expires, (datetime.fromisoformat(updated)+timedelta(minutes=minutes)).isoformat(),
                      day+"T14:59:59.999999+08:00")
    if not source_current(updated, expires, cutoff, session):
        return gap("expired")
    return SourceCheck(feed, "ok", value_day, updated, observed, expires, len(rows), header["digest"],
                       updated, version, observed)


def verify_sources(signals, receipts, *, as_of, cutoff_at, session, synthetic, previous=(),
                   max_intraday_minutes=15):
    """Each feed stands on its own. Missing/invalid feeds supply no new or closing events."""
    require(type(receipts) in (tuple, list) and type(signals) in (tuple, list)
            and type(synthetic) is bool and session in ("pre_open", "intraday", "post_close")
            and type(max_intraday_minutes) is int and 1 <= max_intraday_minutes <= 1440,
            "invalid signal receipt scope")
    day, cutoff = iso(as_of), instant(cutoff_at)
    require(day <= cutoff[:10], "invisible source day")
    old = {r.source: r for r in previous}
    require(not previous or len(previous) == len(old) == len(FEEDS) and set(old) == set(FEEDS),
            "invalid prior source scope")
    checks = []
    verified = []
    groups = {feed: ([], []) for feed in FEEDS}
    for group, items in enumerate((receipts, signals)):
        for item in items:
            require(type(item) is dict and item.get("source") in FEEDS, "unknown external source")
            groups[item["source"]][group].append(item)
    for feed, (heads, rows) in groups.items():
        result = _inspect(feed, heads, rows, old.get(feed), day, cutoff, session, synthetic, max_intraday_minutes)
        checks.append(result)
        if result.state == "ok":
            verified.extend(rows)
    return tuple(checks), tuple(verified)


def complete(checks):
    return tuple(r.source for r in checks) == FEEDS and all(r.state == "ok" for r in checks)
