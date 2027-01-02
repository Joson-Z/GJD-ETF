"""Closing poll evidence and event projection. Only allowlisted columns cross SQLite."""
from __future__ import annotations

from datetime import datetime, timedelta
import re

from etf_monitor.quotes import (
    AFTERNOON_END, AFTERNOON_START, DEFAULT_MAX_STALENESS, MORNING_END, MORNING_START,
    classify_security, in_monitor_window,
)
from tools.cio_alert_evidence import ALERT_TABLES, alert_time as _stamp, verify_if_sealed
from tools.cio_signal_inputs import check, snapshot
from tools.personal_cio.models import iso, loads


def _symbol(code):
    check(re.fullmatch("[0-9]{6}", code), "invalid_code")
    classify_security(code)


def _fresh(quote, sample):
    t = quote.time()
    return (timedelta() <= sample - quote <= DEFAULT_MAX_STALENESS
            and ((MORNING_START <= t <= MORNING_END and in_monitor_window(sample) == "morning")
                 or (AFTERNOON_START <= t <= AFTERNOON_END and in_monitor_window(sample) == "afternoon")))


def _poll(db, source):
    row = db.execute("SELECT value,updated_at FROM alert_runtime WHERE key='status'").fetchone()
    check(row, "missing_poll")
    status = loads(row["value"])
    hb, sample = _stamp(status["heartbeat_at"]), _stamp(status["checked_at"])
    check(hb == _stamp(row["updated_at"]), "heartbeat_mismatch")
    source.clock(hb.isoformat())
    check(sample.date() == hb.date() and timedelta() <= hb-sample <= DEFAULT_MAX_STALENESS,
          "stale_sample")
    if source.session == "intraday":
        source.expires = min(source.expires, (sample+DEFAULT_MAX_STALENESS).isoformat())
        check(source.observed <= source.expires, "stale_sample")
    else:
        close = datetime.combine(sample.date(), AFTERNOON_END, sample.tzinfo)
        check(close - DEFAULT_MAX_STALENESS <= sample <= close + DEFAULT_MAX_STALENESS,
              "no_closing_sample")
    # The worker writes another heartbeat on idle ticks. That is NOT a successful poll.
    check(in_monitor_window(sample) and status["monitoring_open"] is True
          and status["calendar_ok"] is True and status["quote_ok"] is True
          and not status.get("calendar_reason") and not status.get("quote_reason"), "poll_failed")
    states = status["code_states"]
    check(type(states) is dict, "invalid_poll")
    for code, item in states.items():
        _symbol(code)
        if (item["state"] != "ok" or item.get("reason")
                or not _fresh(_stamp(item["quote_time"]), sample)):
            source.partial("incomplete_quotes")
    return status, hb


def _rules(db, source, hb):
    rules = {}
    for r in db.execute(
        "SELECT id,code,direction,frequency,target_price,version,status,expires_on,"
        "last_triggered_day,updated_at FROM alert_rules WHERE status!='deleted'"
    ):
        _symbol(r["code"])
        check(all(type(r[k]) is int and r[k] > 0 for k in ("id", "version", "target_price"))
              and r["status"] in ("active", "paused", "triggered", "expired")
              and r["direction"] in ("lte", "gte") and r["frequency"] in ("daily", "once")
              and (r["expires_on"] is None or iso(r["expires_on"]))
              and _stamp(r["updated_at"]) <= hb, "inconsistent_rules")
        rules[r["id"]] = r
    return rules


def _events(db, source, hb, rules):
    # Message content, delivery diagnostics and recipients are deliberately never selected.
    found, event_ids, accepted = {}, set(), []
    deleted = {r[0] for r in db.execute("SELECT id FROM alert_rules WHERE status='deleted'")}
    for e in db.execute(
        "SELECT id,rule_id,rule_version,dedup_period,code,direction,frequency,target_price,"
        "quote_price,quote_time,sample_time,created_at,delivery_mode,state FROM alert_events "
        "WHERE substr(quote_time,1,10)=? OR substr(sample_time,1,10)=? OR dedup_period=? "
        "ORDER BY id", (source.day,)*3
    ):
        event_ids.add(e["id"])
        if e["rule_id"] in deleted or e["state"] in ("cancelled", "test") or e["delivery_mode"] == "test":
            continue
        r = rules.get(e["rule_id"])
        check(r, "missing_rule")
        if e["rule_version"] < r["version"]:
            continue
        check(not r["expires_on"] or r["expires_on"] >= source.day, "expired_rule")
        check(e["rule_version"] == r["version"] and all(
            e[k] == r[k] for k in ("code", "direction", "frequency", "target_price")
        ), "rule_mismatch")
        check((e["delivery_mode"] == "record" and e["state"] == "recorded")
              or (e["delivery_mode"] == "qq" and e["state"] in (
                  "pending", "sending", "accepted", "rejected", "unknown", "expired", "recorded")),
              "invalid_event")
        period = source.day if r["frequency"] == "daily" else "ONCE"
        quote, sample = _stamp(e["quote_time"]), _stamp(e["sample_time"])
        check(e["dedup_period"] == period and quote.date() == hb.date()
              and _fresh(quote, sample) and sample <= _stamp(e["created_at"]) <= hb, "event_time")
        price, target = e["quote_price"], r["target_price"]
        check(type(price) is int and price > 0
              and (price <= target if r["direction"] == "lte" else price >= target), "event_price")
        found[r["id"], r["version"], period] = r
        accepted.append(e)
    return found, event_ids, accepted


def inspect_poll(db, source):
    """One transaction for poll, active coverage, event proof and normalized signals."""
    status, hb = _poll(db, source)
    rules = _rules(db, source, hb)
    active = {r["code"] for r in rules.values() if r["status"] == "active"
              and (not r["expires_on"] or r["expires_on"] >= source.day)}
    if not active <= status["code_states"].keys():
        source.partial("missing_quotes")
    events, ids, accepted = _events(db, source, hb, rules)
    latest = status.get("triggered", [])
    check(type(latest) is list and all(type(n) is int and n in ids for n in latest),
          "missing_trigger")
    today = {r["id"] for r in rules.values() if r["last_triggered_day"] == source.day}
    if not today <= {key[0] for key in events}:
        source.partial("missing_event")
    for (rule, version, period), r in sorted(events.items()):
        code = r["code"]
        label = "达到下限" if r["direction"] == "lte" else "达到上限"
        source.emit(f"alert:{rule}:{version}:{period}", code, "watch", "triggered",
                    f"{code} {label}，仅核对到价记录")
    return status, rules, accepted


def read_alerts(source, path):
    with snapshot(path, ALERT_TABLES) as db:
        poll = inspect_poll(db, source)
        return verify_if_sealed(db, source, poll)
