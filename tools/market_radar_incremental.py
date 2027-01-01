"""Reuse checked closes only inside the independent market radar ledger."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal as D, InvalidOperation

from tools import market_radar_fetch as feed
from tools import market_radar_store as store

CACHE_VERSION = 1
WINDOW = 81
REVIEW_INTERVAL = 20
MAX_AGE = timedelta(hours=12)


def recent(stamp, now):
    try:
        age = now-datetime.fromisoformat(stamp)
        return timedelta(0) <= age < MAX_AGE
    except (TypeError, ValueError):
        return False


def fingerprint(rows, events):
    # Bind a receipt to the actual series, including volume, turnover and future actions.
    h = hashlib.sha256()
    for d in sorted(rows):
        h.update(repr((d, rows[d])).encode())
    h.update(repr(sorted(events)).encode())
    return h.hexdigest()


def last_check(db, code, day):
    row = db.execute("""SELECT c.state,c.detail FROM radar_checks c JOIN radar_runs r
        ON c.run_id=r.run_id WHERE c.code=? AND c.check_type='core' AND r.target_day=?
        AND r.kind IN ('backfill','update-core') AND r.ended_at IS NOT NULL
        ORDER BY c.run_id DESC LIMIT 1""", (code, day)).fetchone()
    if not row:
        return None, {}
    detail = json.loads(row[1])
    return row[0], detail if isinstance(detail, dict) else {}


@dataclass
class Seed:
    prices: dict
    events: list
    review_day: str
    pending: dict | None = None
    audit: bool = False


def review_due(db, previous, day):
    """Audit the oldest full check first, avoiding a burst after the initial import."""
    dates = feed.sessions(day)
    if len(dates) < 2:
        return None
    prior = dates[-2]
    candidates = []
    # Include already-completed symbols so a partial retry can't rotate a second auditor.
    oldest_fresh = dates[-(REVIEW_INTERVAL-len(feed.POOL)):]
    for c, d in previous.items():
        if d in (prior, day):
            status, detail = last_check(db, c, prior)
            reviewed = detail.get("review_day", prior)
            if status == "ok" and reviewed not in oldest_fresh:
                candidates.append((reviewed, c))
    return min(candidates)[1] if candidates else None


def prepare(db, code, previous, day, now, audit=None):
    """Return a current receipt, a checked prior close, or neither (full network audit)."""
    status, detail = last_check(db, code, day)
    if previous == day:
        if (status == "ok" and detail.get("cache_version") == CACHE_VERSION
                and recent(detail.get("observed_at"), now)):
            rows, events, _ = store.verify_series(db, code, day)
            if not detail.get("hash") or detail.get("series") != fingerprint(rows, events):
                raise ValueError("cache_mismatch")
            if rows[day][1][-1] is None:
                # Reuse the independently verified price proof to repair ONLY turnover.
                key, q, _, _ = json.loads(store.adj_rows(db, code)[day][1][-1])
                return detail, feed.Packet({day: rows[day][1]}, [e for _, _, e in events],
                                           {day: (key, tuple(q))}, True, detail["observed_at"])
            return detail, None
        return None, None

    dates = feed.expected(code, day)
    if len(dates) <= WINDOW or previous != dates[-2]:
        return None, None
    # Stagger independent full raw/F10/turnover audits. A missed audit cannot defer forever.
    sessions = feed.sessions(day)
    old_status, old = last_check(db, code, previous)
    if old_status != "ok" or not old.get("hash"):
        return None, None
    review = old.get("review_day", previous)
    if review not in sessions[-REVIEW_INTERVAL:-1]:
        return None, None
    rows, events, _ = store.verify_series(db, code, previous)
    if "series" in old and old["series"] != fingerprint(rows, events):
        raise ValueError("cache_mismatch")
    prior = {d: rows[d][1] for d in dates[-WINDOW:-1]}
    return None, Seed(prior, [e for _, _, e in events], review, detail.get("pending"), code == audit)


def repair_amount(client, code, day, packet):
    """Match both price and volume. No re-fetch of a successful price or event source."""
    amount = feed.turnover(client, code, day, day)
    if not amount:
        return False
    vals = packet.prices[day]
    new = feed.turnover_map(amount, day, day, {day}).get(day)
    if new is None:
        return False
    if new[:5] != vals[:5]:
        raise ValueError("raw_mismatch")
    packet.prices[day] = new
    return True


def receipt(db, code, day, packet, seed):
    return {
        "cache_version": CACHE_VERSION,
        "observed_at": packet.observed_at,
        "series": fingerprint(store.raw_rows(db, code), store.active(store.action_map(db, code))),
        "review_day": seed.review_day if seed else day,
        "raw_source": "qt" if packet.snapshot_day else "day",
        "rolling_audit": bool(seed and seed.audit),
    }


def unit_receipts(db, day, rows, now):
    """A recheck can confirm an unchanged value without issuing a duplicate revision."""
    ready = {}
    seen = set()
    for c, detail in db.execute("""SELECT c.code,c.detail FROM radar_checks c
            JOIN radar_runs r ON c.run_id=r.run_id
            WHERE c.check_type='units' AND r.kind='update-units'
            AND r.target_day=? AND r.ended_at IS NOT NULL ORDER BY c.run_id DESC""", (day,)):
        if c in seen:
            continue
        seen.add(c)
        valid = json.loads(detail).get("target_ok")
        row = rows.get((c, day))
        if valid and row and row[1] == "ok" and valid["shares"] == row[2] and recent(valid["at"], now):
            ready[c, day] = valid["at"]
        if len(seen) == len(feed.POOL):
            break
    return ready


def closing_bar(code, day, qt, last_row):
    """Validate a separate same-session raw quote. Never derive raw OHLC from qfq."""
    if not isinstance(qt, list) or len(qt) < 58:
        return None
    if qt[2] != code:
        raise ValueError("wrong_instrument")
    try:
        stamp = datetime.strptime(qt[30], "%Y%m%d%H%M%S").replace(tzinfo=feed.CN)
        if stamp.hour < 15 or stamp.date().isoformat() != day or stamp > datetime.now(feed.CN):
            return None
        fields = [qt[i] for i in (5, 3, 33, 34, 4)]
        if not all(re.fullmatch(r"\d+\.\d{3}", x) for x in fields):
            return None
        op, close, high, low, ref = [feed.number(x, 1000) for x in fields]
        shares = feed.number(qt[6], 100)
        # Field 35 carries close/lots/yuan. 57 quotes the same amount in ten thousand yuan.
        # Field 37 is rounded and is never used to reconstruct turnover.
        price, lots, yuan = qt[35].split("/")
        if (feed.number(price, 1000) != close or feed.number(lots, 100) != shares
                or feed.number(qt[36], 100) != shares or feed.number(last_row[5], 100) != shares):
            return None
        amount = feed.number(yuan, 1000)
        if amount != feed.number(qt[57], 10_000_000):
            return None
        if not low <= min(op, close) <= max(op, close) <= high:
            return None
        if not low*shares-1000 <= amount <= high*shares+1000:
            return None
        return (op, close, high, low, shares, amount), ref
    except (ValueError, TypeError, IndexError, AttributeError, InvalidOperation, OverflowError):
        return None


def notes_for(client, code, day, seed):
    """Retain only validated, dated NAV event markers while waiting for delayed quotes."""
    prior = seed.pending
    if (prior and prior.get("day") == day and prior.get("code") == code
            and recent(prior.get("seen"), datetime.now(feed.CN))
            and prior.get("digest") == _notes_digest(code, day, prior["notes"])):
        return prior["notes"]
    nav = feed.fetch_nav(client, code, day)
    notes = feed.nav_notes(nav, day)
    if day not in notes:
        raise ValueError("nav_pending")
    notes = {d: v for d, v in notes.items() if v and any(k in v for k in ("分红","拆分","折算"))}
    seed.pending = dict(day=day, code=code, seen=store.now(), notes=notes,
                        digest=_notes_digest(code, day, notes))
    return notes


def _notes_digest(code, day, notes):
    return hashlib.sha256(json.dumps([code, day, notes], sort_keys=True).encode()).hexdigest()


def _reference(prices, events, day):
    split, cash = D(1), D(0)
    for e in events:
        if e.effective_day == day:
            if e.kind == "cash":
                cash += D(e.value)
            else:
                split *= D(e.value)
    return (D(prices[max(prices)][1])-cash*1000)/split


def fetch(client, code, day, seed):
    """On an ordinary one-day advance, obtain one NAV and one K-line response."""
    actions = seed.events
    refresh = seed.audit or any(day in (e.register_day, e.effective_day) for e in actions)
    if isinstance(client, feed.Public):
        client.require("web.ifzq.gtimg.cn")
        if refresh:
            client.require("fundf10.eastmoney.com")
    sym = ("sz" if code.startswith("1") else "sh")+code
    window = feed.expected(code, day)[-WINDOW:]
    notes = notes_for(client, code, day, seed)
    key, page, qt = feed.quote_block(client, sym, window, "qfq", retry_lag=False)
    quotes = {}
    for d, kind, vals, row in feed.read_quotes([(key, page)], window[0], day, set(window), "qfq"):
        quotes[d] = kind, vals
        if d == day:
            last_row = row
    snapshot = closing_bar(code, day, qt, last_row)
    try:
        feed.validate_notes(actions, notes, day)
    except ValueError:
        refresh = True
    if snapshot and abs(_reference(seed.prices, actions, day)-snapshot[1]) >= 1:
        refresh = True
    if refresh:
        actions = feed.parse_events(feed.fetch_events(client, code))
        feed.validate_notes(actions, notes, day)
    if snapshot and abs(_reference(seed.prices, actions, day)-snapshot[1]) >= 1:
        raise ValueError("unconfirmed_reference")

    def checked(prices, snap):
        if key == "day" and any(window[0] <= e.effective_day <= day for e in actions):
            raise ValueError("unadjusted_fallback")
        pkt = feed.Packet(prices, actions, quotes, True, store.now(), snapshot_day=day if snap else None)
        # Test the entire overlap against the actual feed before accepting cached raw bars.
        list(store.evidence(pkt, [(store.event_key(code, e), 1, e) for e in actions]))
        return pkt

    if snapshot and not seed.audit:
        try:
            return checked({**seed.prices, day: snapshot[0]}, True)
        except ValueError as exc:
            if str(exc) not in ("qfq_mismatch", "unknown_vendor_basis"):
                raise
    # Audit the entire overlap even when the snapshot is present. On a clean audit all
    # amounts already have price/volume evidence, so the optional endpoint adds no data.
    if not refresh:
        actions = feed.parse_events(feed.fetch_events(client, code))
        feed.validate_notes(actions, notes, day)
    raw = feed.quote_page(client, sym, window, "")
    if snapshot:
        standalone = feed.read_prices([raw], None, window[0], day, set(window))
        if standalone[day][:5] != snapshot[0][:5]:
            raise ValueError("raw_mismatch")
        if all(standalone[d][:5] == vals[:5] and vals[-1] is not None
               for d, vals in seed.prices.items()):
            seed.review_day = day
            return checked({**seed.prices, day: snapshot[0]}, True)
    amount = feed.turnover(client, code, window[0], day)
    prices = feed.read_prices([raw], amount, window[0], day, set(window))
    if snapshot and prices[day][:5] != snapshot[0][:5]:
        raise ValueError("raw_mismatch")
    seed.review_day = day
    return checked(prices, False)
