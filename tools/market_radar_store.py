"""Local radar ledger. One serialized writer, read-only verification, no production DBs."""
from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager, closing
from datetime import datetime
from decimal import Decimal as D, ROUND_HALF_UP, localcontext
from pathlib import Path

from tools.market_radar_fetch import CN, POOL, Event, expected

NAME = "market_radar.sqlite"
DEFAULT = Path(__file__).resolve().parents[1]/"data"/"_scratch"/"market_radar"
SCHEMA = """
CREATE TABLE instruments(code TEXT PRIMARY KEY,name TEXT,group_id TEXT,asset_class TEXT,
 market TEXT,listed_on TEXT,pool_version TEXT);
CREATE TABLE radar_runs(run_id INTEGER PRIMARY KEY,kind TEXT,target_day TEXT,started_at TEXT,
 ended_at TEXT,state TEXT,ready INTEGER,total INTEGER,input_digest TEXT);
CREATE TABLE radar_checks(run_id INTEGER,code TEXT,check_type TEXT,state TEXT,detail TEXT,
 PRIMARY KEY(run_id,code,check_type));
CREATE TABLE daily_raw(code TEXT,day TEXT,source TEXT,revision INTEGER,
 open_m INTEGER,close_m INTEGER,high_m INTEGER,low_m INTEGER,volume INTEGER,amount_m INTEGER,
 observed_at TEXT,run_id INTEGER,PRIMARY KEY(code,day,source,revision));
CREATE TABLE corporate_actions(event_id TEXT,revision INTEGER,code TEXT,kind TEXT,
 register_day TEXT,effective_day TEXT,value TEXT,available_at TEXT,observed_at TEXT,
 source TEXT,state TEXT,run_id INTEGER,PRIMARY KEY(event_id,revision));
CREATE TABLE daily_adjusted(code TEXT,day TEXT,calc_version INTEGER,raw_revision INTEGER,
 action_version TEXT,factor TEXT,open_adj TEXT,close_adj TEXT,high_adj TEXT,low_adj TEXT,
 max_error TEXT,evidence TEXT,run_id INTEGER,PRIMARY KEY(code,day,calc_version));
CREATE TABLE fund_units(code TEXT,day TEXT,source TEXT,revision INTEGER,
 shares INTEGER,source_unit TEXT,state TEXT,observed_at TEXT,run_id INTEGER,
 CHECK(state IN ('ok','pending','source_error','invalid')),
 CHECK((state='ok' AND typeof(shares)='integer' AND shares>0) OR
       (state!='ok' AND shares IS NULL)),PRIMARY KEY(code,day,source,revision));
"""
RAW = "eastmoney+tencent"
VERSION = "wide14-v1"
APP = 0x52414431


def now():
    return datetime.now(CN).isoformat()


def instruments():
    for c, row in POOL.items():
        yield (c, *row, "SZ" if c.startswith("1") else "SH",
               "2021-12-29" if c == "562500" else None, VERSION)


def check_db(db):
    if db.execute("PRAGMA application_id").fetchone()[0] != APP:
        raise ValueError("foreign_database")
    if sorted(db.execute("SELECT * FROM instruments")) != sorted(instruments()):
        raise ValueError("pool_mismatch")


@contextmanager
def lock(folder):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder/"market-radar.lock"
    if path.is_symlink():
        raise ValueError("unsafe_lock")
    with path.open("a+b") as f:
        f.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("radar_busy") from exc
        yield  # releasing the file handle releases the OS lock after crashes too


@contextmanager
def reader(path):
    with closing(sqlite3.connect(path.resolve(strict=True).as_uri()+"?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        check_db(db)
        yield db


@contextmanager
def writer(folder):
    """Assumes caller holds lock through fetch and commit. Never copy a live journal."""
    path = folder/NAME
    if path.is_symlink():
        raise ValueError("unsafe_target")
    new = not path.exists()
    if not new:
        with reader(path) as old:
            with tempfile.NamedTemporaryFile(dir=folder, delete=False) as f:
                tmp = Path(f.name)
            try:
                with closing(sqlite3.connect(tmp)) as dest:
                    old.backup(dest)
                    if dest.execute("PRAGMA quick_check").fetchone() != ("ok",):
                        raise ValueError("backup_failed")
                os.replace(tmp, folder/(NAME+".prev"))
            finally:
                tmp.unlink(missing_ok=True)
    target = path
    if new:
        with tempfile.NamedTemporaryFile(dir=folder, delete=False) as f:
            target = Path(f.name)
    try:
        with closing(sqlite3.connect(target)) as db:
            db.execute("PRAGMA synchronous=FULL")
            if new:
                db.executescript(f"BEGIN IMMEDIATE; PRAGMA application_id={APP};"+SCHEMA)
                db.executemany("INSERT INTO instruments VALUES (?,?,?,?,?,?,?)", instruments())
            else:
                check_db(db)
                db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        if new:
            os.replace(target, path)
    finally:
        if new:
            target.unlink(missing_ok=True)


def action_map(db, code):
    rows = db.execute("""SELECT event_id,revision,kind,register_day,effective_day,value,
        available_at,state FROM corporate_actions WHERE code=? ORDER BY revision""", (code,))
    return {k: (v, Event(*event), state) for k, v, *event, state in rows}


def active(mapping):
    return [(key, rev, e) for key, (rev, e, state) in mapping.items() if state == "ok"]


def event_key(code, e):
    return f"{code}/{e.kind}/{e.register_day}"


def sync_events(db, code, packet, run):
    if not packet.confirmed:
        raise ValueError("events_unconfirmed")
    old = action_map(db, code)
    new = {event_key(code, e): e for e in packet.actions}
    if len(new) != len(packet.actions):
        raise ValueError("duplicate_action")
    for key in sorted(set(old) | set(new)):
        rev, prev, state = old.get(key, (0, None, None))
        e = new.get(key, prev)
        flag = "ok" if key in new else "withdrawn"
        if e == prev and state == flag:
            continue
        if e.kind not in ("cash", "split") or e.effective_day < e.register_day or D(e.value) <= 0:
            raise ValueError("invalid_event")
        if e.effective_day < min(packet.prices) and (rev or e.effective_day >= expected(code, max(packet.prices))[0]):
            raise ValueError("needs_backfill")
        db.execute("INSERT INTO corporate_actions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                   (key, rev+1, code, e.kind, e.register_day, e.effective_day, e.value, e.available_at,
                    packet.observed_at, f"https://fundf10.eastmoney.com/fhsp_{code}.html", flag, run))
    return active(action_map(db, code))


def raw_rows(db, code):
    return {d: (r, tuple(vals)) for d, r, *vals in db.execute(
        """SELECT day,revision,open_m,close_m,high_m,low_m,volume,amount_m
           FROM daily_raw WHERE code=? ORDER BY day,revision""", (code,))}


def adj_rows(db, code):
    return {d: (v, tuple(vals)) for d, v, *vals in db.execute(
        """SELECT day,calc_version,raw_revision,action_version,factor,open_adj,close_adj,
           high_adj,low_adj,max_error,evidence FROM daily_adjusted WHERE code=?
           ORDER BY day,calc_version""", (code,))}


def aggregate(events):
    by_day = {}
    for key, rev, e in sorted(events):
        day = e.effective_day
        split, cash, ids = by_day.setdefault(day, (D(1), D(0), []))
        ids.append(f"{key}@{rev}")
        if e.kind == "split":
            split *= D(e.value)
        else:
            cash += D(e.value)
        if split != 1 and cash:
            raise ValueError("ambiguous_combined_event")
        by_day[day] = split, cash, ids
    return by_day


def adjusted(code, rows, events):
    """Causal split and dividend series. No vendor qfq, no future-event price scaling."""
    by_day = aggregate(events)
    prev, factor, refs = None, D(1), []
    if any(min(rows) <= d <= max(rows) and d not in rows for d in by_day):
        raise ValueError("action_date_gap")
    with localcontext() as ctx:
        ctx.prec = 36
        for day in sorted(rows):
            rev, vals = rows[day]
            o, c, h, l, vol, amt = vals
            if not (0 < l <= min(o, c) <= max(o, c) <= h and vol > 0 and (amt is None or amt > 0)):
                raise ValueError("bad_ohlcv")
            split, cash, ids = by_day.get(day, (D(1), D(0), []))
            if prev is not None:
                ref = (prev - cash*1000)/split
                if ref <= 0:
                    raise ValueError("invalid_reference")
                factor *= prev/ref
                limit = D(".20" if code == "588000" else ".10")
                upper = (ref*(1+limit)).to_integral_value(ROUND_HALF_UP)
                lower = (ref*(1-limit)).to_integral_value(ROUND_HALF_UP)
                if h > upper+1 or l < lower-1:
                    raise ValueError("unconfirmed_jump")
            refs.extend(ids)
            yield day, (rev, ",".join(refs), str(factor), *(str(x*factor/1000) for x in vals[:4]))
            prev = D(c)


def cross_error(vals, evidence):
    key, prices, scale, offset = json.loads(evidence)
    if key not in ("qfqday", "day") or len(prices) != 4:
        raise ValueError("bad_cross_evidence")
    with localcontext() as ctx:
        ctx.prec = 36
        error = max(abs(D(v)/1000*D(scale)-D(offset)-D(p)/1000) for v, p in zip(vals, prices))
    if error >= D(".001"):
        raise ValueError("qfq_mismatch")
    return error


def evidence(packet, events):
    """Align vendor's additive series to the same cutoff. Never use it as the signal."""
    if not packet.confirmed:
        raise ValueError("events_unconfirmed")
    if set(packet.quotes) != set(packet.prices):
        raise ValueError("missing_qfq")
    actions = aggregate(events)
    end = max(packet.prices)
    key, last = packet.quotes[end]
    scale, offset = D(1), D(0)
    if key == "qfqday":
        # Only neutralize an explicitly documented future event, never fit an arbitrary gap.
        gap = D(packet.prices[end][1]-last[1])/1000
        if gap:
            for d in sorted(d for d in actions if d > end):
                split, cash, _ = actions[d]
                if split != 1:
                    raise ValueError("future_split_basis")
                offset += cash
                if abs(offset-gap) < D(".001"):
                    break
            if abs(offset-gap) >= D(".001"):
                raise ValueError("unknown_vendor_basis")
    for d in sorted(packet.prices, reverse=True):
        k, quotes = packet.quotes[d]
        if k == "day" and (scale != 1 or offset):
            raise ValueError("unadjusted_fallback")
        proof = json.dumps([k, quotes, str(scale), str(offset)], separators=(",", ":"))
        err = cross_error(packet.prices[d], proof)
        yield d, (str(err), proof)
        if d in actions:
            split, cash, _ = actions[d]
            scale /= split
            offset += cash*scale


def apply_core(db, code, packet, run):
    """Call under a transaction. No partially checked code is visible on failure."""
    if code not in POOL:
        raise ValueError("unknown_code")
    rows = raw_rows(db, code)
    end = max(packet.prices)
    if rows and end < max(rows):
        raise ValueError("stale_packet")
    if set(rows) | set(packet.prices) != set(expected(code, end)):
        raise ValueError("calendar_gap")
    events = sync_events(db, code, packet, run)
    proofs = dict(evidence(packet, events))
    old = adj_rows(db, code)
    changes = []
    for day, vals in sorted(packet.prices.items()):
        rev, prev = rows.get(day, (0, None))
        if vals[-1] is None and prev and prev[-1] is not None:
            # Keep the last verified turnover. Never erase it on a provider outage.
            vals = (*vals[:-1], prev[-1])
        if vals != prev:
            rows[day] = rev+1, vals
            source = RAW if vals[-1] is not None else "tencent"
            if day == packet.snapshot_day:
                source = "tencent_qt"
            db.execute("INSERT INTO daily_raw VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                       (code, day, source, rev+1, *vals, packet.observed_at, run))
    for day, result in adjusted(code, rows, events):
        ver, prior = old.get(day, (0, None))
        if prior and result == prior[:7]:
            continue
        if day not in proofs:
            raise ValueError("needs_backfill")
        db.execute("INSERT INTO daily_adjusted VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (code, day, ver+1, *result, *proofs[day], run))
        changes.append(day)
    return {"changed": len(changes), "first": min(changes, default=None),
            "turnover_status": "unavailable" if packet.prices[end][-1] is None else "ok",
            "turnover_missing_days": sum(v[-1] is None for v in packet.prices.values()),
            "max_error": str(max(D(x[0]) for x in proofs.values()))}


def unit_rows(db):
    return {(c, d): (rev, status, val, stamp) for c, d, rev, status, val, stamp in db.execute(
        "SELECT code,day,revision,state,shares,observed_at FROM fund_units ORDER BY revision")}


def save_units(db, records, run):
    prior = unit_rows(db)
    changed = 0
    for (c, d), (state, shares, stamp) in records.items():
        if c not in POOL or state not in ("ok", "pending", "source_error", "invalid"):
            raise ValueError("unit_key")
        if (state == "ok" and (type(shares) is not int or shares <= 0)) or (
                state != "ok" and shares is not None):
            raise ValueError("unit_value")
        rev, old_state, old_value, old_stamp = prior.get((c, d), (0, None, None, None))
        if (old_state, old_value) == (state, shares):
            continue
        if rev and (stamp < old_stamp or (old_state == "ok" and state in ("pending", "source_error"))):
            continue
        source, unit = ("SZSE", "份") if c.startswith("1") else ("SSE", "万份")
        db.execute("INSERT INTO fund_units VALUES (?,?,?,?,?,?,?,?,?)",
                   (c, d, source, rev+1, shares, unit, state, stamp, run))
        changed += 1
    return changed


def share_delta(previous, current, events, previous_day, day):
    """Use share registration day, not next session's price ex-date."""
    if previous is None or current is None:
        return None
    if previous <= 0 or current <= 0 or previous_day >= day:
        raise ValueError("unit_pair")
    base = D(previous)
    for e in events:
        if e.kind == "split" and previous_day < e.register_day <= day:
            base *= D(e.value)
    return D(current)-base.to_integral_value(ROUND_HALF_UP)


def check_revisions(db):
    for table, keys, version, fields in [
        ("daily_raw", "code,day", "revision", "open_m,close_m,high_m,low_m,volume,amount_m"),
        ("daily_adjusted", "code,day", "calc_version", "raw_revision,action_version,factor,open_adj,close_adj,high_adj,low_adj"),
        ("corporate_actions", "event_id", "revision", "kind,register_day,effective_day,value,available_at,state"),
        ("fund_units", "code,day,source", "revision", "state,shares"),
    ]:
        n = len(keys.split(","))
        last, prev = None, None
        for row in db.execute(f"SELECT {keys},{version},{fields} FROM {table} ORDER BY {keys},{version}"):
            key, ver, vals = row[:n], row[n], row[n+1:]
            if key != last:
                expected_version, prev = 1, None
            if ver != expected_version or vals == prev:
                raise ValueError("revision_conflict:"+table)
            expected_version, last, prev = ver+1, key, vals


def verify_series(db, c, end):
    """Check the complete stored price and adjustment chain before reusing it."""
    rows, adj = raw_rows(db, c), adj_rows(db, c)
    if set(rows) != set(expected(c, end)) or set(rows) != set(adj):
        raise ValueError("calendar_gap:"+c)
    events = active(action_map(db, c))
    mx = D(0)
    for d, result in adjusted(c, rows, events):
        saved = adj[d][1]
        if saved[:7] != result:
            raise ValueError("wrong_adjustment:"+c)
        err = cross_error(rows[d][1], saved[-1])
        if err != D(saved[-2]):
            raise ValueError("proof_mismatch:"+c)
        mx = max(mx, err)
    return rows, events, mx


def verify(db, end):
    from collections import Counter

    check_db(db)
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ValueError("integrity")
    check_revisions(db)
    latest = db.execute("""SELECT state FROM radar_runs WHERE kind IN ('backfill','update-core')
                           ORDER BY run_id DESC LIMIT 1""").fetchone()
    if latest and latest[0] != "ok":
        raise ValueError("core_paused")
    units = unit_rows(db)
    codes = {}
    for c in POOL:
        rows, ev, mx = verify_series(db, c, end)
        counts = Counter(units.get((c, d), (0, "missing"))[1] for d in rows)
        codes[c] = dict(first=min(rows), last=max(rows), days=len(rows), error=str(mx),
                        actions=dict(Counter(e.kind for _, _, e in ev if e.effective_day <= end)),
                        units=dict(counts))
    return codes
