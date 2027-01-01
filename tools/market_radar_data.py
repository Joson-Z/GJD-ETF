"""Local-only market radar ingestion. Run python -m tools.market_radar_data --help."""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from collections import Counter
from dataclasses import replace
from datetime import datetime
from pathlib import Path

from tools import market_radar_fetch as feed
from tools import market_radar_incremental as inc
from tools import market_radar_store as store

POOL = feed.POOL


def digest(value):
    return hashlib.sha256(repr(value).encode()).hexdigest()


def begin(db, kind, day, start, checksum):
    return db.execute("""INSERT INTO radar_runs(kind,target_day,started_at,input_digest)
                         VALUES(?,?,?,?)""", (kind, day, start, checksum)).lastrowid


def check(db, run, code, layer, state, detail):
    db.execute("INSERT INTO radar_checks VALUES (?,?,?,?,?)",
               (run, code, layer, state, json.dumps(detail, sort_keys=True)))


def finish(db, run, ready, total):
    state = "ok" if ready == total else "degraded" if ready else "blocked"
    db.execute("UPDATE radar_runs SET ended_at=?,state=?,ready=?,total=? WHERE run_id=?",
               (store.now(), state, ready, total, run))
    return state


def network(client):
    return client.stats() if isinstance(client, feed.Public) else {}


def ingest_core(folder, day, *, backfill=False, snapshot=None, client=None, refresh=False):
    start = store.now()
    path = folder/store.NAME
    seeds, reused, errors, repairs = {}, {}, {}, {}
    incremental = not (refresh or snapshot or backfill)
    if not backfill:
        with store.reader(path) as db:
            previous = dict(db.execute("SELECT code,max(day) FROM daily_raw GROUP BY code"))
            if previous and day < max(previous.values()):
                raise ValueError("stale_target")
            if incremental:
                audit = inc.review_due(db, previous, day)
                for c in POOL:
                    try:
                        cached, seed = inc.prepare(db, c, previous.get(c), day,
                                                   datetime.fromisoformat(start), audit)
                        if cached:
                            reused[c] = cached
                            if seed:
                                repairs[c] = seed
                        elif seed:
                            seeds[c] = seed
                    except (ValueError, ArithmeticError) as exc:
                        errors[c] = reason(exc)
    packets = {}
    # Reserve time for local verification, backup and commit within the 45 s target.
    client = client or feed.Public(deadline=None if backfill else time.monotonic()+40,
                                   folder=None if snapshot else folder)
    for c, pkt in repairs.items():
        try:
            if inc.repair_amount(client, c, day, pkt):
                # The turnover revision is only observable now. Don't extend the price TTL.
                packets[c] = replace(pkt, observed_at=store.now())
                del reused[c]
        except Exception as exc:
            errors[c] = reason(exc)
            del reused[c]
    unavailable = [c for c in repairs if c in reused]
    if len(reused) == len(POOL):
        return dict(core="ok", changed=0, paused={}, turnover_unavailable=unavailable, reused=list(reused),
                    network=network(client))
    for c in POOL:
        if c in reused or c in errors or c in packets:
            continue
        try:
            ds = feed.expected(c, day)
            if not ds:
                raise ValueError("before_listing")
            lo = feed.START
            if not backfill and c in previous:
                lo = min(ds[max(0, len(ds)-81)], previous[c])
            if snapshot:
                packet = feed.snapshot(c, day, snapshot, lo)
            elif c in seeds:
                packet = inc.fetch(client, c, day, seeds[c])
            else:
                packet = feed.fetch_core(client, c, lo, day)
            if max(packet.prices) != day:
                raise ValueError("wrong_target")
            packets[c] = packet
        except Exception as exc:
            errors[c] = reason(exc)
    hashes = {c: digest((p.prices, p.actions, p.quotes)) for c, p in packets.items()}
    hashes.update({c: info["hash"] for c, info in reused.items()})
    changed = 0
    with store.writer(folder) as db:
        kind = "backfill" if backfill else "update-core"
        run = begin(db, kind, day, start, digest(hashes))
        for c, detail in reused.items():
            check(db, run, c, "core", "ok", {**detail, "changed": 0, "first": None, "reused": True})
        for c, p in packets.items():
            db.execute("SAVEPOINT instrument")
            try:
                info = store.apply_core(db, c, p, run)
                if not backfill and not snapshot:
                    info.update(inc.receipt(db, c, day, p, seeds.get(c)))
                    if c in repairs:
                        info["observed_at"] = repairs[c].observed_at
                changed += info["changed"]
                if info["turnover_status"] == "unavailable":
                    unavailable.append(c)
                check(db, run, c, "core", "ok", {**info, "hash": hashes[c]})
            except (ValueError, ArithmeticError) as exc:
                db.execute("ROLLBACK TO instrument")
                errors[c] = reason(exc)
            db.execute("RELEASE instrument")
        for c, message in errors.items():
            detail = message
            if c in seeds and seeds[c].pending and (
                    message.startswith(("quote_", "events_http:", "events_unavailable:"))
                    or message in ("Timeout", "ConnectionError")):
                detail = {"error": message, "pending": seeds[c].pending}
            check(db, run, c, "core", "paused", detail)
        state = finish(db, run, len(POOL)-len(errors), len(POOL))
    return dict(core=state, changed=changed, paused=errors, turnover_unavailable=unavailable,
                reused=list(reused), network=network(client))


def cache_rows(files, keys):
    entries = {}
    for path in files:
        with path.open(encoding="utf8") as stream:
            for line in stream:
                c, d, status, value, observed = json.loads(line)
                if (c, d) in keys:
                    if datetime.fromisoformat(observed).tzinfo is None:
                        raise ValueError("unit_observation_time")
                    entries[c, d] = status, value, observed
    return entries


def ingest_units(folder, day, *, history=False, files=(), client=None, refresh=False):
    start = store.now()
    now = datetime.fromisoformat(start)
    with store.reader(folder/store.NAME) as db:
        existing = store.unit_rows(db)
        keys = set(db.execute("SELECT DISTINCT code,day FROM daily_raw WHERE day<=?", (day,)))
        confirmed = inc.unit_receipts(db, day, existing, now) if not (history or refresh) else {}
    if not history:
        # Retry recent gaps. Only refresh successful target-day records after expiry.
        recent = set(feed.sessions(day)[-10:])
        keys = {k for k in keys if k[1] == day or
                (k[1] in recent and existing.get(k, (0, None))[1] != "ok")}
    if not keys:
        raise ValueError("no_core_data")
    entries = cache_rows(files, keys)
    client = client or feed.Public(folder=folder)
    reused = set()
    if not (history or refresh):
        for key in keys - entries.keys():
            prior = existing.get(key)
            if prior and prior[1] == "ok" and (key in confirmed or inc.recent(prior[3], now)):
                reused.add(key)
                entries[key] = prior[1], prior[2], confirmed.get(key, prior[3])
    if reused == keys:
        return dict(units="ok", counts={"ok": len(keys)}, unit_changes=0, reused_units=len(reused),
                    units_network=network(client))
    for batch in feed.unit_batches(client, keys-entries.keys()):
        stamp = store.now()
        entries.update({k: (*v, stamp) for k, v in batch.items()})
    if set(entries) != keys:
        raise ValueError("unit_key_mismatch")
    with store.writer(folder) as db:
        run = begin(db, "update-units", day, start, digest(sorted(entries.items())))
        changed = store.save_units(db, entries, run)
        for c in POOL:
            counts = Counter(row[0] for (code, _), row in entries.items() if c == code)
            if counts:
                status = next(k for k in ("invalid", "source_error", "pending", "ok") if counts[k])
                detail = dict(counts)
                target = entries.get((c, day))
                if target and target[0] == "ok":
                    detail["target_ok"] = dict(at=target[2], shares=target[1])
                check(db, run, c, "units", status, detail)
        counts = Counter(v[0] for v in entries.values())
        state = finish(db, run, counts["ok"], len(entries))
    return dict(units=state, counts=dict(counts), unit_changes=changed,
                reused_units=len(reused), units_network=network(client))


def reason(exc):
    # No HTTP response, raw exception text, paths, or personal data in CLI output.
    import re
    if type(exc) is ValueError and re.fullmatch(r"[a-z_]+(?::[0-9a-z_]+)?", str(exc)):
        return str(exc)
    return type(exc).__name__


def peak_mib():
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [("size", wintypes.DWORD), ("faults", wintypes.DWORD),
                        ("peak", ctypes.c_size_t), ("rest", ctypes.c_size_t*7)]
        info = Counters()
        info.size = ctypes.sizeof(info)
        if ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1), ctypes.byref(info), info.size):
            return round(info.peak / 2**20, 2)
        return None
    import resource
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss /
                 (2**20 if sys.platform == "darwin" else 1024), 2)


def main(argv=None):
    t = time.perf_counter()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["backfill", "update-core", "update-units", "verify"])
    parser.add_argument("--day", help="Last closed session YYYY-MM-DD")
    parser.add_argument("--folder", type=Path, default=store.DEFAULT)
    parser.add_argument("--snapshot", type=Path, help="Use verified local prices for backfill or update-core")
    parser.add_argument("--unit-cache", type=Path, action="append", default=[], help="Exchange JSONL")
    parser.add_argument("--history", action="store_true", help="Refresh all historical units")
    parser.add_argument("--refresh", action="store_true",
                        help="Recheck all target instruments, respecting source cooldowns")
    args = parser.parse_args(argv)
    folder = args.folder
    command = args.command
    path = folder/store.NAME
    try:
        day = args.day or feed.latest()
        if day > feed.latest() or day < "2021-12-29" or day not in feed.sessions(day):
            raise ValueError("not_closed_session")
        if command == "verify":
            with store.reader(path) as db:
                result = {"verified": store.verify(db, day)}
        else:
            with store.lock(folder):
                result = {}
                if command != "update-units":
                    result = ingest_core(folder, day, backfill=command == "backfill",
                                         snapshot=args.snapshot, refresh=args.refresh)
                if command in ("backfill", "update-units") and result.get("core") != "blocked":
                    result.update(ingest_units(folder, day, history=args.history or command == "backfill",
                                               files=args.unit_cache, refresh=args.refresh))
        print(json.dumps(dict(day=day, **result, seconds=round(time.perf_counter()-t, 3),
                              peak_mib=peak_mib(), db_bytes=path.stat().st_size), sort_keys=True))
        return int(bool(result.get("paused")))
    except Exception as exc:
        print(json.dumps({"error": reason(exc)}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
