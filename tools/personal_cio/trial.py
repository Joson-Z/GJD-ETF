"""Strictly synthetic trial harness. No private path, registry discovery or live-mode switch."""
from __future__ import annotations

from pathlib import Path
import re
import sys
from tempfile import gettempdir

from .attribution import attribute
from .brief import build_brief
from .events import local_path
from .ledger import Ledger, fingerprint
from .market_feed import MarketFeed, instant, load_observations
from .models import dumps, iso, loads, require
from .risk import evaluate_risk
from .stress import stress_test
from .valuation import JournalReceipt, build_valuation, nav_evidence_issue

# Approved sorted identifiers in the separate public collector. Changes require an explicit review.
UNIVERSE = "b949d5182da3d819553448c6ca7082394f9eee363dd299d7402013075a9d39ac"
NAV_CODES = frozenset(("025500", "011840", "014320", "016708"))
ROLES = {"ledger": "ledger.sqlite", "rules": "rules.json", "closes": "closes.json"}
DAYS = ("2026-12-31", "2027-01-04", "2027-01-05", "2027-01-06", "2027-01-07", "2027-01-08")
MAX_PACKET = 131072


def _isolated(part):
    info = part.lstat()
    require(not part.is_symlink() and not (getattr(info, "st_file_attributes", 0) & 0x400),
            "links and reparse points disabled")
    return info


def temp_base():
    base = Path(gettempdir()).resolve()
    require(not base.as_posix().startswith("//") and not base.is_relative_to(Path(__file__).resolve().parents[2]),
            "a local temporary directory outside the project is required")
    return base


def exercise_folder(directory, *, create=False):
    """Deny paths before lstat, including absolute traversal or an unapproved alias."""
    folder = Path(directory)
    require(folder.is_absolute() and folder.parent.parent == temp_base() and
            re.fullmatch(r"cio-rehearsal-[a-z0-9_]+", folder.parent.name)
            and folder.name in ("source", "restored"), "trial root locked")
    _isolated(folder.parent)
    if create:
        folder.mkdir(mode=0o700)
    _isolated(folder)
    require(folder.is_dir() and local_path(folder) == folder, "isolated exercise folder required")
    return folder


def allowed_input(directory, role):
    """Resolve a role, never an arbitrary filename. No real-account mode."""
    require(isinstance(role, str) and role in ROLES, "unexpected trial role")
    folder = exercise_folder(directory)
    path = folder/ROLES[role]
    meta = _isolated(path)
    require(meta.st_nlink == 1 and path.is_file() and local_path(path) == path, "standalone file required")
    if role == "ledger":
        for ext in ("-wal", "-shm", "-journal"):
            extra = path.with_name(path.name+ext)
            require(not extra.is_symlink() and not extra.exists(), "closed ledger required")
    return path


def packet_rows(packet, day, cutoff_at, *, origin="public", late_probe=False):
    """Check the transport and B2 data contract before exposing any observation."""
    require(isinstance(packet, dict) and set(packet) == {
        "schema", "origin", "as_of", "captured_at", "market", "missing", "errors", "sha256"
    }, "invalid close packet")
    body = dict(packet)
    digest = body.pop("sha256")
    require(digest == fingerprint(dumps(body)), "market packet changed")
    require(type(late_probe) is bool and (not late_probe or origin == "public"),
            "delayed observation only for a public probe")
    schema = "public-late-close-v1" if late_probe else "public-close-v1"
    require(origin in ("public", "synthetic") and body["schema"] == schema
            and body["origin"] == origin and body["as_of"] == iso(day), "wrong market series")
    end = instant(body["captured_at"])
    require((end[:10] > day if late_probe else end[:10] == day)
            and day+"T15:00:00+08:00" <= end <= instant(cutoff_at),
            "late or misdated market packet")
    rows, gaps, errors = body["market"], body["missing"], body["errors"]
    require(type(rows) is list and type(gaps) is list and type(errors) is list and
            all(isinstance(s, str) and re.fullmatch("[0-9]{6}", s) for s in gaps)
            and gaps == sorted(set(gaps)), "invalid coverage evidence")
    require(all(isinstance(e, str) and (e in ("quotes_unavailable", "nav_source_unavailable")
            or e in {"nav_invalid_"+s for s in NAV_CODES}) for e in errors)
            and len(errors) == len(set(errors)), "unknown source diagnostic")
    require(len(rows) <= 22 and len(gaps) <= 18 and ("quotes_unavailable" not in errors
            or len(set(gaps)-NAV_CODES) == 14) and
            all(e.removeprefix("nav_invalid_") in gaps for e in errors if e.startswith("nav_invalid_")),
            "inconsistent source diagnostic")
    marks = load_observations(rows, day, end)
    require(len(marks) == len(rows), "duplicate or future market evidence")
    prefix = "fixture_" if origin == "synthetic" else ""
    current, seen, stamps = set(), set(), {}
    for mark in marks:
        k = (mark.symbol, mark.value_day)
        require(k not in seen and mark.observed_at[:10] == end[:10], "inconsistent capture date")
        seen.add(k)
        if mark.symbol not in NAV_CODES:
            require(mark.valuation_tag == "LIVE_QUOTE" and mark.source == prefix+"tencent"
                    and mark.value_day == day and mark.quote_time[11:16] >= "15:00",
                    "expected a closing quote")
            key = "quotes"
        else:
            require(mark.valuation_tag == "OFFICIAL_NAV" and mark.source == prefix+"eastmoney_f10"
                    and mark.reported_daily_return is not None, "expected disclosed NAV and return")
            key = mark.symbol
        require(stamps.setdefault(key, mark.observed_at) == mark.observed_at, "split receipt batch")
        if mark.value_day == day:
            require(mark.observed_at >= day+"T15:00:00+08:00", "close known before end of session")
            current.add(mark.symbol)
    require(not current.intersection(gaps) and {m.symbol for m in marks} <= current.union(gaps)
            and all(sum(m.symbol == s for m in marks) <= 2 for s in NAV_CODES)
            and ("nav_source_unavailable" not in errors or NAV_CODES.intersection(gaps))
            and fingerprint(dumps(sorted(current.union(gaps)))) == UNIVERSE, "unexpected market universe")
    return rows


def check_close(packet, previous_day, day, cutoff_at, *, origin="public", late_probe=False):
    """Public evidence only. The expected previous trading day comes from the caller's calendar."""
    require(iso(previous_day) < iso(day), "expect a preceding close")
    rows = packet_rows(packet, day, cutoff_at, origin=origin, late_probe=late_probe)
    feed = MarketFeed(rows, day, cutoff_at)
    gaps = set(packet["missing"])
    reviews = 0
    for symbol in sorted(NAV_CODES-gaps):
        nav = feed.select(symbol, "otc_fund")
        previous = feed.previous_nav(nav)
        if (previous is None or previous.value_day != previous_day
                or nav_evidence_issue(nav, previous)):
            reviews += 1
    return dict(as_of=day, origin=origin, delayed_observation=late_probe, quotes=14-len(gaps-NAV_CODES),
                navs=len(NAV_CODES-gaps), nav_review=reviews, missing=len(gaps),
                source_errors=len(packet["errors"]), complete=not (reviews or gaps or packet["errors"]))


def _rules(raw):
    require(isinstance(raw, dict) and set(raw) == {
        "exercise", "policy", "mappings", "scenario", "plans", "journal_receipts", "signal_receipts"
    } and raw.get("exercise") == "synthetic-v3", "expected simulation settings")
    feeds = raw["signal_receipts"]
    require(type(feeds) is dict and set(feeds) <= set(DAYS[1:]) and
            all(type(items) is list for items in feeds.values()), "invalid synthetic source days")
    receipts = raw["journal_receipts"]
    require(type(receipts) is list and len(receipts) == len(DAYS) and all(
        type(item) is dict and set(item) == {"cutoff_at", "event_count", "prefix_hash"}
        for item in receipts), "missing journal capture")
    plans = raw["plans"]
    # Forbid paths in the signal slots, including paths nested inside a purported list.
    require(isinstance(plans, list) and all(isinstance(p, dict) and
            p.get("source") == "registered_plans" for p in plans), "embedded plans only")
    require(isinstance(raw["mappings"], list), "embedded mappings only")
    return raw


def replay_exercise(folder):
    """Return local reports and accounting gates. A rehearsal can never increment real days."""
    inputs = {k: allowed_input(folder, k) for k in ROLES}
    rules = _rules(loads(inputs["rules"].read_text(encoding="utf-8")))
    packets = loads(inputs["closes"].read_text(encoding="utf-8"))
    require(isinstance(packets, list) and len(packets) == len(DAYS), "opening and five closes required")
    previous_mark = previous_report = None
    results = []
    with Ledger(inputs["ledger"], readonly=True) as reader:
        reader.pin_read()
        for packet, day, ref in zip(packets, DAYS, rules["journal_receipts"]):
            cutoff = day+"T21:00:00+08:00"
            rows = packet_rows(packet, day, cutoff, origin="synthetic")
            # Reference NAVs are useful only for the exact previous trading session.
            baseline = previous_mark.as_of if previous_mark else "2026-12-30"
            rows = [row for row in rows if row["value_day"] in (baseline, day)]
            if previous_mark:
                previous = {s.symbol: s.unit_price for s in previous_mark.symbols if s.status == "OK"}
                for obs in load_observations(rows, day, cutoff):
                    if obs.value_day == baseline and obs.symbol in previous:
                        require(obs.price == previous[obs.symbol], "previous NAV revised, review before bridging")
            mark = build_valuation(reader, day, cutoff, rows, journal_receipt=JournalReceipt(**ref))
            if previous_mark is not None:
                attr = attribute(reader, previous_mark, mark)
                risk = evaluate_risk(mark, policy=rules["policy"], mappings=rules["mappings"])
                scenario = stress_test(risk, rules["scenario"])
                report = build_brief(mark, attr, risk, scenario=scenario, registered_plans=rules["plans"],
                                     signal_receipts=rules["signal_receipts"].get(day, []),
                                     previous=previous_report, synthetic=True, require_journal=True)
                balanced = attr.opening_verified and attr.externally_verified and not attr.blocked_by
                results.append((report, balanced))
                previous_report = report
            previous_mark = mark
        require(len(reader.history()) == previous_mark.journal_receipt.event_count, "unreviewed journal tail")
    return tuple(results)


def main(argv=None):
    """One public close from stdin. No filesystem, profile, portfolio or trade-day auto-detection."""
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 4 or args[0] != "--check-public":
        print("Expected --check-public PREVIOUS_DAY DAY CUTOFF_AT and a public packet on stdin.", file=sys.stderr)
        return 2
    try:
        body = sys.stdin.read(MAX_PACKET+1)
        require(len(body) <= MAX_PACKET, "oversized packet")
        result = check_close(loads(body), *args[1:])
        print(dumps(result))
        return int(not result["complete"])
    except (OSError, ArithmeticError, ValueError, RecursionError, TypeError, OverflowError):
        print("Public close rejected.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
