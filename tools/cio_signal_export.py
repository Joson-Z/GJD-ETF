"""Export the four offline B4 feeds to stdout, without consulting a portfolio.

python -B -m tools.cio_signal_export --help
Exit 0 means four verified sources, 1 means a source gap, 2 means unsafe/invalid input.
"""
from __future__ import annotations

from datetime import date
from decimal import localcontext
import sqlite3
import sys

from etf_monitor import fund_review
from etf_monitor.calendar import CalendarUnavailable
from tools.cio_public_feed import ETFS
from tools.cio_signal_alerts import read_alerts
from tools.cio_signal_inputs import Gap, InvalidPath, Source, check, document
from tools.cio_signal_paper import read_paper
from tools.paper_forward_integrity import is_official_session, previous_official_session
from tools.personal_cio.cli import SafeParser
from tools.personal_cio.market_feed import instant
from tools.personal_cio.models import CALC, dumps, iso, number
from tools.personal_cio.signal_receipts import FEEDS, verify_sources


def read_radar(source, path):
    obj = document(path)
    source.clock(obj["core_updated_at"])
    check(obj["schema_version"] == "1.0" and obj["trade_day"] == source.day, "radar_scope")
    check(obj["status"] in ("ok", "degraded") and obj["stale"] is False, "radar_unavailable")
    if "exported_at" in obj:
        check(source.updated <= instant(obj["exported_at"]) <= source.observed, "radar_export_time")
    items = obj["items"]
    check(type(items) is list and type(obj["ready_count"]) is type(obj["total_count"]) is int
          and obj["total_count"] == len(items) == len(ETFS)
          and {item["code"] for item in items} == set(ETFS), "radar_universe")
    ready = 0
    for item in sorted(items, key=lambda x: x["code"]):
        if item["status"] == "missing":
            continue
        check(item["status"] == "ok" and item["trade_day"] == source.day, "radar_item")
        number(item["close"], positive=True)
        number(item["close_adj"], positive=True)
        short, long = item["above_ma20"], item["above_ma60"]
        check(type(short) is bool and type(long) is bool, "radar_ma")
        ready += 1
        # Only flag divergent trend horizons. Late units never change this signal.
        if short != long:
            code = item["code"]
            source.emit("radar:"+code, code, "watch", "quote", code+" 短中期均线状态分化")
    check(ready == obj["ready_count"], "radar_count")
    if obj["status"] == "degraded":
        source.partial("radar_degraded")
    else:
        check(ready == len(ETFS), "radar_count")


def read_funds(source, path):
    obj = document(path)
    source.clock(obj["captured_at"])
    check(obj["as_of"] == source.day and type(obj["funds"]) is dict, "nav_scope")
    fields = {"FSRQ", "DWJZ", "JZZZL", "FHSP", "FHFCZ", "SHZT"}
    data = {}
    for code in fund_review.FUNDS:
        rows = obj["funds"].get(code)
        if (type(rows) is list and len(rows) >= 10
                and all(type(r) is dict and fields <= r.keys() and r.get("FCODE", code) == code
                        for r in rows[:10])
                and isinstance(rows[0]["SHZT"], str) and rows[0]["SHZT"].strip()):
            data[code] = rows[:10]
    try:
        with localcontext(CALC):
            reviews = fund_review.compare(data, date.fromisoformat(source.day))
    except (ValueError, ArithmeticError):
        source.partial("nav_unconfirmed")
        return
    for code, review in sorted(reviews.items()):
        if review.label == "观察不动":
            continue
        if review.label == "弱势禁买":
            source.emit("fund:"+code, code, "risk", "near", "弱势禁买，核对风险")
        elif (review.label in ("反弹减仓窗口", "破位控险复核")
              and data[code][0]["SHZT"] == "开放赎回"):
            source.emit("fund:"+code, code, "exit", "triggered", review.label+"，逐批复核")
        else:
            source.partial("nav_unconfirmed")


def _validate_scope(day, observed, session):
    iso(day)
    check(observed.endswith("+08:00") and session in ("pre_open", "intraday", "post_close"))
    seen = instant(observed)
    today, hm = seen[:10], seen[11:16]
    check(is_official_session(date.fromisoformat(today)))
    if session == "pre_open":
        check(hm < "09:30" and day == previous_official_session(today))
    else:
        check(day == today and (hm >= "15:00" if session == "post_close" else "09:30" <= hm < "15:00"))
    return seen


def _read(source, reader, path):
    if path is None:
        source.fail("missing_input")
        return
    try:
        reader(source, path)
        check(source.updated is not None, "missing_clock")
    except InvalidPath:
        raise
    except Gap as exc:
        source.fail(exc.args[0])
    except FileNotFoundError:
        source.fail("missing_file")
    except (OSError, sqlite3.Error, LookupError, ValueError, TypeError, AttributeError,
            ArithmeticError, RecursionError, CalendarUnavailable):
        source.fail("invalid_snapshot")


def export_signals(*, as_of, observed_at, session, paper_dir=None, radar_json=None,
                   fund_nav_json=None, alerts_db=None):
    """Bind every source before any holding/plan intersection. No writing or fallbacks."""
    observed = _validate_scope(as_of, observed_at, session)
    readers = {"five_strategies": (read_paper, paper_dir), "market_radar": (read_radar, radar_json),
               "fund_review": (read_funds, fund_nav_json), "price_alerts": (read_alerts, alerts_db)}
    sources = [Source(name, as_of, observed, session) for name in FEEDS]
    for source in sources:
        _read(source, *readers[source.name])
    checks, _ = verify_sources([row for s in sources for row in s.rows],
                               [s.receipt() for s in sources], as_of=as_of, cutoff_at=observed,
                               session=session, synthetic=False)
    for source, result in zip(sources, checks):
        if source.state != "error" and result.state not in ("ok", "partial"):
            source.fail("scope_"+result.state)
    receipts = [s.receipt() for s in sources]
    diagnostics = [dict(source=s.name, state=s.state, reason=s.reason, row_count=len(s.rows),
                        digest=r["digest"]) for s, r in zip(sources, receipts)]
    return dict(signals=[row for s in sources for row in s.rows],
                signal_receipts=receipts, diagnostics=diagnostics)


def main(argv=None):
    parser = SafeParser(prog="cio_signal_export", allow_abbrev=False, description=__doc__)
    parser.add_argument("--as-of", required=True, help="valuation day, previous session for pre_open")
    parser.add_argument("--observed-at", required=True, help="offline capture time with +08:00")
    parser.add_argument("--session", required=True, choices=("pre_open", "intraday", "post_close"))
    parser.add_argument("--paper-dir", help="directory with a matched JSON and closed SQLite backup")
    parser.add_argument("--radar-json")
    parser.add_argument("--fund-nav-json", help="as_of, captured_at, funds indexed by code, newest first")
    parser.add_argument("--alerts-db", help="verified alert-close copy or closed monitor snapshot")
    try:
        packet = export_signals(**vars(parser.parse_args(argv)))
        print(dumps(packet))
        return int(any(r["state"] != "complete" for r in packet["signal_receipts"]))
    except (ValueError, TypeError, OSError, OverflowError, CalendarUnavailable):
        print("Invalid offline scope or input.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
