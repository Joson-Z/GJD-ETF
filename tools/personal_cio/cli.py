"""Offline JSON stdout. No default portfolio, notifications or auto-discovery."""
import argparse
import csv
import sqlite3
import sys
from pathlib import Path

from .demo import run, summary
from .events import local_path
from .ledger import Ledger
from .market_feed import DEFAULT_MAX_NAV_GAP_DAYS
from .models import LedgerError, dumps, loads, require
from .valuation import build_valuation
from .valuation_demo import summary as valuation_demo


class SafeParser(argparse.ArgumentParser):
    def error(self, message):
        # argparse would echo the original argument (possibly a file path or raw data).
        raise LedgerError("invalid command line")


def main(argv=None):
    parser = SafeParser(description=__doc__)
    actions = parser.add_subparsers(dest="command", required=True)
    actions.add_parser("demo-synthetic")
    actions.add_parser("demo-valuation")
    actions.add_parser("demo-risk")
    for name in ("import", "checkpoint", "snapshot", "reconcile", "valuation"):
        sub = actions.add_parser(name)
        sub.add_argument("--db", type=Path, required=True)
        if name in ("import", "checkpoint"):
            sub.add_argument("--file", type=Path, required=True)
        else:
            sub.add_argument("--as-of", required=True)
            sub.add_argument("--corrected-through")
            if name == "valuation":
                sub.add_argument("--market", type=Path, required=True, help="offline JSON or JSONL")
                sub.add_argument("--cutoff-at", required=True)
                sub.add_argument("--max-qdii-lag-days", type=int, default=5)
                sub.add_argument("--max-nav-gap-days", type=int, default=DEFAULT_MAX_NAV_GAP_DAYS,
                                 help="maximum calendar days between official NAVs for return checks")
                sub.add_argument("--return-tolerance", default="0.0005")
            else:
                sub.add_argument("--prices", required=True, help="JSON object keyed by symbol")
            if name == "reconcile":
                sub.add_argument("--previous-day")
                sub.add_argument("--previous-prices", required=True)
                sub.add_argument("--reported-close")
                sub.add_argument("--tolerance", default="0.02")
    result = 0
    try:
        args = parser.parse_args(argv)
        if args.command == "demo-synthetic":
            rows = run()
            require(all(r.status == ("unexplained_diff" if i == 11 else "verified")
                        for i, r in enumerate(rows)), "demo failed")
            output = [summary(r) for r in rows]
        elif args.command == "demo-valuation":
            output = valuation_demo()
        elif args.command == "demo-risk":
            from .risk_demo import summary as risk_demo
            output = risk_demo()
        else:
            with Ledger(args.db, readonly=args.command in ("snapshot", "reconcile", "valuation")) as db:
                if args.command == "import":
                    output = {"inserted": db.import_file(args.file)}
                elif args.command == "checkpoint":
                    row = loads(local_path(args.file).read_text(encoding="utf-8-sig"))
                    require(isinstance(row, dict) and row.get("kind") == "checkpoint",
                            "checkpoint object required")
                    output = {"inserted": db.append([row])}
                elif args.command == "valuation":
                    output = build_valuation(db, args.as_of, args.cutoff_at, args.market,
                                             corrected_through=args.corrected_through,
                                             max_qdii_lag_days=args.max_qdii_lag_days,
                                             max_nav_gap_days=args.max_nav_gap_days,
                                             return_tolerance=args.return_tolerance)
                    result = 0 if output.valuation_complete else 1
                elif args.command == "snapshot":
                    output = db.snapshot(args.as_of, loads(args.prices),
                                         corrected_through=args.corrected_through)
                    result = 0 if output.valuation_complete else 1
                else:
                    output = db.reconcile(args.as_of, loads(args.prices), loads(args.previous_prices),
                                          previous_day=args.previous_day,
                                          reported_close=args.reported_close, tolerance=args.tolerance,
                                          corrected_through=args.corrected_through)
                    result = 0 if output.balanced else 1
        print(dumps(output))
        return result
    except LedgerError as exc:
        print("CIO rejected: " + str(exc), file=sys.stderr)
        return 2
    except (ValueError, OSError, sqlite3.Error, csv.Error, ArithmeticError, RecursionError) as exc:
        print("CIO rejected input or journal: " + type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
