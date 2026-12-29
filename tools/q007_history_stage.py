"""Build a new, offline Q007 v2 staging snapshot. No backtest or download.

Usage: python -m tools.q007_history_stage --out-dir data/q007-research/stage-01
The destination must not already exist. Only manifest.json marks a complete run.
"""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

from etf_monitor.calendar import official_days
from tools import q007_asset_study as q
from tools.paper_forward_integrity import open_sessions_between


FROZEN_V2 = "676eed7a3ca30c5854ecdd9e9ef2bf39919f00d272d466130ce86d1d1f17e6dd"
POOL = {code: bucket for bucket, codes in q.Q007_FORMAL_CANDIDATE_POOL.items() for code in codes}
P0 = [item["code"] for item in q.Q007_COLLECTION_CONTRACT["p0_new_collection"]]
REFERENCE = "sh000300"
START, END = "2022-01-01", "2026-12-31"


def verify_definition() -> None:
    # Reconstruct the *registered* spec, including its archived input identifiers.
    # This does not authenticate the actual local source. It is hashed separately.
    spec = q.q007_protocol_definition()["spec"]
    spec["input_hashes"] = {
        "all_ok": True,
        "files": {name: dict(exists=True, expected=digest, actual=digest, ok=True)
                  for name, digest in q.EXPECTED_INPUT_SHA256.items()},
    }
    if q.canonical_digest(spec) != FROZEN_V2:
        raise ValueError("Q007 frozen v2 definition mismatch")


def snapshot_hash(path: Path) -> str:
    if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-journal")):
        raise ValueError("Use a standalone consistent SQLite backup without a WAL or journal")
    return q.sha256_file(path)


def copy_snapshot(src: sqlite3.Connection, dst: sqlite3.Connection) -> None:
    # Copy the existing raw snapshot fields. Do not guess amount from close × volume,
    # cumulative NAV from NAV, listing from first trade, or available_at from observation.
    symbols = [REFERENCE, *(("sh" if c.startswith("5") else "sz") + c for c in POOL)]
    tables = (
        ("daily", "symbol", symbols, "open,high,low,close,volume", "amount,source,available_at"),
        ("units", "code", list(POOL), "shares", "source,available_at"),
        ("unit_nav", "code", list(POOL), "nav AS unit_nav", "first_seen,source,available_at,cum_nav"),
    )
    for table, key, ids, fields, optional in tables:
        target = "unit_nav_ext" if table == "unit_nav" else table
        columns = {r[1] for r in src.execute(f"PRAGMA table_info({table})")}
        extras = optional.split(",")
        names = [s.split()[-1] for s in fields.split(",")] + extras
        dst.execute(f"CREATE TABLE {target}({key} TEXT,day TEXT,{','.join(names)},PRIMARY KEY({key},day))")
        if not columns:
            continue
        selected = ",".join(name if name in columns else "NULL" for name in extras)
        values = src.execute(
            f"SELECT {key},day,{fields},{selected} FROM {table} "
            f"WHERE {key} IN ({','.join('?' for _ in ids)}) AND day BETWEEN ? AND ? ORDER BY {key},day",
            (*ids, START, END),
        )
        dst.executemany(f"INSERT INTO {target} VALUES({','.join('?' for _ in range(len(names)+2))})", values)

    dst.execute("CREATE TABLE observations(kind,entity,day,recorded_utc,origin,body)")
    if src.execute("PRAGMA table_info(input_versions)").fetchone():
        # Keep the original version evidence separate. A baseline ingestion timestamp
        # cannot establish that a historical value was visible at a signal cutoff.
        for kind, _, ids, _, _ in tables:
            versions = src.execute(
                "SELECT kind,entity,day,recorded_utc,origin,body FROM input_versions "
                f"WHERE kind=? AND entity IN ({','.join('?' for _ in ids)}) AND day BETWEEN ? AND ? "
                "ORDER BY entity,day,recorded_utc,id", (kind, *ids, START, END),
            )
            dst.executemany("INSERT INTO observations VALUES(?,?,?,?,?,?)", versions)


def coverage(db: sqlite3.Connection) -> list[dict]:
    db.row_factory = sqlite3.Row
    sessions = {r[0] for r in db.execute("SELECT day FROM daily WHERE symbol=?", (REFERENCE,))}
    if not sessions:
        raise ValueError("No sh000300 reference dates")
    rows = []
    for code, bucket in POOL.items():
        symbol = ("sh" if code.startswith("5") else "sz") + code
        dates = {}
        for table, key, entity, fields in (
            ("daily", "symbol", symbol, ("open", "high", "low", "close", "volume")),
            ("units", "code", code, ("shares",)),
            ("unit_nav_ext", "code", code, ("unit_nav",)),
        ):
            data = [dict(r) for r in db.execute(f"SELECT * FROM {table} WHERE {key}=?", (entity,))]
            dates[table] = {r["day"] for r in data if all(q._positive(r[f]) for f in fields)}
            dates[table + "_provenance"] = {r["day"] for r in data if q._has_provenance(r, r["day"])}
            if table == "daily":
                dates["amount"] = {r["day"] for r in data if q._positive(r["amount"])}
            if table == "unit_nav_ext":
                dates["cum_nav"] = {r["day"] for r in data if q._positive(r["cum_nav"])}
        for year in range(2022, 2027):
            ref = {day for day in sessions if day.startswith(str(year))}
            row = dict(code=code, bucket=bucket, p0=int(code in P0), year=year,
                       reference_days=len(ref), through=max(ref, default=""))
            for kind, days in dates.items():
                row[kind] = len(ref & days)
                row[kind + "_gap"] = len(ref - days)
            rows.append(row)
    return rows


def calendar_diagnostics(db: sqlite3.Connection) -> dict:
    """Count observed dates against an independent calendar, even when an entire segment is absent."""
    years = set(official_days())
    observed: dict[str, set[str]] = {}
    for symbol, day in db.execute("SELECT symbol,day FROM daily"):
        observed.setdefault(symbol, set()).add(day)

    def window(start: date, end: date) -> dict:
        checked, unknown, days = [], [], []
        for year in range(start.year, end.year + 1):
            if year not in years:
                unknown.append(year)
                continue
            checked.append(year)
            first = max(start, date(year, 1, 1))
            last = min(end, date(year, 12, 31))
            days.extend(open_sessions_between((first - timedelta(days=1)).isoformat(), last.isoformat()))
        expected = set(days)
        ref = observed.get(REFERENCE, set())
        return {
            "from": start.isoformat(), "through": end.isoformat(),
            "checked_years": checked, "unverified_years": unknown,
            "expected_sessions_in_checked_years": len(days),
            "reference_sessions": len(expected & ref),
            "missing_reference_dates": [d for d in days if d not in ref],
            "candidate_bar_sessions": {
                c: len(expected & observed.get(("sh" if c.startswith("5") else "sz") + c, set()))
                for c in POOL
            },
        }

    return {
        "source": "etf_monitor.calendar.official_days",
        "scope": "Date presence only. No inferred holidays, listing dates or eligibility.",
        "historical": window(date.fromisoformat(START), q.FULL_YEAR_BASE),
        "stress": window(q.FULL_YEAR_BASE + timedelta(days=1), q.FULL_YEAR_END),
    }


def build_stage(source: Path, out_dir: Path) -> dict:
    verify_definition()
    before = snapshot_hash(source)
    out_dir.mkdir(parents=True, exist_ok=False)
    stage = out_dir / "history-stage.sqlite"
    with closing(q._open_readonly_db(source)) as src, closing(sqlite3.connect(stage)) as dst:
        src.execute("BEGIN")
        with dst:
            copy_snapshot(src, dst)
        if dst.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise ValueError("Staging database failed integrity check")
        annual = coverage(dst)
        calendar = calendar_diagnostics(dst)
        counts = {t: dst.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                  for t in ("daily", "units", "unit_nav_ext", "observations")}
        observations = [list(r) for r in dst.execute(
            "SELECT kind,origin,count(*),min(recorded_utc),max(recorded_utc) "
            "FROM observations GROUP BY kind,origin ORDER BY kind,origin")]
    if before != snapshot_hash(source):
        raise ValueError("Source snapshot changed during staging")
    inventory = [dict(kind="etf", code=code) for code in POOL]
    contracts = q.inspect_history_db_contract(stage, inventory)
    present = sorted(c for c, fields in contracts.items() if fields["first_bar_day"])
    gate = q.validate_q007_universe_coverage(present, asset_contracts=contracts, fail_closed=False)
    with (out_dir / "coverage.csv").open("x", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(annual[0]))
        writer.writeheader()
        writer.writerows(annual)
    report = {
        "stage_only": True, "registered_protocol_sha256": FROZEN_V2,
        "source_file": source.name, "source_sha256": before, "stage_sha256": q.sha256_file(stage),
        "matches_registered_history": before == q.EXPECTED_INPUT_SHA256["history.sqlite"],
        "reference": "sh000300 observed days, not an official calendar. Gaps include pre-listing dates.",
        "calendar_diagnostics": calendar,
        "coverage": "Positive raw fields on reference dates. Provenance counts require source and "
                    "timezone-aware available_at. Neither counts nor first_seen establish PIT eligibility.",
        "scope": "2022–2026 raw daily, units, unit_nav and input_versions only. Corporate actions "
                 "and listing evidence require independent collection. No adjusted series or backtest.",
        "through": max(r["through"] for r in annual), "counts": counts,
        "observation_ranges_kind_origin_count_min_max": observations,
        "codes_with_bars": present, "missing_p0_bars": [c for c in P0 if c not in present],
        "contract_failures": {c: q.validate_asset_data_contract(c, v) for c, v in contracts.items()},
        "missing_buckets": gate["missing_buckets"],
        "static_contracts_satisfied": gate["ready_for_full_q007_backtest"],
        "point_in_time_verified": False,
        "eligibility_note": "Staging never authorizes a backtest. Version visibility at each decision "
                            "time and corporate action adjustments require independent validation.",
        "ready_for_full_q007_backtest": False,
    }
    tmp = out_dir / "manifest.tmp"
    tmp.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(out_dir / "manifest.json")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=q.ROOT / "data/history.sqlite")
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    summary = build_stage(args.source, args.out_dir)
    print(json.dumps({k: v for k, v in summary.items() if k != "contract_failures"}, indent=2))
