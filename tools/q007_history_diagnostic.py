"""Offline, public-only Q007 history diagnosis. No trading, no assumed publication times."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from tools import q007_evidence_check as audit
from tools import q007_fund_evidence as fund
from tools import q007_market_collect as market

CODES = sorted((*market.P0_CODES, *market.EXISTING_9_CODES))
START, END = market.HISTORY_START, market.STRESS_END
SCOPE = {"codes": CODES, "start_day": START, "end_day": END}


def _read(path):
    return json.loads(path.read_bytes())


def _rows(path):
    with path.open(encoding="utf-8") as lines:
        for line in lines:
            yield json.loads(line)


def _copy_raw(root, dest, rel, digest):
    """Resolve inside raw/, including on Windows. Never use the input path for writes."""
    source = (root / rel).resolve(strict=True)
    if not source.is_relative_to(root.resolve() / "raw") or not source.is_file():
        raise ValueError(f"原件路径越界 {rel}")
    data = source.read_bytes()
    if market.sha256_bytes(data) != digest:
        raise ValueError(f"原件摘要不符 {rel}")
    target = dest / digest
    if not target.exists():
        with target.open("xb") as out:
            out.write(data)
    return f"raw/{digest}"


def _market_window(ev):
    # Keep source precision changes out of the same instrument-day.
    if ev["source"] == "ths_unadjusted_year":
        return START, (date.fromisoformat(market.STRESS_START) - timedelta(days=1)).isoformat()
    if ev["source"] == "szse_fund_snapshot":
        if urlsplit(ev["source_url"]).hostname != "www.szse.cn":
            raise ValueError("非交易所历史行情地址")
        return market.STRESS_START, END
    return START, END


def compare_annual(dest, output):
    """Compare overlapping raw bars before filtering out the vendor's stress period."""
    exchange = {(r["code"], r["day"]): r for r in _rows(dest / "daily.jsonl")
                if r["source"] in {"szse_fund_snapshot", "szse_ssjjhq_dayk", "sse_yunhq_dayk"}}
    comparisons = []
    for ev in _read(dest / "raw_evidence_index.json")["evidences"]:
        if ev["source"] != "ths_unadjusted_year":
            continue
        for row in market._parse_cached_evidence_file(dest, ev):
            day = date.fromisoformat(row["day"]).isoformat()
            ref = exchange.get((ev["entity"], day))
            if not ref:
                continue
            changes = {field: Decimal(str(ref[field])) - Decimal(row[field])
                       for field in ("open", "high", "low", "close", "volume", "amount")}
            comparisons.append({
                "code": ev["entity"], "day": day, "exchange_source": ref["source"],
                "exchange_sha256": ref["evidence_sha256"], "vendor_sha256": ev["sha256"],
                "exchange_minus_vendor": {k: str(v) for k, v in changes.items()},
            })
    audit.write_jsonl(output, comparisons)


def build_market(caches, dest):
    raw = dest / "raw"
    raw.mkdir(parents=True)
    entries = []
    for root in caches:
        index = _read(root / "raw_evidence_index.json")
        if index["mode"] != "public" or index["schema_version"] != 1:
            raise ValueError(f"非公开或不兼容的行情缓存 {root}")
        if (root / "manifest.json").exists():
            package = audit.verify_and_load_package("market", root)
            if package.mode != "public" or package.integrity_errors or package.declared_failures:
                raise ValueError(f"行情包未通过校验 {root}")
        for ev in index["evidences"]:
            # Expand the old six-day filter, preserving a fixed source boundary for SZSE.
            src = ev["source"]
            if src not in {"sse_yunhq_dayk", "sse_etf_units", "szse_etf_units_xlsx",
                           "szse_ssjjhq_dayk", "szse_fund_snapshot", "ths_unadjusted_year"}:
                raise ValueError(f"未知行情来源 {src}")
            ev["rel_path"] = _copy_raw(root, raw, ev["rel_path"], ev["sha256"])
            ev["win_start"], ev["win_end"] = _market_window(ev)
            entries.append(ev)
    index = {"schema_version": 1, "mode": "public", "scope": SCOPE, "evidences": entries}
    (dest / "raw_evidence_index.json").write_text(json.dumps(index), encoding="utf-8")
    manifest = market.replay_cache(dest, dest)
    if manifest["failures"] or manifest["diagnostics"]["conflicts_count"]:
        raise ValueError("行情重放存在失败或同键冲突，请查看 conflicts.jsonl")
    return manifest


def _bind(row, root, raw):
    """Retain primary, confirmation and superseded documents under content-derived paths."""
    if isinstance(row, list):
        return [_bind(item, root, raw) for item in row]
    if not isinstance(row, dict):
        return row
    bound = {k: _bind(v, root, raw) for k, v in row.items() if k != "_line"}
    for key, rel in row.items():
        if key.endswith("evidence_path") and rel:
            bound[key] = _copy_raw(root, raw, rel, row[key.removesuffix("path") + "sha256"])
    return bound


def _check_nav(row, raw, pages):
    """Tie a value to the actual F10 page, not just its filename."""
    code, day = row["code"], row["day"]
    url = urlsplit(row["source_url"])
    params = parse_qs(url.query)
    if (row["source"] != "eastmoney_f10_lsjz" or url.scheme != "https"
            or url.netloc != "api.fund.eastmoney.com" or url.path != "/f10/lsjz"
            or params.get("fundCode") != [code] or not params["startDate"][0] <= day <= params["endDate"][0]):
        raise ValueError(f"净值来源不符 {code} {day}")
    digest = row["evidence_sha256"]
    if digest not in pages:
        page = _read(raw / digest)
        items = page["Data"]["LSJZList"]
        values = {r["FSRQ"]: (Decimal(r["DWJZ"]), Decimal(r["LJJZ"])) for r in items}
        if page["ErrCode"] != 0 or len(values) != len(items):
            raise ValueError(f"净值页异常 {code} {day}")
        pages[digest] = (code, str(page["PageIndex"]), values)
    owner, page_no, values = pages[digest]
    if (owner != code or params["pageIndex"] != [page_no]
            or values.get(day) != (Decimal(str(row["unit_nav"])), Decimal(str(row["cum_nav"])))):
        raise ValueError(f"净值与原件不符 {code} {day}")


def build_fund(packages, listings, nav_dir, dest):
    raw = dest / "raw"
    raw.mkdir(parents=True)
    rows = {key: [] for key in audit.PACKAGE_REQUIRED_FILES["fund"]}
    metadata, pages, nav_keys, action_keys = {}, {}, set(), set()

    def add(root, name, item):
        code = item["code"]
        if code not in CODES or item.get("available_at") is not None:
            raise ValueError(f"意外标的或可见时点 {code}")
        row = _bind(item, root, raw)
        if name == "metadata.jsonl":
            if (row["exchange"] != market.expected_exchange_for_etf(code)
                    or not market.is_valid_iso_date(row.get("official_listing_date"))
                    or row.get("verification_status") != "announcement_verified"):
                raise ValueError(f"上市资料未核实 {code}")
            if code in metadata:
                for key in ("exchange", "official_listing_date"):
                    if metadata[code][key] != row[key]:
                        raise ValueError(f"上市信息冲突 {code}")
                return
            metadata[code] = row
        if name == "nav.jsonl":
            key = (code, row["day"])
            if key in nav_keys or not START <= row["day"] <= END:
                raise ValueError(f"净值键重复或越界 {key}")
            _check_nav(row, raw, pages)
            nav_keys.add(key)
        if name == "actions.jsonl":
            key = (code, row["action_type"], row["ex_day"])
            if key in action_keys:
                raise ValueError(f"公司行动重复或存在修订 {key}")
            action_keys.add(key)
        rows[name].append(row)

    for directory in [*packages, listings]:
        kind = "listing" if directory == listings else "fund"
        package = audit.verify_and_load_package(kind, directory)
        if package.mode != "public" or package.integrity_errors or package.declared_failures:
            raise ValueError(f"基金包未通过校验 {directory}")
        for name in (["metadata.jsonl"] if kind == "listing" else rows):
            for item in package.files[name]:
                add(directory, name, item)
    if set(metadata) != set(CODES):
        raise ValueError("上市日期未覆盖本轮研究范围")
    if not nav_dir.is_dir():
        raise FileNotFoundError(nav_dir)
    for path in sorted(nav_dir.glob("*/nav.jsonl")):
        for item in _rows(path):
            if item["code"] != path.parent.name:
                raise ValueError("净值目录与代码不符")
            add(path.parent, path.name, item)
    return fund.write_evidence_bundle(
        out_dir=dest, mode="public", codes=CODES, start_day=START, end_day=END,
        metadata_rows=rows["metadata.jsonl"], nav_rows=rows["nav.jsonl"],
        action_rows=rows["actions.jsonl"], coverage_rows=rows["action_coverage.jsonl"],
        failures=[], anomalies=[], event_reviews=[],
    )


def run(args):
    out = args.out_dir
    inputs = [*args.market_cache, *args.fund_package, args.listings, args.nav_dir,
              args.calendar_dir, *args.time_evidence_dir]
    if any(out.resolve().is_relative_to(path.resolve()) for path in inputs):
        raise ValueError("输出目录不得写入来源包")
    out.mkdir(parents=True, exist_ok=False)
    build_market(args.market_cache, out / "market")
    compare_annual(out / "market", out / "cross-source.jsonl")
    build_fund(args.fund_package, args.listings, args.nav_dir, out / "fund")
    sessions = [r for r in _rows(args.calendar_dir / "sessions.jsonl") if START <= r["day"] <= END]
    days = sorted({row["day"] for row in sessions})
    cutoffs = out / "diagnostic-cutoffs.jsonl"
    audit.write_jsonl(cutoffs, [
        {"day": d, "cutoff_at": f"{d}T21:10:00+08:00",
         "scenario": "diagnostic_scenario_not_formal_cutoff_rule"} for d in days
    ])
    for key, start in (("history", START), ("stress", market.STRESS_START)):
        audit.run_evidence_check(
            market_dir=out / "market", fund_dir=out / "fund", calendar_dir=args.calendar_dir,
            cutoffs_path=cutoffs, out_dir=out / key, codes=CODES, start_day=start, end_day=END,
            time_evidence_dirs=args.time_evidence_dir,
        )
        data = _read(out / key / "visibility.json")
        if not data["integrity_passed"] or data["mode"] != "public":
            raise ValueError(f"联验未通过，请查看 {key}/visibility.json")
        span = (date.fromisoformat(END) - date.fromisoformat(start)).days + 1
        calendar = data["calendar_audit"]
        if (calendar["verified_days_per_exchange"] != {"SSE": span, "SZSE": span}
                or calendar["cross_exchange_discrepancies"]
                or not all(asset["listing_verified"] for asset in data["assets"].values())):
            raise ValueError(f"日历或上市依据有缺口，请查看 {key}/visibility.json")
    return summarize(out, [s for s in sessions if s["is_open"] is True])


def summarize(out, sessions):
    listing = {r["code"]: r for r in _rows(out / "fund/metadata.jsonl")}
    expected = {(code, s["day"]) for code, meta in listing.items() for s in sessions
                if s["exchange"] == meta["exchange"] and s["day"] >= meta["official_listing_date"]}
    report = {"diagnostic_only": True, "ready_for_full_q007_backtest": False,
              "codes": CODES, "excluded_candidates": sorted(set(market.FORMAL_POOL_BUCKET) - set(CODES)),
              "expected_code_days": len(expected), "fields": {}}
    report["windows"] = {}
    for window in ("history", "stress"):
        data = _read(out / window / "visibility.json")
        te = data["time_evidence_audit"]
        report["windows"][window] = {
            "expected_code_days": sum(a["expected_sessions"] for a in data["assets"].values()),
            "passing_pit": data["summary"]["codes_passing_window_pit_all_eight"],
            "time_evidence": {k: te[k] for k in ("matched_rows", "unmatched_rows",
                              "exact_publication_bound_rows") if k in te},
        }
    if not expected or len(expected) != report["windows"]["history"]["expected_code_days"]:
        raise ValueError("逐日分母与独立联验不一致")
    gaps, extras = [], []
    for file, fields in [("market/daily.jsonl", ("ohlcv", "amount")),
                         ("market/units.jsonl", ("shares",)),
                         ("fund/nav.jsonl", ("unit_nav", "cum_nav"))]:
        sources = {field: {} for field in fields}
        for row in _rows(out / file):
            key = row["code"], row["day"]
            if key not in expected:
                extras.append({"file": file, "code": key[0], "day": key[1]})
                continue
            for field in fields:
                _, errors = audit._extract_field_value(field, row)
                if errors:
                    continue
                if key in sources[field]:
                    raise ValueError(f"交易日数据重复 {field} {key}")
                sources[field][key] = row["source"]
        for field, present in sources.items():
            missing = expected - present.keys()
            report["fields"][field] = {"present": len(present), "missing": len(missing),
                                       "sources": dict(Counter(present.values()))}
            gaps.extend({"code": c, "day": d, "field": field} for c, d in sorted(missing))
    report["outside_calendar_or_listing"] = dict(Counter(row["file"] for row in extras))
    pairs = list(_rows(out / "cross-source.jsonl"))
    report["cross_source_pairs"] = len(pairs)
    report["largest_absolute_differences"] = {}
    if pairs:
        for field in ("open", "high", "low", "close", "volume", "amount"):
            value, code, day = max((abs(Decimal(row["exchange_minus_vendor"][field])),
                                    row["code"], row["day"]) for row in pairs)
            if value:
                report["largest_absolute_differences"][field] = {
                    "code": code, "day": day, "absolute_difference": str(value)}
    audit.write_jsonl(out / "excluded.jsonl", extras)
    audit.write_jsonl(out / "gaps.jsonl", gaps)
    (out / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market-cache", nargs="+", type=Path, required=True)
    parser.add_argument("--fund-package", nargs="+", type=Path, required=True)
    parser.add_argument("--listings", type=Path, required=True)
    parser.add_argument("--nav-dir", type=Path, required=True)
    parser.add_argument("--calendar-dir", type=Path, required=True)
    parser.add_argument("--time-evidence-dir", nargs="+", type=Path, default=[])
    parser.add_argument("--out-dir", type=Path, required=True)
    print(json.dumps(run(parser.parse_args()), indent=2))


if __name__ == "__main__":
    main()
