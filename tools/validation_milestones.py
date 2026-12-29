"""Local-only checkpoint calculations for the five-strategy observation batch.

The ledger is a standalone read-only backup. Never fetch prices, settle an order,
attach to a running service or modify a leaderboard. Results are review drafts.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import asdict
from datetime import date
from pathlib import Path

from tools import paper_forward as pf
from tools.paper_forward_benchmark import read_cache
from tools.paper_forward_integrity import atomic_write_text, open_sessions_between
from tools.paper_forward_leaderboard import build_batch_leaderboard

BATCH = "cmp-20261228"
BASE = "2026-12-25"
PERIOD = 20
REVIEWS = {5: "工程验收", 20: "初评", 60: "首次正式评审", 120: "稳定性评审"}
TABLES = (
    ("forward_states", "as_of_day", "state_key"),
    ("forward_plans", "target_day", "plan_key"),
    ("forward_settlements", "target_day", "settle_key"),
)


def progress(count: int) -> dict:
    target = next((n for n in REVIEWS if count < n), None)
    next_report = (count // PERIOD + 1) * PERIOD
    return {
        "common_days": count, "next_report_day": next_report,
        "days_to_report": next_report - count, "next_review_day": target,
        "days_to_review": target - count if target else None,
        "next_review": REVIEWS.get(target, "周年复核按实际日期安排"),
        "observation_only": count < 120,
    }


def _encode(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, indent=2) + "\n"


def _manifest(db):
    batch = pf._load_active_batch(db, BATCH)
    expected = {(sid, ver, role) for sid, ver, role, _ in pf.ALL_REGISTERED_RULES}
    if (not batch or batch.is_legacy_key_format or batch.started_day != BASE
            or batch.min_days != 120 or batch.seed_cash != 10_000
            or len(batch.codes) != 5 or set(batch.codes) != set(pf.DEFAULT_CODES)
            or len(batch.rules) != 5 or any(not r.protocol_sha256 for r in batch.rules)
            or {(r.strategy_id, r.rule_version, r.role) for r in batch.rules} != expected):
        raise ValueError("批次、版本或冻结清单不符，暂停评估")
    return batch


def _complete_days(db, batch, through):
    """Re-use plan witness, position, fee and cash conservation checks. Stop at first gap."""
    protocols = {r.strategy_id: r.protocol_sha256 for r in batch.rules}
    days = []
    prev = BASE
    for day in open_sessions_between(BASE, through):
        keys = batch.expected_keys_for_day(day)
        if len(keys) != 25:
            return days, f"{day} 参与清单不足 25 格"
        if not days:
            base_states, _, _, issues = pf._inspect_day_states(db, batch, BASE, keys)
            if issues or len(base_states) != 25 or any(
                st.active_days or st.total_shares() or st.cash != batch.seed_cash or eq != batch.seed_cash
                for st, eq in base_states.values()
            ):
                return [], "基期状态不完整或非空仓起跑"
        plans, _, _, errors = pf._inspect_day_plans(db, batch, day, prev, keys, protocols)
        states, _, _, state_errors = pf._inspect_day_states(db, batch, day, keys)
        settlements, _, settle_errors = pf._inspect_existing_settlements(db, batch, day, keys, protocols)
        problems = errors + state_errors + settle_errors
        if problems:
            return days, f"{day} {problems[0]['code']}"
        if not (len(plans) == len(states) == len(settlements) == 25):
            return days, f"{day} 计划、状态或结算缺格"
        days.append(day)
        prev = day
    return days, None


def _window(window):
    fields = ("strategy_id", "version", "return_pct", "excess_pct", "max_drawdown_pct",
              "avg_position_pct", "total_fees", "turnover_pct", "trade_count",
              "still_losing_tag", "evidence_sufficient", "gate_summary")
    if window["frozen"] or len(window["rows"]) != 5:
        raise ValueError("榜单冻结或策略缺失")
    return {
        "base_day": window["base_day"], "end_day": window["end_day"],
        "days": window["sample_days"], "H00300_pct": window["benchmarks"]["csi300_tr"]["return_pct"],
        "rows": [{k: row[k] for k in fields} for row in window["rows"]],
    }


def _markdown(report):
    n = report["node"]
    lines = [f"# 观潮 · {report['source']} · 第 {n} 日 · {report['review']}", "",
             f"批次 {BATCH}，截至 {report['as_of']}。仅供人工复核，未对策略作出晋级决定。",
             "交易笔数不代表独立机会数。事件归组、市况覆盖和人工执行偏差待单独核验。", ""]
    for label, key in (("最近 20 日", "period"), ("起跑以来", "cumulative")):
        window = report[key]
        lines += [f"## {label}", "",
                  f"期初收盘 {window['base_day']}，期末收盘 {window['end_day']}，"
                  f"H00300 收益 {window['H00300_pct']:+.2f}%。", "",
                  "| 策略 | 净收益 | 超额（百分点） | 最大回撤 | 平均仓位 | 费用（元） | 换手 | 成交笔数 |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for r in sorted(window["rows"], key=lambda v: v["strategy_id"]):
            lines.append(f"| {r['strategy_id'][:4]} v{r['version']} | {r['return_pct']:+.2f}% {r['still_losing_tag']} "
                         f"| {r['excess_pct']:+.2f} | {r['max_drawdown_pct']:.2f}% | {r['avg_position_pct']:.1f}% "
                         f"| {r['total_fees']:.2f} | {r['turnover_pct']:.2f}% | {r['trade_count']} |")
        lines.append("")
    lines += ["## 截至节点的关键事件", ""]
    for r in sorted(report["cumulative"]["rows"], key=lambda v: v["strategy_id"]):
        tag = "已覆盖" if r["evidence_sufficient"] else "证据不足"
        lines.append(f"- {r['strategy_id'][:4]}　{tag} · {r['gate_summary']}")
    if n < 120:
        lines += ["", "未满 120 个有效共同交易日，仍为观察榜。"]
    return "\n".join(lines) + "\n"


def _write(path, text):
    if not path.is_file() or path.read_text(encoding="utf-8") != text:
        atomic_write_text(path, text)


def generate(ledger: Path, benchmark: Path, through: str, out: Path, *, demo: bool = False) -> dict:
    """One offline invocation discovers and regenerates all due checkpoints as of their own cutoffs."""
    if date.fromisoformat(through).isoformat() != through or through < BASE:
        raise ValueError("截止日期须为基期或之后的 ISO 日期")
    source = "模拟验收" if demo else "本地台账副本"
    folder = out / ("demo" if demo else "snapshot") / BATCH
    # Local snapshots must be standalone. A live WAL must never be ignored.
    if any(Path(str(ledger) + ext).exists() for ext in ("-wal", "-journal")):
        raise ValueError("请使用独立一致性备份")
    closes = read_cache(benchmark) if benchmark.is_file() else {}
    with closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        batch = _manifest(db)
        days, problem = _complete_days(db, batch, through)
        index = dict(schema_version=1, source=source, batch_id=BATCH, through=through,
                     last_complete_day=days[-1] if days else None, blocked=problem,
                     reports=[], **progress(len(days)))
        # The leaderboard reads all stored rows, including future versions and plan summaries.
        # Temp views on this connection constrain *all three* tables without touching main.
        db.execute("CREATE TEMP TABLE cutoff(day TEXT)")
        db.execute("INSERT INTO cutoff VALUES (?)", (BASE,))
        for table, day_col, key in TABLES:
            db.execute(f"CREATE TEMP VIEW {table} AS SELECT * FROM main.{table} "
                       f"WHERE {day_col} <= (SELECT day FROM cutoff) AND instr({key}, '{BATCH}:')=1")
        missing = next((d for d in [BASE, *days] if d not in closes), None)
        index["first_missing_benchmark"] = missing
        for n in range(PERIOD, len(days) + 1, PERIOD):
            end = days[n - 1]
            if missing and missing <= end:
                break
            db.execute("UPDATE cutoff SET day=?", (end,))
            tr = {d: closes[d] for d in [BASE, *days[:n]]}
            board = build_batch_leaderboard(db, asdict(batch), due_day=end, latest_complete_day=end,
                                            csi300_tr_series=tr, csi300_tr_source="H00300")
            if board["frozen"] or board["common_days"] != n:
                index["blocked"] = f"{end} 榜单冻结或日数不符"
                break
            digest = hashlib.sha256(_encode([asdict(batch), tr]).encode())
            for table, _, key in TABLES:
                for row in db.execute(f"SELECT * FROM {table} ORDER BY {key}"):
                    digest.update(json.dumps(row, allow_nan=False).encode())
            report = dict(schema_version=1, batch_id=BATCH, node=n, as_of=end, source=source,
                          input_sha256=digest.hexdigest(), review=REVIEWS.get(n, "阶段观察"),
                          period=_window(board["windows"]["20d"]),
                          cumulative=_window(board["windows"]["since_start"]))
            raw = _encode(report)
            stem = f"day-{n:03d}-{hashlib.sha256(raw.encode()).hexdigest()[:16]}"
            _write(folder / (stem + ".json"), raw)
            _write(folder / (stem + ".md"), _markdown(report))
            index["reports"].append(dict(node=n, as_of=end, file=stem + ".json", markdown=stem + ".md"))
        index["pending_nodes"] = list(range((len(index["reports"]) + 1) * PERIOD, len(days) + 1, PERIOD))
        _write(folder / "progress.json", _encode(index))
        return index


def compare(ledger: Path, benchmark: Path, through: str, report_dir: Path, *, demo: bool = False) -> dict:
    """Recompute from the source, without using the report engine or changing its output."""
    metric_names = {"return_pct": "net_return_pct", "excess_pct": "excess_pp",
                    "max_drawdown_pct": "max_drawdown_pct", "avg_position_pct": "avg_position_pct",
                    "total_fees": "total_fees", "turnover_pct": "turnover_pct", "trade_count": "fill_count"}
    issues = []
    comparisons = 0
    mode = "simulated" if demo else "readonly_local"

    def read(path):
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"{path.name} 格式错误")
        return data

    with tempfile.TemporaryDirectory() as tmp:
        ref = generate(ledger, benchmark, through, Path(tmp), demo=demo)
        folder = Path(tmp) / ("demo" if demo else "snapshot") / BATCH
        progress_doc = read(report_dir / "progress.json")
        catalog = read(report_dir / "reports/index.json")
        nodes = [r["node"] for r in ref["reports"]]
        if ref["blocked"] or ref["pending_nodes"] or progress_doc.get("blockers"):
            issues.append("台账、基准或报告存在阻断")
        if (progress_doc.get("as_of_day") != through
                or progress_doc.get("verified_common_days") != ref["common_days"]
                or any(d.get("batch_id") != BATCH or d.get("mode") != mode for d in (progress_doc, catalog))
                or catalog.get("report_count") != len(nodes)
                or [e["milestone_day"] for e in catalog["entries"]] != nodes):
            issues.append("批次、模式、进度或索引不符")
        for checkpoint in ref["reports"]:
            n = checkpoint["node"]
            expected = read(folder / checkpoint["file"])
            report = read(report_dir / f"reports/m{n:03d}.json")
            if (report.get("batch_id") != BATCH or report.get("mode") != mode
                    or report.get("milestone_day") != n or report.get("cutoff_day") != expected["as_of"]
                    or report.get("auto_pass") is not False or report.get("benchmark_available") is not True):
                issues.append(f"第 {n} 日报告标识或状态不符")
            for key in ("period", "cumulative"):
                window, actual = expected[key], report[key + "_window"]
                rows = {r["strategy_id"]: r for r in actual["strategies"]}
                if (any(window[k] != actual.get(k) for k in ("base_day", "end_day"))
                        or actual.get("sample_days") != window["days"]
                        or actual.get("benchmark_code") != "H00300"
                        or actual.get("h00300_return_pct") != window["H00300_pct"]
                        or len(actual["strategies"]) != 5 or len(rows) != 5):
                    issues.append(f"{n} {key} 日期、基准或策略数不符")
                for row in window["rows"]:
                    sid = row["strategy_id"]
                    got = rows.get(sid, {})
                    if got.get("version") != row["version"]:
                        issues.append(f"{n} {key} {sid} 版本不符")
                    for name, alias in metric_names.items():
                        comparisons += 1
                        if isinstance(got.get(alias), bool) or got.get(alias) != row[name]:
                            issues.append(f"{n} {key} {sid} {alias} 不符")
    return dict(mode=mode, batch_id=BATCH, through=through, common_days=ref["common_days"],
                nodes=nodes, comparisons=comparisons, issues=issues, matched=not issues)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", required=True, type=Path)
    parser.add_argument("--benchmark-cache", required=True, type=Path)
    parser.add_argument("--through", required=True)
    parser.add_argument("--out-dir", type=Path, default=Path("data/strategy-validation-local"))
    parser.add_argument("--demo", action="store_true", help="Label synthetic inputs and isolate outputs")
    parser.add_argument("--compare-dir", type=Path, help="Read and compare existing strategy_validation reports")
    args = parser.parse_args()
    if args.compare_dir:
        check = compare(args.ledger, args.benchmark_cache, args.through, args.compare_dir, demo=args.demo)
        print(_encode(check))
        raise SystemExit(0 if check["matched"] else 1)
    result = generate(args.ledger, args.benchmark_cache, args.through, args.out_dir, demo=args.demo)
    print(_encode(result))
    raise SystemExit(1 if result["blocked"] or result["pending_nodes"] else 0)
