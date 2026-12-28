"""Pure read-only verification CLI for five-strategy first-day settlement & deviation rehearsal.

Strictly guarantees:
- All SQLite connections use URI `?mode=ro` (never creates, modifies, or locks production DBs).
- Zero network calls, zero cloud/SSH access, zero QQ messages, zero real orders.
- Independent verification of BOTH expected batches (cmp-20261228: 25 + legacy: 15 = 40 slots/day)
  to prevent whole-batch omission from passing via shrunk totals.
- Deviation import rehearsal runs exclusively inside `tempfile.TemporaryDirectory()`.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sqlite3
import sys
import tempfile
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

from tools import execution_deviation as ed
from tools import paper_forward_benchmark as pf_bench
from tools.paper_forward_integrity import (
    ExpectedKey,
    ensure_shanghai,
    is_official_session,
    next_official_session,
    open_sessions_between,
    parse_shanghai_timestamp,
    plan_witness_deadline,
    previous_official_session,
)
from tools.system_health import (
    SCHEMA_VERSION as HEALTH_SCHEMA_VERSION,
    evaluate_paper_forward,
    evaluate_system_health,
)

DEFAULT_DUE_DAY = "2026-12-28"
DEFAULT_NEW_BATCH_ID = "cmp-20261228"
DEFAULT_NEW_BATCH_EXPECTED = 25
DEFAULT_LEGACY_BATCH_EXPECTED = 15
DOCUMENTED_INIT_PLAN_SHA256 = "d7934075651dd7919abf92dffc3177d0d9ae1b956be2652031e4291106dbd2e6"
LEGACY_KEY_GLOB = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]:*"
EXPECTED_HEALTH_SERVICES = ("monitor_qq", "data_refresh", "fund_review", "paper_forward")
_PRICE_ONLY_MARKERS = ("000300", "sh000300", "510300", "sh510300", "proxy")


@dataclass(frozen=True)
class CheckResult:
    name: str
    ok: bool
    summary: str
    issues: tuple[str, ...] = ()
    details: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "ok": self.ok,
            "summary": self.summary,
            "issues": list(self.issues),
            "details": self.details or {},
        }


def open_readonly_sqlite(path: Path) -> sqlite3.Connection:
    """Open SQLite strictly in read-only URI mode (`?mode=ro`)."""
    if not path.is_file():
        raise FileNotFoundError(f"SQLite 文件不存在: {path}")
    uri = path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def compute_plan_rows_sha256(rows: Sequence[tuple[str, str, str]]) -> str:
    """Compute SHA-256 matching acceptance record: repr of sorted (plan_key, plan_digest, created_at) tuples."""
    ordered = sorted((str(k), str(d), str(c)) for k, d, c in rows)
    return hashlib.sha256(repr(ordered).encode("utf-8")).hexdigest()


def _batch_key_filter(col: str, batch_id: str, is_legacy: bool) -> tuple[str, str]:
    if is_legacy:
        return f"{col} GLOB ?", LEGACY_KEY_GLOB
    return f"instr({col}, ?) = 1", f"{batch_id}:"


def _read_json_file(path: Path) -> dict[str, Any]:
    raw = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(raw, dict):
        raise ValueError(f"JSON 顶层不是对象: {path.name}")
    return raw


def _load_batches_ro(db: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = db.execute(
        """SELECT batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
           FROM forward_batches
           ORDER BY is_legacy_key_format DESC, created_at ASC"""
    ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        rules = json.loads(str(r["rules_json"]))
        codes = json.loads(str(r["codes_json"]))
        out.append(
            {
                "batch_id": str(r["batch_id"]),
                "started_day": str(r["started_day"]),
                "is_legacy": bool(r["is_legacy_key_format"]),
                "rules": rules,
                "codes": codes,
                "expected_slots": len(rules) * len(codes),
                "seed_cash": float(r["seed_cash"]),
                "min_days": int(r["min_days"]),
            }
        )
    return out


def _check_batches(
    batches: Sequence[dict[str, Any]],
    site_json: Mapping[str, Any],
    *,
    new_batch_id: str,
    new_batch_expected: int,
    legacy_batch_expected: int,
) -> tuple[CheckResult, dict[str, dict[str, Any]]]:
    issues: list[str] = []
    by_id = {b["batch_id"]: b for b in batches}
    legacy_batches = [b for b in batches if b["is_legacy"]]
    new_batch = by_id.get(new_batch_id)

    if new_batch is None:
        issues.append(f"台账缺失预期新版五策略批次: {new_batch_id}")
    elif new_batch["expected_slots"] != new_batch_expected:
        issues.append(
            f"批次 {new_batch_id} 预期格数不符: 实际 {new_batch['expected_slots']} != 预期 {new_batch_expected}"
        )

    if len(legacy_batches) != 1:
        issues.append(f"台账预期存在 1 个原三策略旧批次，实际 {len(legacy_batches)} 个")
    elif legacy_batches[0]["expected_slots"] != legacy_batch_expected:
        lb = legacy_batches[0]
        issues.append(
            f"旧批次 {lb['batch_id']} 预期格数不符: 实际 {lb['expected_slots']} != 预期 {legacy_batch_expected}"
        )

    expected_total = new_batch_expected + legacy_batch_expected
    expected_ids = set()
    if new_batch is not None:
        expected_ids.add(new_batch["batch_id"])
    if len(legacy_batches) == 1:
        expected_ids.add(legacy_batches[0]["batch_id"])
    actual_ids = set(by_id.keys())
    if expected_ids and actual_ids != expected_ids:
        extra = sorted(actual_ids - expected_ids)
        missing = sorted(expected_ids - actual_ids)
        if missing:
            issues.append(f"台账缺失预期批次: {missing}")
        if extra:
            issues.append(f"台账存在未预期批次: {extra}")

    # Independently check site JSON batch_reports & leaderboards
    site_reports = site_json.get("batch_reports")
    if not isinstance(site_reports, Mapping):
        issues.append("站点 JSON 缺少 batch_reports 对象")
    else:
        site_ids = set(site_reports.keys())
        if new_batch_id not in site_ids:
            issues.append(f"站点 JSON batch_reports 缺失新版批次: {new_batch_id}")
        if len(legacy_batches) == 1 and legacy_batches[0]["batch_id"] not in site_ids:
            issues.append(f"站点 JSON batch_reports 缺失旧批次: {legacy_batches[0]['batch_id']}")
        if expected_ids and site_ids != expected_ids:
            issues.append(f"站点 JSON batch_reports 批次集合不符: 实际 {sorted(site_ids)} vs 预期 {sorted(expected_ids)}")

    site_boards = site_json.get("leaderboards")
    if not isinstance(site_boards, Mapping):
        issues.append("站点 JSON 缺少双批次 leaderboards")
    else:
        if expected_ids and set(site_boards.keys()) != expected_ids:
            issues.append(
                f"站点 JSON leaderboards 批次集合不符: 实际 {sorted(site_boards.keys())} vs 预期 {sorted(expected_ids)}"
            )
        selected = site_boards.get(new_batch_id)
        if not isinstance(selected, Mapping) or site_json.get("leaderboard") != selected:
            issues.append("站点默认排行榜与五策略批次不一致")
    if len(legacy_batches) == 1 and site_json.get("primary_batch_id") != legacy_batches[0]["batch_id"]:
        issues.append("站点主卡批次与三策略台账不一致")

    summary = (
        f"双批次核对通过（{new_batch_id}:{new_batch_expected} + 旧批次:{legacy_batch_expected} = {expected_total}）"
        if not issues
        else f"批次核对失败（{len(issues)} 项异常）"
    )
    return (
        CheckResult(
            name="batches",
            ok=not issues,
            summary=summary,
            issues=tuple(issues),
            details={
                "expected_total_slots": expected_total,
                "ledger_batches": {bid: b["expected_slots"] for bid, b in sorted(by_id.items())},
                "site_batch_ids": sorted(site_reports.keys()) if isinstance(site_reports, Mapping) else [],
            },
        ),
        by_id,
    )


def _check_settlements_and_plans(
    db: sqlite3.Connection,
    batches_by_id: Mapping[str, dict[str, Any]],
    *,
    due_day: str,
    next_plan_day: str,
    expected_due_plan_sha256: str | None,
) -> tuple[CheckResult, dict[str, int], dict[str, int], dict[str, int]]:
    issues: list[str] = []
    due_settle_counts: dict[str, int] = {}
    due_plan_counts: dict[str, int] = {}
    next_plan_counts: dict[str, int] = {}
    all_due_plan_tuples: list[tuple[str, str, str]] = []
    due_deadline = plan_witness_deadline(due_day)
    next_deadline = plan_witness_deadline(next_plan_day)
    if next_plan_day != next_official_session(due_day):
        issues.append("次日计划日期不是应结日的下一交易日")

    for bid, meta in sorted(batches_by_id.items()):
        is_legacy = bool(meta["is_legacy"])
        exp_slots = int(meta["expected_slots"])

        # 1. Settlements on due_day
        s_cond, s_param = _batch_key_filter("settle_key", bid, is_legacy)
        s_rows = db.execute(
            f"""SELECT settle_key, strategy_id, rule_version, code, target_day, signal_day
                FROM forward_settlements
                WHERE {s_cond} AND target_day=?""",
            (s_param, due_day),
        ).fetchall()
        due_settle_counts[bid] = len(s_rows)
        if len(s_rows) != exp_slots:
            issues.append(f"批次 {bid} 在 {due_day} 结算条数不符: 实际 {len(s_rows)} != 预期 {exp_slots}")
        s_keys = [str(r["settle_key"]) for r in s_rows]
        if len(s_keys) != len(set(s_keys)):
            issues.append(f"批次 {bid} 在 {due_day} 存在重复 settle_key")
        s_identities = [
            (str(r["target_day"]), str(r["strategy_id"]), int(r["rule_version"]), str(r["code"]))
            for r in s_rows
        ]
        if len(s_identities) != len(set(s_identities)):
            issues.append(f"批次 {bid} 在 {due_day} 存在重复结算身份(target_day/strategy/version/code)")

        # 2. States on due_day
        st_cond, st_param = _batch_key_filter("state_key", bid, is_legacy)
        st_rows = db.execute(
            f"SELECT state_key, strategy_id, rule_version, code FROM forward_states WHERE {st_cond} AND as_of_day=?",
            (st_param, due_day),
        ).fetchall()
        if len(st_rows) != exp_slots:
            issues.append(f"批次 {bid} 在 {due_day} 状态条数不符: 实际 {len(st_rows)} != 预期 {exp_slots}")

        # 3. Witnessed plans for due_day
        p_cond, p_param = _batch_key_filter("plan_key", bid, is_legacy)
        due_p_rows = db.execute(
            f"""SELECT plan_key, plan_digest, created_at, strategy_id, rule_version, code, signal_day
                FROM forward_plans
                WHERE {p_cond} AND target_day=?""",
            (p_param, due_day),
        ).fetchall()
        due_plan_counts[bid] = len(due_p_rows)
        if len(due_p_rows) != exp_slots:
            issues.append(f"批次 {bid} 的 {due_day} 初始计划条数不符: 实际 {len(due_p_rows)} != 预期 {exp_slots}")
        for r in due_p_rows:
            pk, pdig, cat = str(r["plan_key"]), str(r["plan_digest"]), str(r["created_at"])
            all_due_plan_tuples.append((pk, pdig, cat))
            if not pdig.strip():
                issues.append(f"计划缺少摘要: {pk}")
            try:
                ts = parse_shanghai_timestamp(cat)
            except ValueError:
                issues.append(f"计划 created_at 时间无效: {pk} ({cat})")
                continue
            if ts >= due_deadline:
                issues.append(f"计划晚于开盘前截止时间 {due_deadline.isoformat()}: {pk} ({cat})")

        # 4. Next-day plans for next_plan_day
        next_p_rows = db.execute(
            f"""SELECT plan_key, plan_digest, created_at, strategy_id, rule_version, code, signal_day
                FROM forward_plans
                WHERE {p_cond} AND target_day=?""",
            (p_param, next_plan_day),
        ).fetchall()
        next_plan_counts[bid] = len(next_p_rows)
        # Row counts alone cannot detect a missing slot replaced by an unrelated key or version.
        for day, key_col, rows in (
            (due_day, "settle_key", s_rows), (due_day, "state_key", st_rows),
            (due_day, "plan_key", due_p_rows), (next_plan_day, "plan_key", next_p_rows),
        ):
            expected = {
                (ExpectedKey(bid, rule["strategy_id"], rule["rule_version"], code, day)
                 .storage_key(legacy_format=is_legacy), rule["strategy_id"], rule["rule_version"], code)
                for rule in meta["rules"] for code in meta["codes"]
            }
            actual = {(r[key_col], r["strategy_id"], r["rule_version"], r["code"]) for r in rows}
            if actual != expected or len(expected) != exp_slots:
                issues.append(f"批次 {bid} 在 {day} 的 {key_col} 与策略、版本、标的清单不符")
            if key_col != "state_key":
                signal_day = previous_official_session(day)
                if any(r["signal_day"] != signal_day for r in rows):
                    issues.append(f"批次 {bid} 在 {day} 的 {key_col} 信号日应为 {signal_day}")
        if len(next_p_rows) != exp_slots:
            issues.append(f"批次 {bid} 的次日 {next_plan_day} 预挂计划不符: 实际 {len(next_p_rows)} != 预期 {exp_slots}")
        next_p_keys = [str(r["plan_key"]) for r in next_p_rows]
        if len(next_p_keys) != len(set(next_p_keys)):
            issues.append(f"批次 {bid} 在 {next_plan_day} 存在重复 plan_key")
        for r in next_p_rows:
            pk, pdig, cat = str(r["plan_key"]), str(r["plan_digest"]), str(r["created_at"])
            if not pdig.strip():
                issues.append(f"次日计划缺少摘要: {pk}")
            try:
                ts = parse_shanghai_timestamp(cat)
            except ValueError:
                issues.append(f"次日计划 created_at 时间无效: {pk} ({cat})")
                continue
            if ts >= next_deadline:
                issues.append(f"次日计划晚于截止时间 {next_deadline.isoformat()}: {pk} ({cat})")

    plan_sha256 = compute_plan_rows_sha256(all_due_plan_tuples)
    if expected_due_plan_sha256 and plan_sha256 != expected_due_plan_sha256:
        issues.append(
            f"{due_day} 初始计划摘要 SHA-256 不匹配: 实际 {plan_sha256[:16]}... != 预期 {expected_due_plan_sha256[:16]}..."
        )

    tot_settle = sum(due_settle_counts.values())
    tot_next = sum(next_plan_counts.values())
    tot_exp = sum(int(m["expected_slots"]) for m in batches_by_id.values())
    summary = (
        f"结算 {tot_settle}/{tot_exp}，次日计划({next_plan_day}) {tot_next}/{tot_exp}，全部早于截止且无重复"
        if not issues
        else f"结算/计划核对失败（{len(issues)} 项异常）"
    )
    return (
        CheckResult(
            name="settlements_and_plans",
            ok=not issues,
            summary=summary,
            issues=tuple(issues),
            details={
                "due_day": due_day,
                "next_plan_day": next_plan_day,
                "due_settlement_counts": due_settle_counts,
                "due_plan_counts": due_plan_counts,
                "next_plan_counts": next_plan_counts,
                "due_plan_sha256": plan_sha256,
            },
        ),
        due_settle_counts,
        next_plan_counts,
        due_plan_counts,
    )


def _check_fills(
    db: sqlite3.Connection,
    batches_by_id: Mapping[str, dict[str, Any]],
    site_json: Mapping[str, Any],
    *,
    due_day: str,
) -> tuple[CheckResult, dict[str, int]]:
    issues: list[str] = []
    ledger_fills_by_batch: dict[str, int] = {}
    site_reports = site_json.get("batch_reports") if isinstance(site_json.get("batch_reports"), Mapping) else {}

    for bid, meta in sorted(batches_by_id.items()):
        cond, param = _batch_key_filter("settle_key", bid, bool(meta["is_legacy"]))
        rows = db.execute(
            f"SELECT settle_key, fill_count, fills_json FROM forward_settlements WHERE {cond} AND target_day=?",
            (param, due_day),
        ).fetchall()
        batch_fills = 0
        for r in rows:
            fc = int(r["fill_count"])
            try:
                fills = json.loads(str(r["fills_json"] or "[]"))
            except json.JSONDecodeError:
                issues.append(f"fills_json 损坏: {r['settle_key']}")
                continue
            if not isinstance(fills, list) or len(fills) != fc:
                issues.append(
                    f"成交笔数不一致: {r['settle_key']} fill_count={fc} vs fills_json={len(fills) if isinstance(fills, list) else '非数组'}"
                )
            batch_fills += fc
        ledger_fills_by_batch[bid] = batch_fills

        # Compare with latest reconciliation row for this batch/day if present
        rec_row = db.execute(
            """SELECT trade_fill_count FROM forward_reconciliations
               WHERE batch_id=? AND due_day=?
               ORDER BY checked_at DESC LIMIT 1""",
            (bid, due_day),
        ).fetchone()
        if rec_row is not None and int(rec_row["trade_fill_count"]) != batch_fills:
            issues.append(
                f"批次 {bid} 台账对账表 trade_fill_count={rec_row['trade_fill_count']} != 结算实算 {batch_fills}"
            )

        b_rep = site_reports.get(bid)
        if isinstance(b_rep, Mapping) and "trade_fill_count" in b_rep:
            if b_rep.get("trade_fill_count") != batch_fills:
                issues.append(
                    f"批次 {bid} 站点 JSON trade_fill_count={b_rep.get('trade_fill_count')} != 台账实算 {batch_fills}"
                )

    total_fills = sum(ledger_fills_by_batch.values())
    if "trade_fill_count" in site_json and site_json.get("trade_fill_count") != total_fills:
        issues.append(
            f"站点 JSON 汇总 trade_fill_count={site_json.get('trade_fill_count')} != 台账合计 {total_fills}"
        )

    summary = (
        f"模拟成交对账一致（合计 {total_fills} 笔）"
        if not issues
        else f"模拟成交对账失败（{len(issues)} 项异常）"
    )
    return (
        CheckResult(
            name="fills",
            ok=not issues,
            summary=summary,
            issues=tuple(issues),
            details={"total_fills": total_fills, "by_batch": ledger_fills_by_batch},
        ),
        ledger_fills_by_batch,
    )


def _check_benchmark_h00300(
    batches_by_id: Mapping[str, dict[str, Any]],
    site_json: Mapping[str, Any],
    *,
    due_day: str,
    benchmark_cache: Path | None,
) -> CheckResult:
    issues: list[str] = []
    closes: dict[str, float] = {}
    if benchmark_cache is None or not benchmark_cache.is_file():
        issues.append("缺少 H00300 全收益基准缓存文件")
    else:
        try:
            closes = pf_bench.read_cache(benchmark_cache)
        except Exception as exc:
            issues.append(f"H00300 基准缓存校验失败: {exc}")

    # Verify coverage from earliest started_day through due_day
    if closes and batches_by_id:
        start_day = min(str(m["started_day"]) for m in batches_by_id.values())
        if start_day <= due_day:
            needed = [start_day, *open_sessions_between(start_day, due_day)]
            missing = [d for d in needed if d not in closes]
            if missing:
                issues.append(f"H00300 缺失交易日点位: {missing[:5]}")

    # Verify site JSON does not silently substitute a price-only index or ETF proxy for primary benchmark
    leaderboards = site_json.get("leaderboards")
    if isinstance(leaderboards, Mapping):
        for bid, lb in sorted(leaderboards.items()):
            if not isinstance(lb, Mapping):
                issues.append(f"批次 {bid} 排行榜格式无效")
                continue
            if (lb.get("batch_id") != bid or lb.get("latest_complete_day") != due_day
                    or lb.get("frozen") is not False or lb.get("retained_snapshot")):
                issues.append(f"批次 {bid} 排行榜批次、日期或冻结状态异常")
            src = str(lb.get("primary_benchmark_source") or "")
            if lb.get("primary_benchmark_available") is True:
                if "H00300" not in src and "全收益" not in src:
                    issues.append(f"批次 {bid} 主基准来源不是 H00300 全收益指数: {src}")
                if any(marker in src for marker in ("000300", "510300")) and "H00300" not in src:
                    issues.append(f"批次 {bid} 疑似使用价格指数或 ETF 替代 H00300: {src}")
            else:
                issues.append(f"批次 {bid} 站点 JSON 标记 primary_benchmark_available=False")

    summary = (
        f"H00300 全收益基准独立且覆盖完整（{len(closes)} 点，含 {due_day}）"
        if not issues
        else f"H00300 基准校验失败（{len(issues)} 项异常）"
    )
    return CheckResult(
        name="benchmark_h00300",
        ok=not issues,
        summary=summary,
        issues=tuple(issues),
        details={
            "cache_points": len(closes),
            "due_day_close": closes.get(due_day),
            "cache_path_exists": bool(benchmark_cache and benchmark_cache.is_file()),
        },
    )


def _check_site_json_consistency(
    batches_by_id: Mapping[str, dict[str, Any]],
    site_json: Mapping[str, Any],
    *,
    due_day: str,
    due_settle_counts: Mapping[str, int],
    next_plan_counts: Mapping[str, int],
    ledger_fills_by_batch: Mapping[str, int],
) -> CheckResult:
    issues: list[str] = []
    if site_json.get("due_day") != due_day:
        issues.append(f"站点 JSON due_day={site_json.get('due_day')} != 预期 {due_day}")
    if site_json.get("latest_complete_day") != due_day:
        issues.append(
            f"站点 JSON latest_complete_day={site_json.get('latest_complete_day')} != 预期 {due_day}"
        )
    next_day = next_official_session(due_day)
    if site_json.get("next_plan_day") != next_day:
        issues.append(f"站点 JSON 次日计划日期应为 {next_day}")
    if site_json.get("stale") is not False:
        issues.append("站点 JSON 过期或缺少有效 stale 标记")
    good_states = ("ok", "complete", "not_due")
    if site_json.get("state") not in good_states or site_json.get("integrity_state") not in good_states:
        issues.append(
            f"站点 JSON 状态未完成: state={site_json.get('state')}, integrity_state={site_json.get('integrity_state')}"
        )

    tot_exp = sum(int(m["expected_slots"]) for m in batches_by_id.values())
    tot_settled = sum(due_settle_counts.values())
    tot_next = sum(next_plan_counts.values())
    for field, exp in (
        ("expected_count", tot_exp),
        ("settled_count", tot_settled),
        ("next_plan_expected", tot_exp),
        ("next_plan_actual", tot_next),
    ):
        if site_json.get(field) != exp:
            issues.append(f"站点 JSON {field}={site_json.get(field)} != 台账预期 {exp}")

    site_reports = site_json.get("batch_reports") if isinstance(site_json.get("batch_reports"), Mapping) else {}
    for bid, meta in sorted(batches_by_id.items()):
        rep = site_reports.get(bid)
        if not isinstance(rep, Mapping):
            issues.append(f"站点 JSON 缺少批次 {bid} 对账报告")
            continue
        if rep.get("status") not in good_states or rep.get("exit_code") != 0:
            issues.append(f"站点 JSON 批次 {bid} 对账未完成")
        exp_slots = int(meta["expected_slots"])
        for field, exp in (
            ("batch_id", bid),
            ("due_day", due_day),
            ("latest_complete_day", due_day),
            ("next_plan_day", next_day),
            ("expected_count", exp_slots),
            ("settled_count", due_settle_counts.get(bid, 0)),
            ("next_plan_expected", exp_slots),
            ("next_plan_actual", next_plan_counts.get(bid, 0)),
            ("trade_fill_count", ledger_fills_by_batch.get(bid, 0)),
        ):
            if rep.get(field) != exp:
                issues.append(f"站点 JSON 批次 {bid} {field}={rep.get(field)} != 台账 {exp}")

    summary = (
        "站点读回 JSON 与只读台账完全一致"
        if not issues
        else f"站点 JSON 一致性失败（{len(issues)} 项异常）"
    )
    return CheckResult(
        name="site_json_consistency",
        ok=not issues,
        summary=summary,
        issues=tuple(issues),
        details={"expected_total": tot_exp, "settled_total": tot_settled, "next_plan_total": tot_next},
    )


def _check_system_health(
    *,
    now: datetime,
    ledger_path: Path,
    site_json_path: Path,
    expected_batch_ids: Sequence[str],
    earlier_failed: bool,
    monitor_snapshot: Path | None = None,
    refresh_status: Path | None = None,
    fund_review_status: Path | None = None,
    system_health_json: Path | None = None,
) -> CheckResult:
    issues: list[str] = []
    pf_health = evaluate_paper_forward(
        now=now,
        paper_forward_json=site_json_path,
        paper_forward_db=ledger_path,
        expected_batch_ids=expected_batch_ids,
    )
    pf_status = str(pf_health.get("status") or "red")

    if earlier_failed and pf_status == "green":
        issues.append("前序校验已发现异常，但 system_health.paper_forward 仍返回 green")
    if not earlier_failed and pf_status != "green":
        issues.append(f"前序校验全部通过，但 system_health.paper_forward={pf_status} ({pf_health.get('error_code')})")

    full_overall = None
    if system_health_json is not None or any(
        p is not None for p in (monitor_snapshot, refresh_status, fund_review_status)
    ):
        report = (
            _read_json_file(system_health_json)
            if system_health_json is not None
            else evaluate_system_health(
                now=now,
                monitor_snapshot=monitor_snapshot,
                refresh_status=refresh_status,
                fund_review_status=fund_review_status,
                paper_forward_json=site_json_path,
                paper_forward_db=ledger_path,
                expected_batch_ids=expected_batch_ids,
            )
        )
        full_overall = str(report.get("overall_status") or "red")
        if report.get("schema_version") != HEALTH_SCHEMA_VERSION:
            issues.append(f"统一状态灯 schema_version 无效: {report.get('schema_version')}")
        # Compare to the offline audit clock, not the host's wall clock on replay.
        try:
            stamp = datetime.fromisoformat(str(report.get("as_of") or ""))
            if stamp.tzinfo is None or not -timedelta(minutes=10) <= now - stamp <= timedelta(hours=2):
                issues.append("统一状态灯 as_of 无时区、过期或超前")
        except ValueError:
            issues.append("统一状态灯 as_of 缺失或无效")
        svcs = report.get("services")
        if not isinstance(svcs, list):
            issues.append("统一状态灯缺少 services 列表")
        else:
            ids = [str(s.get("id") or "") for s in svcs if isinstance(s, Mapping)]
            if len(svcs) != len(ids) or len(ids) != len(set(ids)) or set(ids) != set(EXPECTED_HEALTH_SERVICES):
                issues.append(f"统一状态灯四服务不完整或重复: {ids}")
            statuses = [s.get("status") for s in svcs if isinstance(s, Mapping)]
            counts = {k: statuses.count(k) for k in ("green", "yellow", "red")}
            if report.get("counts") != counts or full_overall != "green" or counts["green"] != len(EXPECTED_HEALTH_SERVICES):
                issues.append("统一状态灯四服务未全部正常或统计不一致")
            if earlier_failed and full_overall == "green":
                issues.append("前序校验已发现异常，但统一状态灯 overall_status 仍为 green")

    summary = (
        f"状态灯联验通过（paper_forward={pf_status}）"
        if not issues
        else f"状态灯联验失败（{len(issues)} 项异常）"
    )
    return CheckResult(
        name="system_health",
        ok=not issues,
        summary=summary,
        issues=tuple(issues),
        details={
            "paper_forward_status": pf_status,
            "paper_forward_state": pf_health.get("state"),
            "paper_forward_error_code": pf_health.get("error_code"),
            "overall_status": full_overall,
        },
    )


def rehearse_deviation_import(*, due_day: str = DEFAULT_DUE_DAY) -> CheckResult:
    """Run good + duplicate + bad-row rollback rehearsal exclusively in a temp SQLite database."""
    issues: list[str] = []
    with tempfile.TemporaryDirectory(prefix="guanchao_dev_rehearsal_") as tmp:
        tmp_dir = Path(tmp)
        temp_db = tmp_dir / "execution_deviation_rehearsal.sqlite"
        with closing(ed.init_sqlite_ledger(temp_db)):
            pass

        # Seed two synthetic paper reference orders (zero real data)
        ref_seed_path = tmp_dir / "paper_refs.json"
        ref_seed_path.write_text(
            json.dumps(
                {
                    "batch_id": DEFAULT_NEW_BATCH_ID,
                    "strategy_id": "Q003_NAIVE_MA40_CAP",
                    "rule_version": 3,
                    "orders": [
                        {
                            "trade_day": due_day,
                            "code": "510300",
                            "side": "buy",
                            "action": "open_buy",
                            "price": 4.000,
                            "shares": 900,
                            "fee": 0.36,
                        },
                        {
                            "trade_day": due_day,
                            "code": "588170",
                            "side": "buy",
                            "action": "open_buy",
                            "price": 1.250,
                            "shares": 1000,
                            "fee": 0.13,
                        },
                    ],
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        imp_ref = ed.import_paper_orders(temp_db, ref_seed_path)
        refs = ed.load_paper_references(temp_db)
        if imp_ref.get("inserted") != 2 or len(refs) != 2:
            issues.append(f"临时演练库种子参考单导入失败: {imp_ref}")
            return CheckResult("deviation_rehearsal", False, "种子参考单导入失败", tuple(issues))

        ref_510300 = next(r for r in refs if r.code == "510300")
        ref_588170 = next(r for r in refs if r.code == "588170")

        # 1. Valid batch CSV import
        good_csv = tmp_dir / "good_actuals.csv"
        fieldnames = [
            "trade_day", "batch_id", "strategy_id", "rule_version", "code", "side",
            "paper_action", "ref_import_key", "paper_price", "paper_shares", "paper_fee",
            "actual_status", "actual_price", "actual_shares", "actual_fee", "note",
        ]
        with good_csv.open("w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fieldnames)
            w.writeheader()
            w.writerow(
                {
                    "trade_day": due_day,
                    "batch_id": DEFAULT_NEW_BATCH_ID,
                    "strategy_id": "Q003_NAIVE_MA40_CAP",
                    "rule_version": 3,
                    "code": "510300",
                    "side": "buy",
                    "paper_action": ref_510300.paper_action,
                    "ref_import_key": ref_510300.import_key,
                    "paper_price": ref_510300.paper_price,
                    "paper_shares": ref_510300.paper_shares,
                    "paper_fee": ref_510300.paper_fee,
                    "actual_status": "filled",
                    "actual_price": 4.002,
                    "actual_shares": 900,
                    "actual_fee": 0.36,
                    "note": "rehearsal-ok",
                }
            )
        good_res = ed.import_actual_records(temp_db, good_csv)
        if not good_res.get("ok") or good_res.get("inserted") != 1:
            issues.append(f"正常样本导入失败: {good_res}")

        # 2. Idempotent duplicate re-import
        dup_res = ed.import_actual_records(temp_db, good_csv)
        if not dup_res.get("ok") or dup_res.get("inserted") != 0 or dup_res.get("skipped_duplicate") != 1:
            issues.append(f"重复导入幂等性失败: {dup_res}")

        count_before_bad = len(ed.load_records(temp_db))

        # 3. Bad mixed batch (1 valid row + 1 fractional shares 100.5 row) must fail & roll back completely
        bad_frac_csv = tmp_dir / "bad_fractional.csv"
        with bad_frac_csv.open("w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fieldnames)
            w.writeheader()
            w.writerow(
                {
                    "trade_day": due_day,
                    "batch_id": DEFAULT_NEW_BATCH_ID,
                    "strategy_id": "Q003_NAIVE_MA40_CAP",
                    "rule_version": 3,
                    "code": "588170",
                    "side": "buy",
                    "paper_action": ref_588170.paper_action,
                    "ref_import_key": ref_588170.import_key,
                    "paper_price": ref_588170.paper_price,
                    "paper_shares": ref_588170.paper_shares,
                    "paper_fee": ref_588170.paper_fee,
                    "actual_status": "filled",
                    "actual_price": 1.251,
                    "actual_shares": 1000,
                    "actual_fee": 0.13,
                    "note": "rehearsal-valid-row-in-bad-batch",
                }
            )
            w.writerow(
                {
                    "trade_day": due_day,
                    "batch_id": DEFAULT_NEW_BATCH_ID,
                    "strategy_id": "Q003_NAIVE_MA40_CAP",
                    "rule_version": 3,
                    "code": "588170",
                    "side": "buy",
                    "paper_action": ref_588170.paper_action,
                    "ref_import_key": ref_588170.import_key,
                    "paper_price": ref_588170.paper_price,
                    "paper_shares": ref_588170.paper_shares,
                    "paper_fee": ref_588170.paper_fee,
                    "actual_status": "filled",
                    "actual_price": 1.251,
                    "actual_shares": "100.5",
                    "actual_fee": 0.13,
                    "note": "rehearsal-bad-fractional",
                }
            )
        bad_frac_res = ed.import_actual_records(temp_db, bad_frac_csv)
        count_after_frac = len(ed.load_records(temp_db))
        if bad_frac_res.get("ok") or bad_frac_res.get("inserted") != 0 or count_after_frac != count_before_bad:
            issues.append(
                f"小数股数坏样本未拒绝或未回滚: res={bad_frac_res}, before={count_before_bad}, after={count_after_frac}"
            )

        # 4. Bad batch (NaN price) must fail & roll back completely
        bad_nan_json = tmp_dir / "bad_nan.json"
        bad_nan_json.write_text(
            json.dumps(
                [
                    {
                        "trade_day": due_day,
                        "batch_id": DEFAULT_NEW_BATCH_ID,
                        "strategy_id": "Q003_NAIVE_MA40_CAP",
                        "rule_version": 3,
                        "code": "588170",
                        "side": "buy",
                        "paper_action": ref_588170.paper_action,
                        "ref_import_key": ref_588170.import_key,
                        "paper_price": ref_588170.paper_price,
                        "paper_shares": ref_588170.paper_shares,
                        "actual_status": "filled",
                        "actual_price": "NaN",
                        "actual_shares": 1000,
                        "actual_fee": 0.13,
                        "note": "rehearsal-bad-nan",
                    }
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        bad_nan_res = ed.import_actual_records(temp_db, bad_nan_json)
        count_after_nan = len(ed.load_records(temp_db))
        if bad_nan_res.get("ok") or bad_nan_res.get("inserted") != 0 or count_after_nan != count_before_bad:
            issues.append(
                f"NaN 价格坏样本未拒绝或未回滚: res={bad_nan_res}, before={count_before_bad}, after={count_after_nan}"
            )

        # 5. Report smoke test
        metrics = ed.compute_metrics(ed.load_records(temp_db), paper_references=refs)
        md = ed.render_markdown_report(metrics)
        if not md.strip() or metrics["summary"]["total_records"] != 1:
            issues.append("演练报告统计异常")

    summary = (
        "临时库人工成交偏差导入演练通过（正常导入/幂等去重/小数股数与NaN整批回滚均符合预期）"
        if not issues
        else f"临时库演练失败（{len(issues)} 项异常）"
    )
    return CheckResult(
        name="deviation_rehearsal",
        ok=not issues,
        summary=summary,
        issues=tuple(issues),
        details={
            "isolated_temp_db": True,
            "good_inserted": good_res.get("inserted"),
            "duplicate_skipped": dup_res.get("skipped_duplicate"),
            "bad_fractional_rejected": not bad_frac_res.get("ok"),
            "bad_nan_rejected": not bad_nan_res.get("ok"),
            "row_count_unchanged_after_bad": count_after_nan == count_before_bad,
        },
    )


def verify_first_day_settlement(
    *,
    ledger_path: Path,
    site_json_path: Path,
    benchmark_cache: Path | None = None,
    due_day: str = DEFAULT_DUE_DAY,
    next_plan_day: str | None = None,
    new_batch_id: str = DEFAULT_NEW_BATCH_ID,
    new_batch_expected: int = DEFAULT_NEW_BATCH_EXPECTED,
    legacy_batch_expected: int = DEFAULT_LEGACY_BATCH_EXPECTED,
    expected_due_plan_sha256: str | None = None,
    now: datetime | None = None,
    monitor_snapshot: Path | None = None,
    refresh_status: Path | None = None,
    fund_review_status: Path | None = None,
    system_health_json: Path | None = None,
    rehearse_deviation: bool = False,
) -> dict[str, Any]:
    """Run all read-only first-day settlement verification checks and return structured result."""
    eff_due = date.fromisoformat(due_day).isoformat()
    if not is_official_session(date.fromisoformat(eff_due)):
        raise ValueError(f"due_day 不是官方交易日: {eff_due}")
    eff_next = next_plan_day or next_official_session(eff_due)
    eff_now = ensure_shanghai(now or datetime.fromisoformat(f"{eff_due}T22:00:00+08:00"))
    eff_bench = benchmark_cache if benchmark_cache is not None else pf_bench.cache_path(ledger_path)

    site_json = _read_json_file(site_json_path)
    results: list[CheckResult] = []
    with closing(open_readonly_sqlite(ledger_path)) as db:
        batches = _load_batches_ro(db)
        batch_check, batches_by_id = _check_batches(
            batches,
            site_json,
            new_batch_id=new_batch_id,
            new_batch_expected=new_batch_expected,
            legacy_batch_expected=legacy_batch_expected,
        )
        results.append(batch_check)

        sp_check, due_settle_counts, next_plan_counts, _due_plan_counts = _check_settlements_and_plans(
            db,
            batches_by_id,
            due_day=eff_due,
            next_plan_day=eff_next,
            expected_due_plan_sha256=expected_due_plan_sha256,
        )
        results.append(sp_check)

        fills_check, fills_by_batch = _check_fills(db, batches_by_id, site_json, due_day=eff_due)
        results.append(fills_check)

    bench_check = _check_benchmark_h00300(batches_by_id, site_json, due_day=eff_due, benchmark_cache=eff_bench)
    results.append(bench_check)

    site_check = _check_site_json_consistency(
        batches_by_id,
        site_json,
        due_day=eff_due,
        due_settle_counts=due_settle_counts,
        next_plan_counts=next_plan_counts,
        ledger_fills_by_batch=fills_by_batch,
    )
    results.append(site_check)

    # Expected batch ids for system_health must include the full expected set (never shrunk)
    expected_batch_ids = sorted(batches_by_id.keys())
    if new_batch_id not in expected_batch_ids:
        expected_batch_ids.append(new_batch_id)
    earlier_failed = any(not r.ok for r in (batch_check, sp_check, fills_check, site_check))
    health_check = _check_system_health(
        now=eff_now,
        ledger_path=ledger_path,
        site_json_path=site_json_path,
        expected_batch_ids=sorted(set(expected_batch_ids)),
        earlier_failed=earlier_failed,
        monitor_snapshot=monitor_snapshot,
        refresh_status=refresh_status,
        fund_review_status=fund_review_status,
        system_health_json=system_health_json,
    )
    results.append(health_check)

    if rehearse_deviation:
        results.append(rehearse_deviation_import(due_day=eff_due))

    all_ok = all(r.ok for r in results)
    return {
        "ok": all_ok,
        "readonly": True,
        "due_day": eff_due,
        "next_plan_day": eff_next,
        "as_of": eff_now.isoformat(timespec="seconds"),
        "checks": [r.to_dict() for r in results],
    }


def render_text_report(report: Mapping[str, Any]) -> str:
    lines = [
        f"五策略首日结算只读验收：{'PASS' if report.get('ok') else 'FAIL'} "
        f"(due_day={report.get('due_day') or '-'}, next_plan_day={report.get('next_plan_day') or '-'})",
    ]
    for chk in report.get("checks") or []:
        mark = "OK" if chk.get("ok") else "FAIL"
        lines.append(f"[{mark}] {chk.get('name')}: {chk.get('summary')}")
        for issue in chk.get("issues") or []:
            lines.append(f"  - {issue}")
    return "\n".join(lines) + "\n"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="五策略首日结算纯只读验收 CLI（SQLite ?mode=ro）")
    p.add_argument("--ledger", type=Path, default=None, help="只读本地一致性备份 paper_forward.sqlite 路径")
    p.add_argument("--site-json", type=Path, default=None, help="站点导出 paper-forward.json 路径")
    p.add_argument("--benchmark-cache", type=Path, default=None, help="独立 H00300 缓存 JSON 路径")
    p.add_argument("--due-day", default=DEFAULT_DUE_DAY, help="首日应结交易日 YYYY-MM-DD")
    p.add_argument("--next-plan-day", default=None, help="次日预挂计划交易日 YYYY-MM-DD")
    p.add_argument("--new-batch-id", default=DEFAULT_NEW_BATCH_ID)
    p.add_argument("--new-batch-expected", type=int, default=DEFAULT_NEW_BATCH_EXPECTED)
    p.add_argument("--legacy-batch-expected", type=int, default=DEFAULT_LEGACY_BATCH_EXPECTED)
    p.add_argument("--expected-plan-sha256", default=None, help="可选：核对首日初始计划 SHA-256")
    p.add_argument("--now", default=None, help="离线核验北京时间 ISO 字符串，默认应结日 22:00；联验状态灯时请传快照核验时刻")
    p.add_argument("--monitor-snapshot", type=Path, default=None)
    p.add_argument("--refresh-status", type=Path, default=None)
    p.add_argument("--fund-review-status", type=Path, default=None)
    p.add_argument("--system-health-json", type=Path, default=None)
    p.add_argument("--rehearse-deviation", action="store_true", help="在临时 SQLite 库执行偏差导入演练")
    p.add_argument("--format", choices=("text", "json"), default="text")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.ledger is None and args.site_json is None:
        if not args.rehearse_deviation:
            parser.error("必须提供 --ledger 与 --site-json，或单独使用 --rehearse-deviation")
        reh = rehearse_deviation_import(due_day=args.due_day)
        report = {
            "ok": reh.ok,
            "readonly": True,
            "due_day": args.due_day,
            "next_plan_day": "",
            "checks": [reh.to_dict()],
        }
    else:
        if args.ledger is None or args.site_json is None:
            parser.error("--ledger 与 --site-json 必须同时提供")
        now_dt = parse_shanghai_timestamp(args.now) if args.now else None
        report = verify_first_day_settlement(
            ledger_path=args.ledger,
            site_json_path=args.site_json,
            benchmark_cache=args.benchmark_cache,
            due_day=args.due_day,
            next_plan_day=args.next_plan_day,
            new_batch_id=args.new_batch_id,
            new_batch_expected=args.new_batch_expected,
            legacy_batch_expected=args.legacy_batch_expected,
            expected_due_plan_sha256=args.expected_plan_sha256,
            now=now_dt,
            monitor_snapshot=args.monitor_snapshot,
            refresh_status=args.refresh_status,
            fund_review_status=args.fund_review_status,
            system_health_json=args.system_health_json,
            rehearse_deviation=args.rehearse_deviation,
        )

    if args.format == "json":
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(render_text_report(report), end="")
    return 0 if report["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
