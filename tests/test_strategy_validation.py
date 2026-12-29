"""Comprehensive acceptance tests for tools/strategy_validation.py (Section 5 matrix + #11/#12 hardening).

Covers:
1. Milestone boundaries (0, 5, 19, 20, 21, 39, 40, 59, 60, 61, 119, 120, 121, 140),
   day-0 waiting state, day-5 engineering check (no periodic report), day-60 formal review,
   day-120 stability review (NOT auto-pass), calendar-anniversary full-year node.
2. Catch-up (19 -> 61), idempotent rerun (zero rewrites), interrupted write recovery
   (corrupt report / temp file / missing index / missing markdown), historical revision
   traceability under revisions/, and append stability (day 62+ does not rewrite m020/m040/m060).
3. Cutoff isolation & zero future-data leakage (standalone day-20 vs day-61 backfill,
   drastic valid perturbation of prices/regimes on day 21+, direct helper leakage checks).
4. Integrity & counting edge cases (dual-batch 15 vs 25 + prefix-collision batch,
   2027 New Year/Spring Festival holidays, zero-trade settled day, missing full day,
   missing single slot, duplicate logical key, version mismatch, H00300 missing freeze
   + recovery backfill without proxy substitution, event grouping + detail preservation,
   "资料不足" pre-warmup/missing regime handling).
5. Independent hand-calculated arithmetic check for period [21..40] & cumulative [1..40]
   (return, MDD, excess pp, fees, turnover, "仍亏损" tag) cross-checked against
   build_batch_leaderboard at the exact same cutoff day — with 100% cashflow-conserved ledger.
6. Zero-impact & isolation (input SHA-256 unchanged, protected-path refusal,
   execution deviation "未评估", no personal-data leakage).
7. Hardened original-program verification (#11/#12): tampered day-0/day-1/mid-day plan_digest,
   late witness timestamp (>= 09:25), lookahead signal_day mismatch, settlement cashflow
   conservation error, missing forward_plans on settled day, blocked reconciliation record,
   missing forward_market_snapshots reference, AND full verification that build_simulated_ledger
   (and data/strategy-validation-local/simulated/) passes pf._find_latest_complete_day with 0 issues.
"""
from __future__ import annotations

import hashlib
import json
import pathlib
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import date, timedelta

from etf_monitor.calendar import official_days
from tools import paper_forward as pf
from tools import strategy_validation as sv
from tools.paper_forward_leaderboard import build_batch_leaderboard

CODES = sv.TARGET_CODES
BATCH_ID = sv.TARGET_BATCH_ID
BASELINE = sv.TARGET_BASELINE_DAY  # 2026-12-25
FIRST_DAY = sv.TARGET_FIRST_PLANNED_DAY  # 2026-12-28
TARGET_RULES = list(sv.TARGET_PARTICIPANTS)
LEGACY_RULES = list(sv.LEGACY_EXPECTED_RULES)


def _sha256_file(path: pathlib.Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _sessions_after(start_day: str, count: int) -> list[str]:
    closed = official_days()
    cur = date.fromisoformat(start_day)
    out: list[str] = []
    while len(out) < count:
        cur += timedelta(days=1)
        if cur.weekday() < 5 and cur not in closed[cur.year]:
            out.append(cur.isoformat())
    return out


def _sessions_before_inclusive(end_day: str, count: int) -> list[str]:
    closed = official_days()
    cur = date.fromisoformat(end_day)
    out: list[str] = []
    while len(out) < count:
        if cur.weekday() < 5 and cur not in closed[cur.year]:
            out.append(cur.isoformat())
        cur -= timedelta(days=1)
    out.reverse()
    return out


def _make_batch_row(
    batch_id: str,
    started_day: str,
    rules: list[tuple[str, int, str, str]],
    codes: tuple[str, ...] = CODES,
    *,
    is_legacy: bool = False,
    seed_cash: float = 10_000.0,
    min_days: int = 120,
) -> dict[str, object]:
    rule_specs = [
        {
            "strategy_id": sid,
            "rule_version": ver,
            "role": role,
            "label": label,
            "start_day": started_day,
            "end_day": None,
            "protocol_sha256": "proto-test",
        }
        for sid, ver, role, label in rules
    ]
    return {
        "batch_id": batch_id,
        "started_day": started_day,
        "is_legacy_key_format": is_legacy,
        "rules": rule_specs,
        "codes": list(codes),
        "seed_cash": seed_cash,
        "min_days": min_days,
    }


def _verify_batch_with_original_pf(db: sqlite3.Connection, batch_id: str) -> dict[str, object]:
    """Run original paper_forward.py manifest, plan, and settlement hard verifiers across all days."""
    batch = pf._load_active_batch(db, batch_id)
    assert batch is not None, f"batch not found: {batch_id}"
    latest = pf._find_latest_complete_day(db, batch)
    protocols = {rule.strategy_id: rule.protocol_sha256 for rule in batch.rules}
    prefix = f"{batch.batch_id}:"
    if batch.is_legacy_key_format:
        cand_days = [
            str(r[0])
            for r in db.execute(
                "SELECT DISTINCT target_day FROM forward_settlements WHERE settle_key GLOB ? AND target_day > ? ORDER BY target_day ASC",
                (pf.LEGACY_KEY_GLOB, batch.started_day),
            ).fetchall()
        ]
    else:
        cand_days = [
            str(r[0])
            for r in db.execute(
                "SELECT DISTINCT target_day FROM forward_settlements WHERE instr(settle_key, ?) = 1 AND target_day > ? ORDER BY target_day ASC",
                (prefix, batch.started_day),
            ).fetchall()
        ]
    plan_issues = 0
    settle_issues = 0
    prev = batch.started_day
    for day in cand_days:
        expected = batch.expected_keys_for_day(day)
        _, _, _, pi = pf._inspect_day_plans(db, batch, day, prev, expected, protocols)
        _, _, si = pf._inspect_existing_settlements(db, batch, day, expected, protocols)
        plan_issues += len(pi)
        settle_issues += len(si)
        prev = day
    return {
        "latest_complete_day": latest,
        "days_checked": len(cand_days),
        "plan_issues": plan_issues,
        "settle_issues": settle_issues,
    }


def _seed_batch(
    db: sqlite3.Connection,
    batch_id: str,
    started_day: str,
    settled_days: list[str],
    rules: list[tuple[str, int, str, str]],
    codes: tuple[str, ...] = CODES,
    *,
    is_legacy: bool = False,
    target_equity_fn=None,
    init_pos_fn=None,
    fills_fn=None,
    orders_fn=None,
    skip_cell=None,
    version_override_fn=None,
    cross_fn=None,
    extra_fn=None,
    add_first_plan_only: bool = False,
    create_schema: bool = True,
) -> dict[str, object]:
    """Create a synthetic ledger that strictly passes original paper_forward.py invariants:
    - Real plan_digest computed via pf._recompute_plan_digest
    - signal_day == previous_official_session(target_day)
    - created_at == f"{prev_day}T21:10:00+08:00" (< target_day 09:25 witness cutoff)
    - Strict cash/share/fee/trade_count/active_days/equity conservation
    """
    if create_schema:
        sv._create_empty_ledger_schema(db)
        db.execute(
            "INSERT OR IGNORE INTO forward_runs VALUES(?,?,?,?,?,?,?,?)",
            (
                "run-test",
                f"{started_day}T21:00:00+08:00",
                "proto-test",
                "src-test",
                json.dumps(list(codes)),
                10_000.0,
                120,
                "SIMULATED unit test fixture",
            ),
        )

    b_row = _make_batch_row(batch_id, started_day, rules, codes, is_legacy=is_legacy)
    db.execute(
        "INSERT INTO forward_batches VALUES(?,?,?,?,?,?,?,?)",
        (
            batch_id,
            started_day,
            1 if is_legacy else 0,
            json.dumps(b_row["rules"], ensure_ascii=False),
            json.dumps(list(codes), ensure_ascii=False),
            10_000.0,
            120,
            f"{started_day}T21:10:00+08:00",
        ),
    )

    def _key(day: str, sid: str, ver: int, code: str) -> str:
        return f"{day}:{sid}:{code}" if is_legacy else f"{batch_id}:{day}:{sid}:v{ver}:{code}"

    # Per-(sid, code) running conserved state
    slot_state: dict[tuple[str, str], dict[str, float | int]] = {}
    all_days = [started_day] + settled_days
    for d_idx, day in enumerate(all_days):
        for sid, ver, role, _label in rules:
            for code in codes:
                if d_idx == 0:
                    init_cash, init_shares, init_close = (
                        init_pos_fn(sid, code) if init_pos_fn else (10_000.0, 0, 1.0)
                    )
                    slot_state[(sid, code)] = {
                        "cash": float(init_cash),
                        "shares": int(init_shares),
                        "close": float(init_close),
                        "trade_count": 0,
                        "total_fees": 0.0,
                    }

                if skip_cell and skip_cell(sid, code, d_idx, day):
                    continue

                row_ver = version_override_fn(sid, code, d_idx, day, ver) if version_override_fn else ver
                st = slot_state[(sid, code)]
                prev_close = float(st["close"])

                if d_idx == 0:
                    fills: list[dict[str, object]] = []
                    fee = 0.0
                    bar_c = prev_close
                else:
                    fills = list(fills_fn(sid, code, d_idx, day, prev_close)) if fills_fn else []
                    new_cash = float(st["cash"])
                    new_shares = int(st["shares"])
                    fee = 0.0
                    for f in fills:
                        qty = int(f["shares"])
                        price = float(f["price"])
                        ff = float(f["fee"])
                        if f["side"] == "buy":
                            new_cash -= qty * price + ff
                            new_shares += qty
                        else:
                            new_cash += qty * price - ff
                            new_shares -= qty
                        fee += ff
                    fee = round(fee, 2)
                    st["cash"] = round(new_cash, 6)
                    st["shares"] = new_shares
                    st["trade_count"] = int(st["trade_count"]) + len(fills)
                    st["total_fees"] = round(float(st["total_fees"]) + fee, 2)

                    if target_equity_fn is not None and new_shares > 0:
                        tgt_eq = float(target_equity_fn(sid, code, d_idx, day))
                        bar_c = round((tgt_eq - float(st["cash"])) / new_shares, 6)
                    else:
                        bar_c = prev_close
                    st["close"] = bar_c

                cash_now = float(st["cash"])
                shares_now = int(st["shares"])
                eq_now = round(cash_now + shares_now * bar_c, 2)
                cd, cu = cross_fn(sid, code, d_idx, day) if cross_fn else (0, 0)
                extra = {
                    "core_cost_yuan": 0.0,
                    "core_buy_day": "",
                    "core_peak": 0.0,
                    "tactical_tranches": [],
                    "used_tiers": [],
                    "positive_wins": [],
                }
                if extra_fn:
                    extra.update(extra_fn(sid, code, d_idx, day))
                sk = _key(day, sid, ver, code)

                db.execute(
                    "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        sk, day, sid, row_ver, role, code, cash_now, shares_now, eq_now,
                        d_idx, d_idx if shares_now > 0 else 0, max(10_000.0, eq_now), 0.0,
                        1, cd, cu, int(st["trade_count"]), float(st["total_fees"]),
                        json.dumps(extra, ensure_ascii=False),
                        f"{day}T21:10:00+08:00",
                    ),
                )
                if d_idx > 0:
                    prev_day = all_days[d_idx - 1]
                    orders = list(orders_fn(sid, code, d_idx, day, prev_close)) if orders_fn else []
                    orders_json = json.dumps(orders, ensure_ascii=False, sort_keys=True)
                    digest = pf._recompute_plan_digest(prev_day, day, sid, code, prev_close, orders_json)
                    fill_prices = [float(f["price"]) for f in fills]
                    b_open = fill_prices[0] if fill_prices else bar_c
                    b_hi = round(max([b_open, bar_c, *fill_prices]) * 1.01, 6)
                    b_lo = round(min([b_open, bar_c, *fill_prices]) * 0.99, 6)
                    db.execute(
                        "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, prev_day, day, sid, row_ver, code, "proto-test",
                            b_open, b_hi, b_lo, bar_c, 5e9,
                            json.dumps(fills, ensure_ascii=False), len(fills), fee, eq_now, 0.0, "",
                            f"{day}T21:10:00+08:00",
                        ),
                    )
                    db.execute(
                        "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            sk, prev_day, day, sid, row_ver, code, "proto-test",
                            prev_close, prev_close, prev_close, 0.02, 0, "ok", 1,
                            orders_json, "模拟计划", digest,
                            f"{prev_day}T21:10:00+08:00",
                        ),
                    )

    if add_first_plan_only and not settled_days:
        d1 = _sessions_after(started_day, 1)[0]
        for sid, ver, _role, _label in rules:
            for code in codes:
                pk = _key(d1, sid, ver, code)
                orders_json = json.dumps([], ensure_ascii=False, sort_keys=True)
                digest = pf._recompute_plan_digest(started_day, d1, sid, code, 1.0, orders_json)
                db.execute(
                    "INSERT INTO forward_plans VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        pk, started_day, d1, sid, ver, code, "proto-test",
                        1.0, 1.0, 1.0, 0.02, 0, "ok", 1,
                        orders_json, "首日计划", digest, f"{started_day}T21:10:00+08:00",
                    ),
                )
    return b_row


def _make_bench_series(settled_days: list[str], *, baseline_day: str = BASELINE, start_val: float = 1000.0, warmup: int = 25) -> dict[str, float]:
    pre = _sessions_before_inclusive(baseline_day, warmup)
    out: dict[str, float] = {}
    for idx, d in enumerate(pre):
        out[d] = round(start_val * (1.0 + 0.001 * (idx - (len(pre) - 1))), 4)
    val = out[baseline_day]
    for i, d in enumerate(settled_days, start=1):
        val = val * (1.0 + (0.002 if i % 3 else -0.0015))
        out[d] = round(val, 4)
    return out


class StrategyValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = pathlib.Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _build_140d_sim_inputs(self) -> tuple[pathlib.Path, pathlib.Path, list[str]]:
        ledger = self.tmp / "sim_pf.sqlite"
        bench = self.tmp / "sim_H00300.json"
        sv.build_simulated_ledger(ledger, bench, days=140, seed=20261228, batch_id=BATCH_ID, include_legacy_track=True)
        sim_days = _sessions_after(BASELINE, 140)
        return ledger, bench, sim_days

    # ------------------------------------------------------------------
    # 1. Milestone boundaries, day 0, day 5, day 60, day 120, full-year
    # ------------------------------------------------------------------
    def test_01_milestone_plan_boundaries_and_full_year_calendar(self) -> None:
        fy = sv.compute_full_year_milestone(FIRST_DAY)
        self.assertTrue(fy["calendar_covered"])
        self.assertEqual(fy["calendar_anniversary_day"], "2027-12-28")
        self.assertIsInstance(fy["trading_days"], int)
        self.assertNotEqual(fy["trading_days"], 240)
        self.assertGreater(int(fy["trading_days"]), 240)

        # Uncovered anniversary year (2028) must NOT guess 240
        fy_2028 = sv.compute_full_year_milestone("2027-01-04")
        self.assertFalse(fy_2028["calendar_covered"])
        self.assertIsNone(fy_2028["trading_days"])

        expected_table = [
            (0,   0, 20,  20, 60,  60,  False, False, False),
            (5,   0, 20,  15, 60,  55,  True,  False, False),
            (19,  0, 20,   1, 60,  41,  True,  False, False),
            (20,  1, 40,  20, 60,  40,  True,  False, False),
            (21,  1, 40,  19, 60,  39,  True,  False, False),
            (39,  1, 40,   1, 60,  21,  True,  False, False),
            (40,  2, 60,  20, 60,  20,  True,  False, False),
            (59,  2, 60,   1, 60,   1,  True,  False, False),
            (60,  3, 80,  20, 120, 60,  True,  True,  False),
            (61,  3, 80,  19, 120, 59,  True,  True,  False),
            (119, 5, 120,  1, 120,  1,  True,  True,  False),
            (120, 6, 140, 20, fy["trading_days"], int(fy["trading_days"]) - 120, True, True, True),
            (121, 6, 140, 19, fy["trading_days"], int(fy["trading_days"]) - 121, True, True, True),
            (140, 7, 160, 20, fy["trading_days"], int(fy["trading_days"]) - 140, True, True, True),
        ]
        for d, due_cnt, nr_day, nr_rem, rev_day, rev_rem, eng_ok, r60_ok, r120_ok in expected_table:
            with self.subTest(days=d):
                due_list = list(range(20, d + 1, 20))
                mp = sv.compute_milestone_plan(
                    d,
                    full_year_info=fy,
                    generated_milestones=due_list,
                    benchmark_available=True,
                    plan_ready_first_day=(d == 0),
                )
                self.assertEqual(len(mp["due_report_milestones"]), due_cnt)
                self.assertEqual(mp["generated_report_count"], due_cnt)
                self.assertEqual(mp["pending_report_milestones"], [])
                self.assertEqual(mp["next_report"]["day"], nr_day)
                self.assertEqual(mp["next_report"]["remaining_days"], nr_rem)
                self.assertEqual(mp["next_review"]["day"], rev_day)
                self.assertEqual(mp["next_review"]["remaining_days"], rev_rem)
                self.assertEqual(mp["engineering_check"]["reached"], eng_ok)
                self.assertFalse(mp["engineering_check"]["has_periodic_report"])
                self.assertEqual(mp["formal_review_60"]["reached"], r60_ok)
                self.assertFalse(mp["formal_review_60"]["auto_pass"])
                self.assertEqual(mp["stability_review_120"]["reached"], r120_ok)
                self.assertFalse(mp["stability_review_120"]["auto_pass"])
                self.assertTrue(mp["observation_board"])
                if d == 0:
                    self.assertIn("等待首日结算", mp["prompt"])

    def test_02_end_to_end_milestone_reports_day0_day5_day60_day120_day140(self) -> None:
        # Day 0: plans ready & valid digest -> waiting_first_settlement, no blockers, no fake returns
        ledger0 = self.tmp / "day0.sqlite"
        with closing(sqlite3.connect(ledger0)) as db, db:
            _seed_batch(db, BATCH_ID, BASELINE, [], TARGET_RULES, add_first_plan_only=True)
        out0 = self.tmp / "out_day0"
        res0 = sv.run_validation(ledger0, out0, batch_id=BATCH_ID, as_of_day=BASELINE, benchmark_closes={})
        p0 = res0["progress"]
        self.assertEqual(p0["status"], "waiting_first_settlement")
        self.assertEqual(p0["verified_common_days"], 0)
        self.assertTrue(p0["plan_ready_first_day"])
        self.assertEqual(p0["blockers"], [])
        self.assertEqual(res0["index"]["report_count"], 0)
        self.assertTrue(all(s["net_return_pct"] is None for s in p0["strategies"]))

        # Full 140-day simulator ledger evaluated at key boundary checkpoints
        ledger, bench, sim_days = self._build_140d_sim_inputs()
        out_seq = self.tmp / "out_seq"
        expected_counts = {
            5: 0, 19: 0, 20: 1, 21: 1, 39: 1, 40: 2, 59: 2, 60: 3, 61: 3, 119: 5, 120: 6, 121: 6, 140: 7
        }
        for d_cnt, exp_reports in expected_counts.items():
            res = sv.run_validation(
                ledger, out_seq, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[d_cnt - 1]
            )
            self.assertEqual(res["progress"]["status"], "active", res["progress"]["blockers"])
            self.assertEqual(res["progress"]["verified_common_days"], d_cnt)
            self.assertEqual(res["index"]["report_count"], exp_reports)
            if d_cnt == 5:
                self.assertTrue(res["progress"]["milestones"]["engineering_check"]["reached"])
                self.assertEqual(res["written_reports"], [])
                self.assertFalse((out_seq / "reports" / "m005.json").exists())

        m060 = json.loads((out_seq / "reports" / "m060.json").read_text(encoding="utf-8"))
        self.assertFalse(m060["auto_pass"])
        self.assertEqual(m060["review_status"], "pending_human_review")
        self.assertEqual(m060["special_review"]["kind"], "formal_review_60")
        self.assertTrue(m060["special_review"]["human_review_required"])
        self.assertFalse(m060["special_review"]["auto_pass"])
        self.assertIn("首次正式评审", (out_seq / "reports" / "m060.md").read_text(encoding="utf-8"))

        m120 = json.loads((out_seq / "reports" / "m120.json").read_text(encoding="utf-8"))
        self.assertFalse(m120["auto_pass"])
        self.assertEqual(m120["review_status"], "pending_human_review")
        self.assertEqual(m120["special_review"]["kind"], "stability_review_120")
        self.assertFalse(m120["special_review"]["auto_pass"])
        stages = [r["milestone_day"] for r in m120["special_review"]["stage_comparison"]]
        self.assertEqual(stages, [20, 40, 60, 80, 100, 120])
        self.assertIn("稳定性评审", (out_seq / "reports" / "m120.md").read_text(encoding="utf-8"))

        p140 = json.loads((out_seq / "progress.json").read_text(encoding="utf-8"))
        self.assertEqual(p140["milestones"]["full_year"]["trading_days"], sv.compute_full_year_milestone(FIRST_DAY)["trading_days"])
        self.assertNotEqual(p140["milestones"]["full_year"]["trading_days"], 240)

    # ------------------------------------------------------------------
    # 2. Catch-up, idempotency, interrupted write recovery, revisions, append stability
    # ------------------------------------------------------------------
    def test_03_catchup_idempotency_recovery_revision_and_append_stability(self) -> None:
        ledger, bench, sim_days = self._build_140d_sim_inputs()
        out = self.tmp / "out_ops"

        # Step A: day 19 -> 0 reports
        r19 = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[18])
        self.assertEqual(r19["index"]["report_count"], 0)

        # Step B: catch-up jump 19 -> 61 -> produces all 3 reports [20, 40, 60]
        r61 = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[60], generated_at="2027-03-30T21:10:00+08:00")
        self.assertEqual(r61["written_reports"], [20, 40, 60])
        self.assertEqual(r61["index"]["report_count"], 3)
        self.assertEqual(json.loads((out / "reports" / "m020.json").read_text(encoding="utf-8"))["cutoff_day"], sim_days[19])
        self.assertEqual(json.loads((out / "reports" / "m040.json").read_text(encoding="utf-8"))["cutoff_day"], sim_days[39])
        self.assertEqual(json.loads((out / "reports" / "m060.json").read_text(encoding="utf-8"))["cutoff_day"], sim_days[59])

        tracked = [
            out / "progress.json",
            out / "reports" / "index.json",
            out / "reports" / "m020.json",
            out / "reports" / "m020.md",
            out / "reports" / "m040.json",
            out / "reports" / "m040.md",
            out / "reports" / "m060.json",
            out / "reports" / "m060.md",
        ]
        mtimes_before = {p: p.stat().st_mtime_ns for p in tracked}
        hashes_before = {p: _sha256_file(p) for p in tracked}

        # Step C: idempotent rerun -> ZERO rewrites, identical mtime & SHA-256
        r61_again = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[60], generated_at="2027-03-30T22:00:00+08:00")
        self.assertEqual(r61_again["written_reports"], [])
        self.assertEqual(r61_again["skipped_reports"], [20, 40, 60])
        self.assertEqual(r61_again["revised_reports"], [])
        for p in tracked:
            self.assertEqual(p.stat().st_mtime_ns, mtimes_before[p], f"unexpected rewrite: {p.name}")
            self.assertEqual(_sha256_file(p), hashes_before[p], f"unexpected hash drift: {p.name}")

        # Step D: adding day 62+ (jump to day 85) MUST NOT rewrite m020, m040, m060
        r85 = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[84], generated_at="2027-05-10T21:10:00+08:00")
        self.assertEqual(r85["written_reports"], [80])
        self.assertEqual(r85["skipped_reports"], [20, 40, 60])
        for m in (20, 40, 60):
            for ext in ("json", "md"):
                p = out / "reports" / f"m{m:03d}.{ext}"
                self.assertEqual(p.stat().st_mtime_ns, mtimes_before[p])
                self.assertEqual(_sha256_file(p), hashes_before[p])

        # Step E: interrupted write recovery (corrupt m040.json + leftover temp file + missing index.json + missing m060.md)
        (out / "reports" / "m040.json").write_text("{partial", encoding="utf-8")
        (out / "reports" / "m040.json.tmp").write_text("leftover temp", encoding="utf-8")
        (out / "reports" / "index.json").unlink()
        (out / "reports" / "m060.md").unlink()
        r_rec = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[84], generated_at="2027-05-10T21:20:00+08:00")
        self.assertEqual(r_rec["written_reports"], [40, 60])
        self.assertEqual(r_rec["skipped_reports"], [20, 80])
        self.assertEqual(r_rec["index"]["report_count"], 4)
        self.assertTrue((out / "reports" / "m060.md").is_file())
        self.assertEqual(json.loads((out / "reports" / "m040.json").read_text(encoding="utf-8"))["milestone_day"], 40)

        # Step F: valid historical input revision (update H00300 close on day 10 -> changes excess/regime, keeps ledger valid)
        old_m020_sha = _sha256_file(out / "reports" / "m020.json")
        old_m020_source = json.loads((out / "reports" / "m020.json").read_text(encoding="utf-8"))["source_sha256"]
        rev_closes, _src, _sha = sv.load_benchmark_cache_readonly(bench)
        rev_closes[sim_days[19]] = round(rev_closes[sim_days[19]] * 1.05, 4)
        r_rev = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_closes=rev_closes, as_of_day=sim_days[84], generated_at="2027-05-11T09:00:00+08:00")
        self.assertIn(20, r_rev["revised_reports"])
        self.assertEqual(r_rev["progress"]["status"], "active")
        m020_new = json.loads((out / "reports" / "m020.json").read_text(encoding="utf-8"))
        self.assertNotEqual(m020_new["source_sha256"], old_m020_source)
        self.assertEqual(len(m020_new["revision_history"]), 1)
        rev_entry = m020_new["revision_history"][0]
        self.assertEqual(rev_entry["reason"], "historical_input_revision")
        self.assertEqual(rev_entry["previous_source_sha256"], old_m020_source)
        archived_json = out / rev_entry["previous_json"]
        self.assertTrue(archived_json.is_file())
        self.assertEqual(_sha256_file(archived_json), old_m020_sha)
        self.assertTrue((out / rev_entry["previous_md"]).is_file())

    # ------------------------------------------------------------------
    # 3. Cutoff isolation & future-data leakage test
    # ------------------------------------------------------------------
    def test_04_cutoff_isolation_and_future_perturbation_zero_leakage(self) -> None:
        ledger, bench, sim_days = self._build_140d_sim_inputs()
        day20 = sim_days[19]
        day61 = sim_days[60]

        out_20 = self.tmp / "out_standalone_20"
        out_61 = self.tmp / "out_backfill_61"
        sv.run_validation(ledger, out_20, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=day20, generated_at="2027-01-25T21:10:00+08:00")
        sv.run_validation(ledger, out_61, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=day61, generated_at="2027-03-30T21:10:00+08:00")

        m20_a = json.loads((out_20 / "reports" / "m020.json").read_text(encoding="utf-8"))
        m20_b = json.loads((out_61 / "reports" / "m020.json").read_text(encoding="utf-8"))
        self.assertEqual(m20_a["source_sha256"], m20_b["source_sha256"])
        self.assertEqual(m20_a["period_window"], m20_b["period_window"])
        self.assertEqual(m20_a["cumulative_window"], m20_b["cumulative_window"])
        self.assertEqual(m20_a["cutoff_day"], day20)
        self.assertEqual(m20_b["cutoff_day"], day20)
        self.assertNotEqual(m20_a["generated_at"], m20_b["generated_at"])

        # Validly perturb day 21+ bar_close/equity AND corresponding next-day plan signal_close/digest,
        # plus drastically perturb day 21+ H00300 benchmark closes (so day 61 remains active, NOT blocked!)
        pert_ledger = self.tmp / "sim_pf_perturbed.sqlite"
        shutil.copy2(ledger, pert_ledger)
        with closing(sqlite3.connect(pert_ledger)) as db, db:
            # Perturb bar_close on day 21+ for all rows consistently (mark-to-market x 2.0, keeping cash/shares conserved)
            for row in db.execute(
                "SELECT state_key, as_of_day, strategy_id, code, cash, core_shares, extra_json FROM forward_states WHERE as_of_day > ? AND instr(state_key, ?)=1",
                (day20, f"{BATCH_ID}:"),
            ).fetchall():
                sk, d_s, _sid, _code, cash, csh, extra_j = row
                srow = db.execute("SELECT bar_open, bar_high, bar_low, bar_close FROM forward_settlements WHERE settle_key=?", (sk,)).fetchone()
                if srow is None:
                    continue
                new_bc = round(float(srow[3]) * 2.0, 6)
                extra = json.loads(extra_j) if extra_j else {}
                tac_sh = sum(int(t["shares"]) for t in extra.get("tactical_tranches", []))
                new_eq = round(float(cash) + (int(csh) + tac_sh) * new_bc, 2)
                new_hi = round(max(float(srow[0]), float(srow[1]), new_bc), 6)
                new_lo = round(min(float(srow[0]), float(srow[2]), new_bc), 6)
                db.execute("UPDATE forward_states SET equity=? WHERE state_key=?", (new_eq, sk))
                db.execute(
                    "UPDATE forward_settlements SET bar_high=?, bar_low=?, bar_close=?, end_equity=? WHERE settle_key=?",
                    (new_hi, new_lo, new_bc, new_eq, sk),
                )
            # Recompute plan_digest & signal_close for plans whose signal_day > day20
            for row in db.execute(
                "SELECT plan_key, signal_day, target_day, strategy_id, code, orders_json FROM forward_plans WHERE signal_day > ? AND instr(plan_key, ?)=1",
                (day20, f"{BATCH_ID}:"),
            ).fetchall():
                pk, sig_d, tgt_d, sid, code, oj = row
                prev_close = db.execute(
                    "SELECT bar_close FROM forward_settlements WHERE target_day=? AND strategy_id=? AND code=? AND instr(settle_key, ?)=1",
                    (sig_d, sid, code, f"{BATCH_ID}:"),
                ).fetchone()[0]
                new_dig = pf._recompute_plan_digest(sig_d, tgt_d, sid, code, float(prev_close), oj)
                db.execute("UPDATE forward_plans SET signal_close=?, plan_digest=? WHERE plan_key=?", (float(prev_close), new_dig, pk))

        pert_closes, _src, _sha = sv.load_benchmark_cache_readonly(bench)
        for d in list(pert_closes):
            if d > day20:
                pert_closes[d] = round(pert_closes[d] * (5.0 if int(d[-2:]) % 2 else 0.15), 4)

        out_pert = self.tmp / "out_perturbed_61"
        r_pert = sv.run_validation(pert_ledger, out_pert, batch_id=BATCH_ID, benchmark_closes=pert_closes, as_of_day=day61, generated_at="2027-03-30T21:10:00+08:00")
        self.assertEqual(r_pert["progress"]["status"], "active", r_pert["progress"]["blockers"])
        m20_pert = json.loads((out_pert / "reports" / "m020.json").read_text(encoding="utf-8"))

        def _core(rep: dict[str, object]) -> str:
            cleaned = {k: v for k, v in rep.items() if k not in ("generated_at", "source_files")}
            cleaned["benchmark"] = {k: v for k, v in rep["benchmark"].items() if k != "source"}  # type: ignore[union-attr]
            return json.dumps(cleaned, ensure_ascii=False, sort_keys=True)

        m20_a_cmp = dict(m20_a)
        m20_a_cmp["period_window"] = {k: v for k, v in m20_a["period_window"].items() if k != "benchmark_source"}
        m20_a_cmp["cumulative_window"] = {k: v for k, v in m20_a["cumulative_window"].items() if k != "benchmark_source"}
        m20_p_cmp = dict(m20_pert)
        m20_p_cmp["period_window"] = {k: v for k, v in m20_pert["period_window"].items() if k != "benchmark_source"}
        m20_p_cmp["cumulative_window"] = {k: v for k, v in m20_pert["cumulative_window"].items() if k != "benchmark_source"}

        self.assertEqual(m20_a["source_sha256"], m20_pert["source_sha256"])
        self.assertEqual(_core(m20_a_cmp), _core(m20_p_cmp))
        # Meanwhile m040 MUST reflect the perturbation
        m40_b = json.loads((out_61 / "reports" / "m040.json").read_text(encoding="utf-8"))
        m40_p = json.loads((out_pert / "reports" / "m040.json").read_text(encoding="utf-8"))
        self.assertNotEqual(m40_b["source_sha256"], m40_p["source_sha256"])

        orig_closes, _s, _h = sv.load_benchmark_cache_readonly(bench)
        self.assertEqual(
            sv.classify_market_regimes(sim_days[:20], orig_closes),
            sv.classify_market_regimes(sim_days[:20], pert_closes),
        )

    # ------------------------------------------------------------------
    # 4. Integrity & counting edge cases
    # ------------------------------------------------------------------
    def test_05_dual_batch_holidays_zero_trade_and_prefix_collision(self) -> None:
        settled = _sessions_after(BASELINE, 35)
        self.assertNotIn("2027-01-01", settled)
        self.assertNotIn("2027-02-08", settled)
        bench_closes = _make_bench_series(settled)

        ledger = self.tmp / "edge_counts.sqlite"
        with closing(sqlite3.connect(ledger)) as db, db:
            # 25-slot target batch: ZERO trades across all 35 settled days -> MUST STILL COUNT ALL 35!
            _seed_batch(db, BATCH_ID, BASELINE, settled, TARGET_RULES, is_legacy=False, create_schema=True)
            # Legacy 15-slot batch: only 10 settled days -> isolated!
            _seed_batch(db, "pf-legacy", BASELINE, settled[:10], LEGACY_RULES, is_legacy=True, create_schema=False)
            # Prefix-collision batch `cmp-20261228-extra` -> isolated!
            _seed_batch(db, f"{BATCH_ID}-extra", BASELINE, settled[:5], TARGET_RULES, is_legacy=False, create_schema=False)

            # Inject fake rows on 2027-01-01 (New Year) and 2027-02-08 (Spring Festival)
            for hol in ("2027-01-01", "2027-02-08"):
                for sid, ver, role, _lbl in TARGET_RULES:
                    for code in CODES:
                        sk = f"{BATCH_ID}:{hol}:{sid}:v{ver}:{code}"
                        db.execute(
                            "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (sk, hol, sid, ver, role, code, 10000.0, 0, 10000.0, 99, 0, 10000.0, 0.0, 1, 0, 0, 0, 0.0, "{}", f"{hol}T21:10:00+08:00"),
                        )
                        db.execute(
                            "INSERT INTO forward_settlements VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (sk, BASELINE, hol, sid, ver, code, "proto-test", 1.0, 1.0, 1.0, 1.0, 5e9, "[]", 0, 0.0, 10000.0, 0.0, "", f"{hol}T21:10:00+08:00"),
                        )

        out = self.tmp / "out_edge"
        res = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_closes=bench_closes, as_of_day=settled[-1])
        p = res["progress"]
        self.assertEqual(p["status"], "active", p["blockers"])
        self.assertEqual(p["verified_common_days"], 35)
        self.assertEqual(p["expected_slots_per_day"], 25)
        self.assertEqual(p["fill_count_total"], 0)
        self.assertEqual(p["plan_rows_total"], 35 * 25)
        self.assertIsNotNone(p["legacy_track"])
        self.assertEqual(p["legacy_track"]["expected_slots_per_day"], 15)
        self.assertEqual(p["legacy_track"]["verified_common_days"], 10)
        self.assertEqual(res["index"]["report_count"], 1)

    def test_06_missing_day_missing_slot_duplicate_key_and_version_mismatch(self) -> None:
        settled = _sessions_after(BASELINE, 5)
        bench_closes = _make_bench_series(settled)

        # Case A: Missing full day (day 3)
        l_day = self.tmp / "miss_day.sqlite"
        with closing(sqlite3.connect(l_day)) as db, db:
            _seed_batch(db, BATCH_ID, BASELINE, settled, TARGET_RULES, skip_cell=lambda sid, code, d_idx, day: d_idx == 3)
        r_day = sv.run_validation(l_day, self.tmp / "o_miss_day", batch_id=BATCH_ID, benchmark_closes=bench_closes, as_of_day=settled[-1])
        self.assertEqual(r_day["progress"]["status"], "blocked")
        self.assertEqual(r_day["progress"]["verified_common_days"], 2)
        self.assertEqual(r_day["progress"]["last_trusted_day"], settled[1])
        self.assertTrue(any(b["code"] == "missing_day" for b in r_day["progress"]["blockers"]))

        # Case B: Missing single slot (day 3, Q004, 588170)
        l_slot = self.tmp / "miss_slot.sqlite"
        with closing(sqlite3.connect(l_slot)) as db, db:
            _seed_batch(
                db, BATCH_ID, BASELINE, settled, TARGET_RULES,
                skip_cell=lambda sid, code, d_idx, day: d_idx == 3 and sid == "Q004_LEFT_D_BATCH" and code == "588170",
            )
        r_slot = sv.run_validation(l_slot, self.tmp / "o_miss_slot", batch_id=BATCH_ID, benchmark_closes=bench_closes, as_of_day=settled[-1])
        self.assertEqual(r_slot["progress"]["status"], "blocked")
        self.assertEqual(r_slot["progress"]["verified_common_days"], 2)
        self.assertEqual(r_slot["progress"]["last_trusted_day"], settled[1])
        slot_blocker = next(b for b in r_slot["progress"]["blockers"] if b["code"] == "missing_slot")
        self.assertTrue(any("588170" in k and "Q004_LEFT_D_BATCH" in k for k in slot_blocker["keys"]))

        # Case C: Duplicate logical key on day 3
        l_dup = self.tmp / "dup_key.sqlite"
        with closing(sqlite3.connect(l_dup)) as db, db:
            _seed_batch(db, BATCH_ID, BASELINE, settled, TARGET_RULES)
            d3 = settled[2]
            db.execute(
                "INSERT INTO forward_states VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    f"{BATCH_ID}:{d3}:Q003_NAIVE_MA40_CAP:v3:510300:DUP",
                    d3, "Q003_NAIVE_MA40_CAP", 3, "primary_paper_forward", "510300",
                    10000.0, 0, 10000.0, 3, 0, 10000.0, 0.0, 1, 0, 0, 0, 0.0, "{}",
                    f"{d3}T21:15:00+08:00",
                ),
            )
        r_dup = sv.run_validation(l_dup, self.tmp / "o_dup", batch_id=BATCH_ID, benchmark_closes=bench_closes, as_of_day=settled[-1])
        self.assertEqual(r_dup["progress"]["status"], "blocked")
        self.assertEqual(r_dup["progress"]["verified_common_days"], 2)
        self.assertTrue(any(b["code"] == "duplicate_key" for b in r_dup["progress"]["blockers"]))

        # Case D: Version mismatch on day 3
        l_ver = self.tmp / "ver_mix.sqlite"
        with closing(sqlite3.connect(l_ver)) as db, db:
            _seed_batch(
                db, BATCH_ID, BASELINE, settled, TARGET_RULES,
                version_override_fn=lambda sid, code, d_idx, day, ver: (ver + 1 if d_idx == 3 and sid == "Q005_MOMENTUM_ROTATION" else ver),
            )
        r_ver = sv.run_validation(l_ver, self.tmp / "o_ver", batch_id=BATCH_ID, benchmark_closes=bench_closes, as_of_day=settled[-1])
        self.assertEqual(r_ver["progress"]["status"], "blocked")
        self.assertEqual(r_ver["progress"]["verified_common_days"], 2)
        self.assertTrue(any(b["code"] == "version_mismatch" for b in r_ver["progress"]["blockers"]))

    def test_07_benchmark_missing_freeze_and_recovery_backfill_no_proxy(self) -> None:
        settled = _sessions_after(BASELINE, 25)
        full_bench = _make_bench_series(settled)
        ledger = self.tmp / "bench_gap.sqlite"
        with closing(sqlite3.connect(ledger)) as db, db:
            _seed_batch(db, BATCH_ID, BASELINE, settled, TARGET_RULES)

        out = self.tmp / "out_bench_gap"
        r_miss = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_closes={}, as_of_day=settled[-1], generated_at="2027-02-05T21:00:00+08:00")
        p_miss = r_miss["progress"]
        self.assertEqual(p_miss["verified_common_days"], 25)
        self.assertEqual(p_miss["status"], "frozen_benchmark")
        self.assertFalse(p_miss["benchmark_available"])
        self.assertEqual(p_miss["benchmark_source"], "")
        self.assertTrue(all(s["excess_pp"] is None for s in p_miss["strategies"]))
        self.assertEqual(p_miss["regime_coverage"]["counts"]["insufficient_data"], 25)
        self.assertIn(sv.INSUFFICIENT_DATA, p_miss["regime_coverage"]["uncovered_regimes"])

        m20_miss = json.loads((out / "reports" / "m020.json").read_text(encoding="utf-8"))
        self.assertEqual(m20_miss["status"], "report_pending")
        self.assertFalse(m20_miss["benchmark_available"])
        self.assertIsNone(m20_miss["benchmark"]["cumulative_return_pct"])
        self.assertFalse(m20_miss["benchmark"]["proxy_substitution_allowed"])
        self.assertTrue(all(s["excess_pp"] is None for s in m20_miss["cumulative_window"]["strategies"]))

        r_ok = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_closes=full_bench, as_of_day=settled[-1], generated_at="2027-02-06T09:00:00+08:00")
        self.assertEqual(r_ok["progress"]["status"], "active")
        self.assertTrue(r_ok["progress"]["benchmark_available"])
        self.assertEqual(r_ok["revised_reports"], [20])
        m20_ok = json.loads((out / "reports" / "m020.json").read_text(encoding="utf-8"))
        self.assertEqual(m20_ok["status"], "settled")
        self.assertTrue(m20_ok["benchmark_available"])
        self.assertTrue(all(s["excess_pp"] is not None for s in m20_ok["cumulative_window"]["strategies"]))
        self.assertEqual(len(m20_ok["revision_history"]), 1)
        self.assertEqual(m20_ok["revision_history"][0]["reason"], "benchmark_backfill")
        self.assertTrue((out / m20_ok["revision_history"][0]["previous_json"]).is_file())

    def test_08_event_grouping_collapses_same_day_and_preserves_details_and_insufficient_data(self) -> None:
        settled = _sessions_after(BASELINE, 3)
        bench = _make_bench_series(settled, warmup=21)
        bench[settled[0]] = round(bench[BASELINE] * 0.975, 4)

        plan_rows = [
            {"target_day": settled[1], "signal_day": settled[0], "code": "510300", "orders_json": json.dumps([{"action": "open_buy"}]), "summary": "buy 510300"},
            {"target_day": settled[1], "signal_day": settled[0], "code": "512480", "orders_json": json.dumps([{"action": "limit_buy"}]), "summary": "buy 512480"},
            {"target_day": settled[1], "signal_day": settled[0], "code": "588170", "orders_json": json.dumps([{"action": "open_sell"}]), "summary": "sell 588170"},
            {"target_day": settled[0], "signal_day": BASELINE, "code": "515980", "orders_json": json.dumps([{"action": "open_buy"}]), "summary": "buy 515980"},
            {"target_day": settled[0], "signal_day": BASELINE, "code": "562500", "orders_json": json.dumps([{"action": "open_buy"}]), "summary": "buy 562500"},
        ]
        settle_map = {
            (settled[1], "510300"): {"fill_count": 1},
            (settled[1], "512480"): {"fill_count": 0},
            (settled[1], "588170"): {"fill_count": 1},
            (settled[0], "515980"): {"fill_count": 1},
            (settled[0], "562500"): {"fill_count": 1},
        }
        res = sv.group_signal_events("Q001_TREND_CAP_SHIELD", plan_rows, settle_map, bench)
        self.assertEqual(res["signal_events_raw"], 5)
        self.assertEqual(res["signal_event_groups"], 2)
        self.assertEqual(res["correlated_group_count"], 2)
        self.assertEqual(res["fill_count"], 4)
        self.assertEqual(res["unfilled_count"], 1)

        shock_grp = next(g for g in res["groups"] if g["target_day"] == settled[1])
        self.assertEqual(shock_grp["bucket"], "market_shock")
        self.assertEqual(shock_grp["trigger_type"], "benchmark_shock")
        self.assertEqual(shock_grp["member_count"], 3)
        self.assertEqual(len(shock_grp["members"]), 3)
        self.assertEqual(shock_grp["codes"], ["510300", "512480", "588170"])

        short_bench = {d: 1000.0 + i for i, d in enumerate(settled)}
        reg = sv.classify_market_regimes(settled, short_bench)
        cov = sv.summarize_regime_coverage(settled, reg)
        self.assertEqual(cov["warmed_days"], 0)
        self.assertEqual(cov["counts"]["insufficient_data"], 3)
        self.assertTrue(all(reg[d]["trend_label"] == sv.INSUFFICIENT_DATA and reg[d]["return_20d"] is None for d in settled))

    # ------------------------------------------------------------------
    # 5. Independent hand-calculated arithmetic check + leaderboard cross-check
    # ------------------------------------------------------------------
    def test_09_hand_calculated_period_21_40_and_cumulative_cross_check(self) -> None:
        settled = _sessions_after(BASELINE, 40)
        pre = _sessions_before_inclusive(BASELINE, 25)
        bench: dict[str, float] = {d: 1000.0 for d in pre}
        for i in range(1, 21):
            bench[settled[i - 1]] = round(1000.0 + 1.0 * i, 6)
        for i in range(21, 41):
            bench[settled[i - 1]] = round(1020.0 + (-81.6) * ((i - 20) / 20.0), 6)
        self.assertAlmostEqual(bench[settled[19]], 1020.0, places=6)
        self.assertAlmostEqual(bench[settled[39]], 938.4, places=6)

        # Q003 conserved cashflow + exact portfolio equity curve:
        # d=0: 50,000 | d=20: 52,000 (+4.00%) | d=25: 57,200 (peak) | d=30: 45,760 (-20.00% MDD) | d=40: 49,400
        # Window turnover uses gross traded value divided by the equity at that window's start.
        # Both windows beat their benchmark with a negative return ("仍亏损").
        def _q003_total(d_idx: int) -> float:
            if d_idx == 0:
                return 50_000.0
            if d_idx < 20:
                return 50_000.0 + 100.0 * d_idx
            if d_idx == 20:
                return 52_000.0
            if d_idx <= 25:
                return 52_000.0 + (57_200.0 - 52_000.0) * ((d_idx - 20) / 5.0)
            if d_idx <= 30:
                return 57_200.0 + (45_760.0 - 57_200.0) * ((d_idx - 25) / 5.0)
            return 45_760.0 + (49_400.0 - 45_760.0) * ((d_idx - 30) / 10.0)

        def init_pos_fn(sid: str, code: str) -> tuple[float, int, float]:
            if sid == "Q003_NAIVE_MA40_CAP":
                return 6_000.0, 4_000, 1.0  # eq = 10,000.00, shares stay > 0 across all trades
            return 0.0, 10_000, 1.0  # eq = 10,000.00

        def target_eq_fn(sid: str, code: str, d_idx: int, day: str) -> float:
            if sid == "Q003_NAIVE_MA40_CAP":
                return _q003_total(d_idx) / 5.0
            return 10_000.0 * (1.0 + 0.001 * d_idx)

        def fills_fn(sid: str, code: str, d_idx: int, day: str, prev_close: float) -> list[dict[str, object]]:
            if sid != "Q003_NAIVE_MA40_CAP":
                return []
            if d_idx == 5 and code == "510300":
                return [{"side": "buy", "shares": 1000, "price": 1.00, "fee": 5.00}]
            if d_idx == 25 and code == "510300":
                return [{"side": "sell", "shares": 1000, "price": 2.00, "fee": 10.00}]
            if d_idx == 35 and code == "588170":
                return [{"side": "buy", "shares": 2000, "price": 1.50, "fee": 15.00}]
            return []

        ledger = self.tmp / "hand_calc.sqlite"
        with closing(sqlite3.connect(ledger)) as db, db:
            b_row = _seed_batch(
                db, BATCH_ID, BASELINE, settled, TARGET_RULES,
                init_pos_fn=init_pos_fn, target_equity_fn=target_eq_fn, fills_fn=fills_fn,
            )
            chk = _verify_batch_with_original_pf(db, BATCH_ID)
            self.assertEqual(chk["plan_issues"], 0)
            self.assertEqual(chk["settle_issues"], 0)
            self.assertEqual(chk["latest_complete_day"], settled[39])

        out = self.tmp / "out_hand"
        res = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[39])
        self.assertEqual(res["progress"]["status"], "active", res["progress"]["blockers"])
        m040 = json.loads((out / "reports" / "m040.json").read_text(encoding="utf-8"))

        pw = m040["period_window"]
        cw = m040["cumulative_window"]
        self.assertEqual(pw["base_day"], settled[19])
        self.assertEqual(pw["start_day"], settled[20])
        self.assertEqual(pw["end_day"], settled[39])
        self.assertAlmostEqual(pw["h00300_return_pct"], -8.00, places=2)
        self.assertAlmostEqual(cw["h00300_return_pct"], -6.16, places=2)

        q3_p = next(s for s in pw["strategies"] if s["strategy_id"] == "Q003_NAIVE_MA40_CAP")
        q3_c = next(s for s in cw["strategies"] if s["strategy_id"] == "Q003_NAIVE_MA40_CAP")

        self.assertAlmostEqual(q3_p["base_equity"], 52_000.0, places=1)
        self.assertAlmostEqual(q3_p["end_equity"], 49_400.0, places=1)
        self.assertAlmostEqual(q3_p["net_return_pct"], -5.00, places=2)
        self.assertAlmostEqual(q3_p["excess_pp"], 3.00, places=2)
        self.assertAlmostEqual(q3_p["max_drawdown_pct"], -20.00, places=2)
        self.assertAlmostEqual(q3_p["total_fees"], 25.00, places=2)
        self.assertAlmostEqual(q3_p["turnover_pct"], 9.6, places=1)
        self.assertEqual(q3_p["fill_count"], 2)
        self.assertTrue(q3_p["still_losing"])
        self.assertEqual(q3_p["still_losing_tag"], "仍亏损")

        self.assertAlmostEqual(q3_c["base_equity"], 50_000.0, places=1)
        self.assertAlmostEqual(q3_c["end_equity"], 49_400.0, places=1)
        self.assertAlmostEqual(q3_c["net_return_pct"], -1.20, places=2)
        self.assertAlmostEqual(q3_c["excess_pp"], 4.96, places=2)
        self.assertAlmostEqual(q3_c["max_drawdown_pct"], -20.00, places=2)
        self.assertAlmostEqual(q3_c["total_fees"], 30.00, places=2)
        self.assertAlmostEqual(q3_c["turnover_pct"], 12.0, places=1)
        self.assertEqual(q3_c["fill_count"], 3)
        self.assertTrue(q3_c["still_losing"])
        self.assertEqual(q3_c["still_losing_tag"], "仍亏损")

        with closing(sqlite3.connect(ledger)) as db:
            lb_40 = build_batch_leaderboard(
                db, b_row, due_day=settled[39], latest_complete_day=settled[39],
                csi300_tr_series=bench, csi300_tr_source="test:H00300",
            )
        lb_cum = {r["strategy_id"]: r for r in lb_40["windows"]["since_start"]["rows"]}
        lb_20d = {r["strategy_id"]: r for r in lb_40["windows"]["20d"]["rows"]}
        for s in cw["strategies"]:
            lbr = lb_cum[s["strategy_id"]]
            self.assertAlmostEqual(s["net_return_pct"], lbr["return_pct"], places=6)
            self.assertAlmostEqual(s["excess_pp"], lbr["excess_pct"], places=6)
            self.assertAlmostEqual(s["max_drawdown_pct"], lbr["max_drawdown_pct"], places=6)
            self.assertAlmostEqual(s["total_fees"], lbr["total_fees"], places=6)
            self.assertAlmostEqual(s["turnover_pct"], lbr["turnover_pct"], places=6)
            self.assertEqual(s["fill_count"], lbr["trade_count"])
        for s in pw["strategies"]:
            lbr = lb_20d[s["strategy_id"]]
            self.assertAlmostEqual(s["net_return_pct"], lbr["return_pct"], places=6)
            self.assertAlmostEqual(s["excess_pp"], lbr["excess_pct"], places=6)
            self.assertAlmostEqual(s["max_drawdown_pct"], lbr["max_drawdown_pct"], places=6)
            self.assertAlmostEqual(s["total_fees"], lbr["total_fees"], places=6)
            self.assertAlmostEqual(s["turnover_pct"], lbr["turnover_pct"], places=6)
            self.assertEqual(s["fill_count"], lbr["trade_count"])

    # ------------------------------------------------------------------
    # 6. Zero-impact, protected-path guard, execution deviation, no personal leakage
    # ------------------------------------------------------------------
    def test_10_zero_impact_sha256_protected_paths_and_execution_deviation(self) -> None:
        ledger, bench, sim_days = self._build_140d_sim_inputs()
        ledger_sha_before = _sha256_file(ledger)
        bench_sha_before = _sha256_file(bench)

        out = self.tmp / "out_iso"
        res = sv.run_validation(ledger, out, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[59])
        self.assertEqual(_sha256_file(ledger), ledger_sha_before)
        self.assertEqual(_sha256_file(bench), bench_sha_before)

        p = res["progress"]
        self.assertEqual(p["execution_deviation"], "未评估")
        self.assertTrue(all(s["execution_deviation"] == "未评估" for s in p["strategies"]))
        m060 = json.loads((out / "reports" / "m060.json").read_text(encoding="utf-8"))
        self.assertEqual(m060["execution_deviation"], "未评估")
        self.assertTrue(all(s["execution_deviation"] == "未评估" for s in m060["period_window"]["strategies"]))
        self.assertTrue(all(s["execution_deviation"] == "未评估" for s in m060["cumulative_window"]["strategies"]))
        self.assertIn("未评估", (out / "reports" / "m060.md").read_text(encoding="utf-8"))

        for artifact in out.rglob("*"):
            if artifact.is_file() and artifact.suffix in (".json", ".md"):
                txt = artifact.read_text(encoding="utf-8")
                self.assertNotIn("data/personal", txt)
                self.assertNotIn("data\\personal", txt)
                self.assertNotIn("C:\\Users\\", txt)
                self.assertNotIn("QQ_TOKEN", txt)

        for bad in (
            sv.ROOT / "dist" / "should_not_write",
            sv.ROOT / "data" / "personal" / "should_not_write",
            sv.ROOT / "data" / "paper_forward.sqlite",
        ):
            with self.assertRaises(ValueError):
                sv.run_validation(ledger, bad, batch_id=BATCH_ID, benchmark_cache=bench, as_of_day=sim_days[19])

    # ------------------------------------------------------------------
    # 7. Hardened original-program checks (#11/#12 regression tests)
    # ------------------------------------------------------------------
    def test_11_tampered_plan_digest_witness_signal_conservation_and_snapshot_blockers(self) -> None:
        settled = _sessions_after(BASELINE, 26)
        bench = _make_bench_series(settled)

        def _fresh_copy(name: str, days_cnt: int = 26) -> pathlib.Path:
            lp = self.tmp / f"{name}.sqlite"
            with closing(sqlite3.connect(lp)) as db, db:
                _seed_batch(db, BATCH_ID, BASELINE, settled[:days_cnt], TARGET_RULES)
            return lp

        # A. Day-0 with tampered day-1 plan_digest -> blocked, plan_ready_first_day=False
        l0 = self.tmp / "t_day0_bad.sqlite"
        with closing(sqlite3.connect(l0)) as db, db:
            _seed_batch(db, BATCH_ID, BASELINE, [], TARGET_RULES, add_first_plan_only=True)
            db.execute(
                "UPDATE forward_plans SET plan_digest='deadbeefdeadbeef' WHERE target_day=? AND code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'",
                (settled[0],),
            )
        r0 = sv.run_validation(l0, self.tmp / "o_t0", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=BASELINE)
        self.assertEqual(r0["progress"]["status"], "blocked")
        self.assertFalse(r0["progress"]["plan_ready_first_day"])
        self.assertTrue(any(b["code"] == "plan_digest_mismatch" for b in r0["progress"]["blockers"]))

        # B. Day-1 tampered plan_digest -> blocked at 0 verified days
        lb = _fresh_copy("t_day1_bad", 5)
        with closing(sqlite3.connect(lb)) as db, db:
            db.execute(
                "UPDATE forward_plans SET plan_digest='dig-1-510300' WHERE target_day=? AND code='510300' AND strategy_id='Q001_TREND_CAP_SHIELD'",
                (settled[0],),
            )
        rb = sv.run_validation(lb, self.tmp / "o_tb", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(rb["progress"]["status"], "blocked")
        self.assertEqual(rb["progress"]["verified_common_days"], 0)
        self.assertEqual(rb["progress"]["last_trusted_day"], BASELINE)
        self.assertTrue(any(b["code"] == "plan_digest_mismatch" for b in rb["progress"]["blockers"]))

        # C. Mid-day (day 25) tampered plan_digest -> stops at day 24, m020 intact, no m040
        lc = _fresh_copy("t_day25_bad", 26)
        with closing(sqlite3.connect(lc)) as db, db:
            db.execute(
                "UPDATE forward_plans SET plan_digest='0000000000000000' WHERE target_day=? AND code='588170' AND strategy_id='Q004_LEFT_D_BATCH'",
                (settled[24],),
            )
        rc = sv.run_validation(lc, self.tmp / "o_tc", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[25])
        self.assertEqual(rc["progress"]["status"], "blocked")
        self.assertEqual(rc["progress"]["verified_common_days"], 24)
        self.assertEqual(rc["progress"]["last_trusted_day"], settled[23])
        self.assertEqual(rc["index"]["report_count"], 1)  # only m020
        self.assertTrue(any(b["code"] == "plan_digest_mismatch" for b in rc["progress"]["blockers"]))

        # D. Late witness timestamp (>= 09:25 on target_day) -> plan_witness_too_late
        ld = _fresh_copy("t_late_w", 5)
        with closing(sqlite3.connect(ld)) as db, db:
            db.execute(
                "UPDATE forward_plans SET created_at=? WHERE target_day=? AND code='510300' AND strategy_id='Q002_TREND_CAP_HUNTER_SHADOW'",
                (f"{settled[2]}T09:30:00+08:00", settled[2]),
            )
        rd = sv.run_validation(ld, self.tmp / "o_td", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(rd["progress"]["status"], "blocked")
        self.assertEqual(rd["progress"]["verified_common_days"], 2)
        self.assertTrue(any(b["code"] == "plan_witness_too_late" for b in rd["progress"]["blockers"]))

        # E. Lookahead signal_day == target_day on plan -> plan_signal_day_mismatch
        le = _fresh_copy("t_sig_day", 5)
        with closing(sqlite3.connect(le)) as db, db:
            db.execute(
                "UPDATE forward_plans SET signal_day=? WHERE target_day=? AND code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'",
                (settled[1], settled[1]),
            )
        re_ = sv.run_validation(le, self.tmp / "o_te", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(re_["progress"]["status"], "blocked")
        self.assertEqual(re_["progress"]["verified_common_days"], 1)
        self.assertTrue(any(b["code"] == "plan_signal_day_mismatch" for b in re_["progress"]["blockers"]))

        # F. Cashflow conservation error (cash mutated without fill, matching equity) -> settlement_conservation_error
        lf = _fresh_copy("t_cons", 5)
        with closing(sqlite3.connect(lf)) as db, db:
            db.execute(
                "UPDATE forward_states SET cash=10012.5, equity=10012.5 WHERE as_of_day=? AND code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'",
                (settled[2],),
            )
            db.execute(
                "UPDATE forward_settlements SET end_equity=10012.5 WHERE target_day=? AND code='510300' AND strategy_id='Q003_NAIVE_MA40_CAP'",
                (settled[2],),
            )
        rf = sv.run_validation(lf, self.tmp / "o_tf", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(rf["progress"]["status"], "blocked")
        self.assertEqual(rf["progress"]["verified_common_days"], 2)
        self.assertTrue(any(b["code"] == "settlement_conservation_error" for b in rf["progress"]["blockers"]))

        # G. Missing forward_plans row on settled day -> missing_plan
        lg = _fresh_copy("t_no_plan", 5)
        with closing(sqlite3.connect(lg)) as db, db:
            db.execute(
                "DELETE FROM forward_plans WHERE target_day=? AND code='512480' AND strategy_id='Q005_MOMENTUM_ROTATION'",
                (settled[2],),
            )
        rg = sv.run_validation(lg, self.tmp / "o_tg", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(rg["progress"]["status"], "blocked")
        self.assertEqual(rg["progress"]["verified_common_days"], 2)
        self.assertTrue(any(b["code"] == "missing_plan" for b in rg["progress"]["blockers"]))

        # H. Blocked forward_reconciliations row -> reconciliation_conflict
        lh = _fresh_copy("t_rec_blk", 5)
        with closing(sqlite3.connect(lh)) as db, db:
            db.execute(
                "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("rec-bad", f"{settled[2]}T21:20:00+08:00", BATCH_ID, settled[2], "blocked", 78, 25, 24, 0, 25, 0, settled[1], "", '["gap"]', "", 1),
            )
        rh = sv.run_validation(lh, self.tmp / "o_th", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(rh["progress"]["status"], "blocked")
        self.assertTrue(any(b["code"] == "reconciliation_conflict" for b in rh["progress"]["blockers"]))

        # I. Dangling snapshot_id in forward_reconciliations -> missing_market_snapshot
        li = _fresh_copy("t_snap_miss", 5)
        with closing(sqlite3.connect(li)) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS forward_market_snapshots(snapshot_id TEXT PRIMARY KEY, due_day TEXT NOT NULL, fetched_at TEXT NOT NULL, digest TEXT NOT NULL, metadata_json TEXT NOT NULL)"
            )
            db.execute(
                "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("rec-snap", f"{settled[2]}T21:20:00+08:00", BATCH_ID, settled[2], "complete", 0, 25, 25, 0, 25, 25, settled[2], "snap-does-not-exist", "[]", "", 0),
            )
        ri = sv.run_validation(li, self.tmp / "o_ti", batch_id=BATCH_ID, benchmark_closes=bench, as_of_day=settled[4])
        self.assertEqual(ri["progress"]["status"], "blocked")
        self.assertTrue(any(b["code"] == "missing_market_snapshot" for b in ri["progress"]["blockers"]))

    def test_freeze_drift_and_cross_day_snapshot(self):
        ledger, _, days = self._build_140d_sim_inputs()
        mutations = [
            ("UPDATE forward_batches SET min_days=1 WHERE batch_id=?", (BATCH_ID,)),
            ("UPDATE forward_batches SET rules_json=json_set(rules_json,'$[0].role','unknown') "
             "WHERE batch_id=?", (BATCH_ID,)),
            ("UPDATE forward_batches SET rules_json=json_set(rules_json,'$[0].protocol_sha256','') "
             "WHERE batch_id=?", (BATCH_ID,)),
            ("UPDATE forward_states SET equity=equity-1 WHERE as_of_day=?", (BASELINE,)),
            ("UPDATE forward_reconciliations SET snapshot_id=? WHERE due_day=?",
             ("sim-snap-" + days[-1], days[0])),
        ]
        for sql, args in mutations:
            with self.subTest(sql=sql), closing(sqlite3.connect(ledger)) as db:
                db.execute(sql, args)
                batch = sv._load_batch_row(db, BATCH_ID)
                result = sv.inspect_ledger_integrity(db, batch, as_of_day=days[19])
                self.assertTrue(result["blockers"])
                self.assertEqual(result["verified_common_days"], 0)
                db.rollback()

    def test_review_requires_benchmark_and_same_inputs(self):
        ledger, bench, days = self._build_140d_sim_inputs()
        out = self.tmp / "reviews"
        def run(**kwargs):
            sv.run_validation(ledger, out, as_of_day=days[59], **kwargs)
            return json.loads((out / "reports/m060.json").read_text("utf-8"))

        with self.assertRaises(ValueError):
            run(benchmark_cache=bench, mode="readonly_local")
        missing = run(benchmark_closes={}, review_completed_milestones=[60])
        self.assertEqual(missing["status"], "report_pending")
        self.assertEqual(missing["review_status"], "pending_human_review")
        approved = run(benchmark_cache=bench, review_completed_milestones=[60])
        self.assertEqual(approved["review_status"], "review_completed")
        self.assertEqual(approved["special_review"]["review_status"], "review_completed")
        self.assertEqual(run(benchmark_cache=bench), approved)
        progress = json.loads((out / "progress.json").read_text("utf-8"))
        self.assertEqual(progress["milestones"]["formal_review_60"]["review_status"], "review_completed")
        cache = json.loads(bench.read_text("utf-8"))
        cache["closes"][days[30]] += 1
        bench.write_text(json.dumps(cache), encoding="utf-8")
        self.assertEqual(run(benchmark_cache=bench)["review_status"], "pending_human_review")

    def test_recheck_both_windows_and_repair_damaged_pair(self):
        from tools.validation_milestones import compare
        ledger, bench, days = self._build_140d_sim_inputs()
        out = self.tmp / "check"
        def run():
            return sv.run_validation(ledger, out, as_of_day=days[60], benchmark_cache=bench)
        run()
        verify = lambda: compare(ledger, bench, days[60], out, demo=True)
        result = verify()
        self.assertEqual(result["issues"], [])
        self.assertEqual(result["comparisons"], 3 * 2 * 5 * 7)
        path = out / "reports/m020.json"
        md = out / "reports/m040.md"
        report = json.loads(path.read_text("utf-8"))
        report["period_window"]["strategies"][0]["net_return_pct"] += 1
        path.write_text(json.dumps(report), encoding="utf-8")
        md.write_text("", encoding="utf-8")
        self.assertFalse(verify()["matched"])
        self.assertEqual(run()["written_reports"], [20, 40])
        self.assertTrue(md.read_text("utf-8").strip())
        self.assertTrue(verify()["matched"])
        self.assertEqual(run()["written_reports"], [])

    def test_12_simulated_140d_passes_original_paper_forward_verifier(self) -> None:
        ledger, _bench, sim_days = self._build_140d_sim_inputs()
        with closing(sv._open_ledger_ro(ledger)) as db:
            res_main = _verify_batch_with_original_pf(db, BATCH_ID)
            self.assertEqual(res_main["days_checked"], 140)
            self.assertEqual(res_main["latest_complete_day"], sim_days[-1])
            self.assertEqual(res_main["plan_issues"], 0)
            self.assertEqual(res_main["settle_issues"], 0)

            res_leg = _verify_batch_with_original_pf(db, "pf-legacy-sim")
            self.assertEqual(res_leg["days_checked"], 10)
            self.assertEqual(res_leg["latest_complete_day"], sim_days[9])
            self.assertEqual(res_leg["plan_issues"], 0)
            self.assertEqual(res_leg["settle_issues"], 0)

        # Also verify the regenerated workspace sample artifact if present
        ws_sim = sv.DEFAULT_SIMULATED_DIR / "inputs" / "sim_paper_forward.sqlite"
        if ws_sim.is_file():
            with closing(sv._open_ledger_ro(ws_sim)) as db:
                ws_main = _verify_batch_with_original_pf(db, BATCH_ID)
                self.assertEqual(ws_main["days_checked"], 140)
                self.assertEqual(ws_main["plan_issues"], 0)
                self.assertEqual(ws_main["settle_issues"], 0)
                ws_leg = _verify_batch_with_original_pf(db, "pf-legacy-sim")
                self.assertEqual(ws_leg["days_checked"], 10)
                self.assertEqual(ws_leg["plan_issues"], 0)
                self.assertEqual(ws_leg["settle_issues"], 0)


if __name__ == "__main__":
    unittest.main()
