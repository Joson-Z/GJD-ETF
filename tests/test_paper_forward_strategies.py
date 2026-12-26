"""Comprehensive B1-B3 acceptance tests for Q004 (D-Left-Batch), Q005 (Momentum-Rotation), and multi-batch isolation."""
from __future__ import annotations

import io
import json
import pathlib
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from dataclasses import replace
from datetime import date, datetime, timedelta
from unittest import mock
from zoneinfo import ZoneInfo

from etf_monitor.calendar import official_days
from etf_monitor.quotes import classify_security
from tools import paper_forward as pf
from tools.paper_forward_integrity import EXIT_COMPLETE
from tools.paper_forward_strategies import (
    compute_q004_plan,
    compute_q005_plans,
    default_q004_meta,
    evaluate_strategy_completion,
    freeze_extension_rules_to_research_db,
    is_week_last_session,
    rank_q005_candidates,
    settle_q004_session,
    settle_q005_sessions,
    verify_extension_protocol,
)
from tools.quant_engine import ASharePolicyContext, ExecutionConfig, STANDARD_BENCHMARK_CASH, full_protocol_bundle
from tools.splits import OhlcvBar

TZ = ZoneInfo("Asia/Shanghai")
CODES = ("588170", "512480", "515980", "562500", "510300")


def _sessions_ending(end_day: str, count: int) -> list[str]:
    closed = official_days()
    cur = date.fromisoformat(end_day)
    out: list[str] = []
    while len(out) < count:
        if cur.weekday() < 5 and cur not in closed[cur.year]:
            out.append(cur.isoformat())
        cur -= timedelta(days=1)
    out.reverse()
    return out


def _bar(code: str, day: str, o: float, h: float, l: float, c: float, sh: float = 5e9) -> OhlcvBar:
    return OhlcvBar(code, day, o, h, l, c, 2_000_000.0, 0.0, sh)


def _warmup_flat_bars(code: str, days: list[str], price: float = 1.000) -> list[OhlcvBar]:
    return [_bar(code, d, price, price, price, price) for d in days]


def _make_full_research_db(path: pathlib.Path) -> None:
    bundle = full_protocol_bundle()
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))")
        for sid, ver, role, _label in pf.FROZEN_RULES:
            defn = {
                "protocol_sha256": bundle["protocol_sha256"],
                "source_sha256": bundle["definition"]["source_sha256"],
                "role": role,
            }
            db.execute("INSERT INTO rules VALUES(?,?,?)", (sid, ver, json.dumps(defn)))
    freeze_extension_rules_to_research_db(path)


class Q004LeftDBatchTests(unittest.TestCase):
    def setUp(self) -> None:
        self.days = _sessions_ending("2026-12-31", 55)
        self.meta = classify_security("588170")
        self.cfg = ExecutionConfig(strict=True)

    def test_gap_down_multi_tier_single_buy_locks_h_and_no_consecutive_crash(self) -> None:
        # Warmup 42 bars at 1.000 -> H=1.000, Tier #1 limit = 0.920 (-8%)
        bars = _warmup_flat_bars("588170", self.days[:42], 1.000)
        qmeta = default_q004_meta()
        plan1 = compute_q004_plan(
            strategy_id="Q004_LEFT_D_BATCH", code="588170", cash=10_000.0,
            tranches=(), used_tiers=(), extra_meta={"q004": qmeta},
            bars=bars, target_day=self.days[42], decimals=3,
        )
        self.assertEqual(len(plan1["orders"]), 1)
        self.assertEqual(plan1["orders"][0]["action"], "limit_buy")
        self.assertEqual(plan1["orders"][0]["tier"], 0)
        self.assertAlmostEqual(plan1["orders"][0]["price"], 0.920, places=3)

        # Day 42 gaps straight down to 0.780 (-22%, crossing -8/-12/-16/-20% all at once!)
        # Must fill ONLY Tier #1 (no multi-tier cascade!), lock H=1.000, budget <= 2000 yuan
        bar_gap = _bar("588170", self.days[42], 0.840, 0.850, 0.780, 0.840)
        res1 = settle_q004_session(
            cash=10_000.0, tranches=(), used_tiers=(), positive_wins=(),
            extra_meta={"q004": qmeta}, bars_before=bars, target_bar=bar_gap,
            meta=self.meta, exec_cfg=self.cfg, recorded_plan=plan1,
        )
        self.assertEqual(len(res1["fills"]), 1)
        self.assertEqual(plan1["orders"][0]["shares"], 2100)
        self.assertEqual(res1["fills"][0]["shares"], plan1["orders"][0]["shares"])
        self.assertEqual(res1["used_tiers"], (0,))
        self.assertEqual(res1["q004_meta"]["ref_high_locked"], 1.0)
        self.assertEqual(res1["q004_meta"]["last_buy_day"], self.days[42])
        self.assertGreaterEqual(res1["cash"], 7999.0)  # <= 2000 yuan + tiny fee spent

        # Even though Day 42 dropped -16% (>= 5% crash drop!), Day 42 ALREADY had a new buy (last_buy_day == signal_day),
        # so Day 43 must NOT trigger crash reserve — it must place regular Tier #2 (-12% = 0.880)!
        bars_43 = bars + [bar_gap]
        plan2 = compute_q004_plan(
            strategy_id="Q004_LEFT_D_BATCH", code="588170", cash=res1["cash"],
            tranches=res1["tranches"], used_tiers=res1["used_tiers"],
            extra_meta={"q004": res1["q004_meta"]},
            bars=bars_43, target_day=self.days[43], decimals=3,
        )
        self.assertEqual(len(plan2["orders"]), 1)
        self.assertEqual(plan2["orders"][0]["tranche_kind"], "regular")
        self.assertEqual(plan2["orders"][0]["tier"], 1)
        self.assertAlmostEqual(plan2["orders"][0]["price"], 0.880, places=3)

        # Day 43 stays above 0.880 (0.895 -> no fill), then Day 44 crashes -6% to 0.841 (dd=15.9%, <25%, last_buy_day=day42 != day44)
        bar43 = _bar("588170", self.days[43], 0.895, 0.900, 0.890, 0.895)
        res2 = settle_q004_session(
            cash=res1["cash"], tranches=res1["tranches"], used_tiers=res1["used_tiers"],
            positive_wins=res1["positive_wins"], extra_meta={"q004": res1["q004_meta"]},
            bars_before=bars_43, target_bar=bar43, meta=self.meta, exec_cfg=self.cfg,
        )
        self.assertEqual(len(res2["fills"]), 0)  # unfilled -> tier 1 NOT consumed!
        self.assertEqual(res2["used_tiers"], (0,))

        # Separate clean test for crash-dip reserve (Priority 3) without triggering Priority 2 take-profit:
        # Tier #1 bought at 0.920 (TP = 0.971). Day 43 closes at 0.955 (< 0.971, no TP);
        # Day 44 drops -5.5% to 0.902 (above Tier #2 0.880 so Tier #2 does not fill, dd=9.8% in [8%,25%)).
        tr_clean = ({"tier": 0, "kind": "regular", "shares": 2100, "buy_price": 0.920, "buy_fee": 0.19, "buy_day": self.days[42]},)
        qm_clean = {**default_q004_meta(), "ref_high_locked": 1.000, "last_buy_day": self.days[42], "cycle_had_buy": True}
        bar43_mid = _bar("588170", self.days[43], 0.955, 0.960, 0.950, 0.955)
        bar44_crash = _bar("588170", self.days[44], 0.950, 0.950, 0.895, 0.902)  # -5.55% vs 0.955, low 0.895 > 0.880!
        res_c1 = settle_q004_session(
            cash=8067.81, tranches=tr_clean, used_tiers=(0,),
            positive_wins=(), extra_meta={"q004": qm_clean},
            bars_before=bars_43, target_bar=bar43_mid, meta=self.meta, exec_cfg=self.cfg,
        )
        res_c2 = settle_q004_session(
            cash=res_c1["cash"], tranches=res_c1["tranches"], used_tiers=res_c1["used_tiers"],
            positive_wins=res_c1["positive_wins"], extra_meta={"q004": res_c1["q004_meta"]},
            bars_before=bars_43 + [bar43_mid], target_bar=bar44_crash, meta=self.meta, exec_cfg=self.cfg,
        )
        self.assertEqual(len(res_c2["fills"]), 0)
        # Now plan for day 45: crash reserve REPLACES regular tier #2, limit_p <= 0.902!
        plan_crash = compute_q004_plan(
            strategy_id="Q004_LEFT_D_BATCH", code="588170", cash=res_c2["cash"],
            tranches=res_c2["tranches"], used_tiers=res_c2["used_tiers"],
            extra_meta={"q004": res_c2["q004_meta"]},
            bars=bars_43 + [bar43_mid, bar44_crash], target_day=self.days[45], decimals=3,
        )
        self.assertEqual(len(plan_crash["orders"]), 1)
        self.assertEqual(plan_crash["orders"][0]["tranche_kind"], "crash")
        self.assertLessEqual(plan_crash["orders"][0]["price"], 0.902)

        bar45_fill = _bar("588170", self.days[45], 0.898, 0.905, 0.895, 0.900)
        res_c3 = settle_q004_session(
            cash=res_c2["cash"], tranches=res_c2["tranches"], used_tiers=res_c2["used_tiers"],
            positive_wins=res_c2["positive_wins"], extra_meta={"q004": res_c2["q004_meta"]},
            bars_before=bars_43 + [bar43_mid, bar44_crash], target_bar=bar45_fill, meta=self.meta, exec_cfg=self.cfg,
        )
        self.assertEqual(len(res_c3["fills"]), 1)
        self.assertTrue(res_c3["q004_meta"]["crash_reserve_used"])
        self.assertEqual(res_c3["q004_meta"]["crash_add_count"], 1)

    def test_emergency_25_exit_limit_down_retry_and_full_reset_at_98h(self) -> None:
        bars = _warmup_flat_bars("588170", self.days[:42], 1.000)
        tr = ({"tier": 0, "kind": "regular", "shares": 2000, "buy_price": 0.920, "buy_fee": 0.18, "buy_day": self.days[40]},)
        qmeta = {**default_q004_meta(), "ref_high_locked": 1.000, "cycle_had_buy": True, "last_buy_day": self.days[40]}

        # Day 42 closes at 0.740 (-26% >= 25% emergency exit!)
        bars_42 = bars[:-1] + [_bar("588170", self.days[41], 0.760, 0.765, 0.740, 0.740)]
        plan_em = compute_q004_plan(
            strategy_id="Q004_LEFT_D_BATCH", code="588170", cash=8159.82,
            tranches=tr, used_tiers=(0,), extra_meta={"q004": qmeta},
            bars=bars_42, target_day=self.days[42], decimals=3,
        )
        self.assertEqual(plan_em["orders"][0]["action"], "open_sell")

        # Day 42 is locked limit-down (-20% for 588xxx STAR ETF = 0.592) -> exit FAILS, pending_exit_mode stays True!
        lim_dn_bar = _bar("588170", self.days[42], 0.592, 0.592, 0.592, 0.592)
        res_locked = settle_q004_session(
            cash=8159.82, tranches=tr, used_tiers=(0,), positive_wins=(),
            extra_meta={"q004": qmeta}, bars_before=bars_42, target_bar=lim_dn_bar,
            meta=self.meta, exec_cfg=self.cfg,
        )
        self.assertEqual(len(res_locked["fills"]), 0)
        self.assertEqual(len(res_locked["tranches"]), 1)
        self.assertTrue(res_locked["q004_meta"]["pending_exit_mode"])

        # Day 43 opens normally at 0.620 -> emergency exit executes and completes cycle!
        exit_bar = _bar("588170", self.days[43], 0.620, 0.630, 0.610, 0.625)
        res_exit = settle_q004_session(
            cash=res_locked["cash"], tranches=res_locked["tranches"], used_tiers=res_locked["used_tiers"],
            positive_wins=(), extra_meta={"q004": res_locked["q004_meta"]},
            bars_before=bars_42 + [lim_dn_bar], target_bar=exit_bar,
            meta=self.meta, exec_cfg=self.cfg,
        )
        self.assertEqual(len(res_exit["fills"]), 1)
        self.assertEqual(res_exit["fills"][0]["side"], "sell")
        self.assertEqual(len(res_exit["tranches"]), 0)
        self.assertFalse(res_exit["q004_meta"]["pending_exit_mode"])
        self.assertEqual(res_exit["q004_meta"]["completed_cycles"], 1)
        # Still locked until price recovers to >= 0.98 * H (0.980)
        self.assertEqual(res_exit["used_tiers"], (0,))

        # Recover close to 0.985 >= 0.98 * 1.000 -> cycle resets used_tiers & unlocks H!
        bars_rec = bars_42 + [lim_dn_bar, exit_bar, _bar("588170", self.days[44], 0.980, 0.990, 0.975, 0.985)]
        plan_reset = compute_q004_plan(
            strategy_id="Q004_LEFT_D_BATCH", code="588170", cash=res_exit["cash"],
            tranches=(), used_tiers=res_exit["used_tiers"], extra_meta={"q004": res_exit["q004_meta"]},
            bars=bars_rec, target_day=self.days[45], decimals=3,
        )
        self.assertEqual(plan_reset["orders"][0]["action"], "limit_buy")
        self.assertEqual(plan_reset["orders"][0]["tier"], 0)  # tier 0 unlocked!


class Q005MomentumRotationTests(unittest.TestCase):
    def test_rotation_requires_the_same_official_dates_even_if_every_code_has_a_gap(self):
        days = _sessions_ending("2026-12-25", 55)
        bars = {code: _warmup_flat_bars(code, days) for code in CODES}
        for i, price in ((-22, .99), (-21, 1.05), (-1, 1.04)):
            bars["588170"][i] = _bar("588170", days[i], price, price, price, price)
        self.assertEqual(rank_q005_candidates(bars, CODES)["selected"], [])
        bars["588170"].pop(-10)
        with self.assertRaisesRegex(ValueError, "588170"):
            rank_q005_candidates(bars, CODES)
        for c in CODES[1:]:
            bars[c].pop(-10)
        with self.assertRaisesRegex(ValueError, "整组等待"):
            rank_q005_candidates(bars, CODES)

    def test_opening_quantity_is_fixed_and_unaffordable_gap_cancels(self):
        days = _sessions_ending("2026-12-25", 55)
        bars = {code: _warmup_flat_bars(code, days) for code in CODES}
        code, day = CODES[0], "2026-12-28"
        bars[code][-1] = _bar(code, days[-1], 1.04, 1.04, 1.04, 1.04)
        states = {c: {"cash": 10000., "core_shares": 0} for c in CODES}
        base = dict(strategy_id="Q005_MOMENTUM_ROTATION", codes=CODES, states_by_code=states)
        plans = compute_q005_plans(**base, bars_by_code=bars, target_day=day, decimals_by_code={c: 3 for c in CODES})
        qty = plans[code]["orders"][0]["shares"]
        self.assertGreater(qty, 0)
        for price, expected in ((.98, qty), (1.03, qty), (1.07, 0)):
            target = {c: _bar(c, day, price, price, price, price) for c in CODES}
            result = settle_q005_sessions(
                **base, bars_before_by_code=bars, target_bars_by_code=target,
                metas_by_code={c: classify_security(c) for c in CODES}, recorded_plans=plans,
            )
            self.assertEqual(result[code]["core_shares"], expected)
            self.assertGreaterEqual(result[code]["cash"], 0)

    def test_holiday_week_last_session_tie_break_all_weak_and_limit_down_cap_guard(self) -> None:
        # Holiday check: 2026-05-01 (Friday) is Labor Day holiday -> Thursday 2026-04-30 is week's last trading day!
        self.assertTrue(is_week_last_session("2026-04-30"))
        self.assertFalse(is_week_last_session("2026-04-29"))

        # Tie-breaking by code asc + 510300 stays flat cash
        days = _sessions_ending("2026-12-28", 50)
        # days[-2] = 2026-12-25 (Friday, week last session!), days[-1] = 2026-12-28 (Monday)
        self.assertTrue(is_week_last_session(days[-2]))
        bars_tie: dict[str, list[OhlcvBar]] = {}
        for c in CODES:
            series = _warmup_flat_bars(c, days[:-2], 1.000)
            # Benchmark 510300 +2%; 512480, 515980, 562500 ALL tied at +10%; 588170 +5%
            end_p = 1.020 if c == "510300" else (1.050 if c == "588170" else 1.100)
            series.append(_bar(c, days[-2], end_p, end_p, end_p, end_p))
            bars_tie[c] = series

        ranked = rank_q005_candidates(bars_tie, CODES)
        self.assertEqual(ranked["selected"], ["512480", "515980"])  # strict ascending tie-break!

        # All weak (all below benchmark 510300) -> empty selection (100% cash)
        bars_weak = {
            c: _warmup_flat_bars(c, days[:-2], 1.000) + [_bar(c, days[-2], 1.05 if c == "510300" else 1.01, 1.05 if c == "510300" else 1.01, 1.05 if c == "510300" else 1.01, 1.05 if c == "510300" else 1.01)]
            for c in CODES
        }
        self.assertEqual(rank_q005_candidates(bars_weak, CODES)["selected"], [])

        # Limit-down exit failure must BLOCK new entry from breaching 2-slot cap!
        # Held: [512480, 515980]; New top-2 on rebalance Friday: [515980, 588170]
        bars_rot: dict[str, list[OhlcvBar]] = {}
        for c in CODES:
            series = _warmup_flat_bars(c, days[:-2], 1.000)
            p_map = {"510300": 1.01, "512480": 0.95, "515980": 1.12, "562500": 0.98, "588170": 1.15}
            series.append(_bar(c, days[-2], p_map[c], p_map[c], p_map[c], p_map[c]))
            bars_rot[c] = series
        states_held = {
            c: {
                "cash": 100.0 if c in ("512480", "515980") else 10_000.0,
                "core_shares": 9900 if c in ("512480", "515980") else 0,
                "core_cost_yuan": 9900.0 if c in ("512480", "515980") else 0.0,
                "core_buy_day": days[-10] if c in ("512480", "515980") else "",
                "positive_wins": (),
                "extra_meta": {},
            }
            for c in CODES
        }
        # On Monday days[-1], 512480 is locked limit-down (-10% = 0.855)!
        target_bars_ld = {
            c: (
                _bar(c, days[-1], 0.855, 0.855, 0.855, 0.855)
                if c == "512480"
                else _bar(c, days[-1], bars_rot[c][-1].close, bars_rot[c][-1].close, bars_rot[c][-1].close, bars_rot[c][-1].close)
            )
            for c in CODES
        }
        metas = {c: classify_security(c) for c in CODES}
        res = settle_q005_sessions(
            strategy_id="Q005_MOMENTUM_ROTATION",
            codes=CODES,
            states_by_code=states_held,
            bars_before_by_code=bars_rot,
            target_bars_by_code=target_bars_ld,
            metas_by_code=metas,
        )
        # 512480 failed exit -> pending_exit=True; 588170 buy BLOCKED -> still 0 shares! Total occupied = 2 (NEVER 3!)
        self.assertEqual(res["512480"]["core_shares"], 9900)
        self.assertTrue(res["512480"]["q005_meta"]["pending_exit"])
        self.assertEqual(res["588170"]["core_shares"], 0)
        self.assertEqual(res["510300"]["core_shares"], 0)
        self.assertEqual(res["510300"]["cash"], 10_000.0)
        occupied = sum(1 for c in CODES if res[c]["core_shares"] > 0)
        self.assertEqual(occupied, 2)


class WitnessedPlanTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ledger = pathlib.Path(tmp.name) / "ledger.sqlite"
        self.research = pathlib.Path(tmp.name) / "research.sqlite"
        _make_full_research_db(self.research)
        self.days = _sessions_ending("2026-12-25", 55)
        self.next_day = "2026-12-28"
        self.bars = {c: _warmup_flat_bars(c, self.days) for c in CODES}
        self.ctx = ASharePolicyContext((), (), frozenset(self.days + [self.next_day]))

    def start(self):
        pf.cmd_init_comparison_batch(
            self.ledger, self.research, "cmp-test", CODES, fetch=False,
            now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ),
            bars_override=self.bars, policy_ctx_override=self.ctx,
        )
        for code in CODES:
            self.bars[code].append(_bar(code, self.next_day, .98, 1., .95, .99))

    def run_day(self):
        return pf.run_daily_cycle(
            self.ledger, self.research, batch_id="cmp-test", fetch=False,
            now=datetime(2026, 12, 28, 21, 10, tzinfo=TZ),
            bars_override=self.bars, policy_ctx_override=self.ctx,
        )

    def check_drift(self, strategy):
        report = self.run_day()
        self.assertEqual((report.status, report.exit_code), ("blocked", 78))
        self.assertTrue(any(i["code"] == "plan_drift" and strategy in i["key"] for i in report.issues), report.issues)
        with closing(sqlite3.connect(self.ledger)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_settlements").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM forward_plans").fetchone()[0], 25)

    def test_revised_high_cannot_raise_yesterdays_limit(self):
        self.start()
        code = CODES[0]
        bars = self.bars[code]
        old = bars[-6]
        bars[-6] = replace(old, high=1.08)
        self.check_drift("Q004")
        bars[-6] = old
        self.assertEqual(self.run_day().settled_count, 25)
        with closing(sqlite3.connect(self.ledger)) as db:
            order, count = db.execute(
                "SELECT orders_json,fill_count FROM forward_settlements JOIN forward_plans "
                "ON plan_key=settle_key WHERE forward_plans.strategy_id LIKE 'Q004%' AND forward_plans.code=?",
                (code,),
            ).fetchone()
        self.assertEqual((json.loads(order)[0]["price"], count), (.92, 0))

    def test_policy_backfill_cannot_resize_legacy_order(self):
        self.bars[CODES[0]][-1] = _bar(CODES[0], self.days[-1], 1., 1.02, 1., 1.02)
        self.start()
        self.ctx = replace(self.ctx, hard_policy_days=(self.days[-1],))
        self.check_drift("Q001")

    def test_revision_cannot_change_rotation_candidate(self):
        self.start()
        bars = self.bars[CODES[0]]
        bars[-22] = replace(bars[-22], low=.97, close=.97)
        self.check_drift("Q005")

    def test_rotation_calendar_gap_waits_atomically_then_recovers(self):
        self.start()
        bars = self.bars[CODES[0]]
        missing = bars.pop(20)
        report = self.run_day()
        self.assertEqual((report.status, report.settled_count), ("waiting", 0))
        self.assertEqual(sum(i["code"] == "rotation_data_gap" for i in report.issues), 5)
        bars.insert(20, missing)
        self.assertEqual(self.run_day().settled_count, 25)

    def test_hunter_open_exit_precedes_intraday_stop(self):
        self.start()
        code = CODES[0]
        with closing(sqlite3.connect(self.ledger)) as db:
            state = pf._load_latest_state(db, "Q002_TREND_CAP_HUNTER_SHADOW", code,
                                          batch=pf._load_active_batch(db, "cmp-test"))
        state = replace(state, cash=2999.3, core_shares=7000, core_cost_yuan=7000.7,
                        core_peak=1.3, core_buy_day=self.days[-2])
        before = self.bars[code][:-1]
        plan = pf.compute_next_day_plan(state, before, self.next_day, self.ctx, 3)
        for low in (.99, .87):
            bar = _bar(code, self.next_day, 1., 1.01, low, 1.)
            _, fills, _ = pf.settle_one_session(state, before, bar, self.ctx, classify_security(code), recorded_plan=plan)
            self.assertEqual([(f["shares"], f["price"]) for f in fills], [(7000, .999)])


class MultiBatchZeroLookaheadAndIsolationTests(unittest.TestCase):
    def test_upgraded_rules_append_without_overwriting_either_old_protocol(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "rules.sqlite"
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("CREATE TABLE rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))")
                before = [(sid, ver - 1, "historical") for sid, ver, _, _ in pf.ALL_REGISTERED_RULES]
                db.executemany("INSERT INTO rules VALUES(?,?,?)", before)
            with self.assertRaises(RuntimeError):
                pf.verify_frozen_protocol(path)
            with redirect_stdout(io.StringIO()):
                for cmd in ("freeze-core", "freeze-extensions") * 2:
                    self.assertEqual(pf.main([cmd, "--research", str(path)]), 0)
            pf.verify_frozen_protocol(path)
            verify_extension_protocol(path)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM rules").fetchone()[0], 10)
                self.assertCountEqual(db.execute("SELECT * FROM rules WHERE definition='historical'").fetchall(), before)

    def test_zero_lookahead_future_perturbation_and_40_unit_dual_batch_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = pathlib.Path(tmp)
            res_db = tmp_p / "research.sqlite"
            ledger = tmp_p / "pf.sqlite"
            _make_full_research_db(res_db)

            # Verify extension freeze guard fails closed on drift
            ext_ok = verify_extension_protocol(res_db)
            self.assertTrue(ext_ok["protocol_sha256"])

            days = _sessions_ending("2026-12-30", 56)
            # days[-5]=12-24, days[-4]=12-25(Fri), days[-3]=12-28(Mon), days[-2]=12-29(Tue), days[-1]=12-30(Wed)
            bars_a: dict[str, list[OhlcvBar]] = {}
            for idx_c, code in enumerate(CODES):
                p = 1.0 + 0.1 * idx_c
                ser: list[OhlcvBar] = []
                for idx_d, d_str in enumerate(days):
                    drift = 0.002 + (0.005 * (idx_c - 1) if idx_d >= 35 else 0.0)
                    if idx_d == 52:  # sharp dip
                        drift = -0.06
                    o = round(p * (1.0 + drift * 0.4), 3)
                    c = round(p * (1.0 + drift), 3)
                    h = round(max(o, c) * 1.02, 3)
                    l = round(min(o, c) * 0.98, 3)
                    ser.append(_bar(code, d_str, o, h, l, c, 5e9 + idx_d * 2e7))
                    p = c
                bars_a[code] = ser
            ctx = ASharePolicyContext(
                hard_policy_days=(days[45],),
                broad_sync_days=(days[48], days[50]),
                broad_computable_days=frozenset(days),
            )

            # Zero-lookahead byte-for-byte test: perturb everything AFTER days[-4] (12-25) by 10x -> 12-25 plans unchanged!
            bars_b = {
                c: [
                    (b if b.timestamp <= days[-4] else _bar(c, b.timestamp, b.open * 9.0, b.high * 10.0, b.low * 8.0, b.close * 9.5))
                    for b in bs
                ]
                for c, bs in bars_a.items()
            }
            snap_a = pf.build_market_snapshot(CODES, as_of_day=days[-4], now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ), bars_override=bars_a, policy_ctx_override=ctx)
            snap_b = pf.build_market_snapshot(CODES, as_of_day=days[-4], now=datetime(2026, 12, 25, 21, 10, tzinfo=TZ), bars_override=bars_b, policy_ctx_override=ctx)
            self.assertEqual(snap_a.bars_digest, snap_b.bars_digest)

            # Initialize legacy 15-unit batch + new 25-unit comparison batch in the SAME SQLite DB!
            d_start = days[-5]  # 2026-12-24
            init_bars = {c: [b for b in bs if b.timestamp <= d_start] for c, bs in bars_a.items()}
            with redirect_stdout(io.StringIO()):
                pf.cmd_init(
                    ledger, res_db, CODES, through_day=d_start, fetch=False,
                    now=datetime(2026, 12, 24, 21, 10, tzinfo=TZ),
                    bars_override=init_bars, policy_ctx_override=ctx,
                )
            rc_cmp = pf.cmd_init_comparison_batch(
                ledger, res_db, "cmp-2026-12-25", CODES, through_day=d_start, fetch=False,
                now=datetime(2026, 12, 24, 21, 15, tzinfo=TZ),
                bars_override=init_bars, policy_ctx_override=ctx,
            )
            self.assertEqual(rc_cmp, EXIT_COMPLETE)

            # Run 3 consecutive trading days across BOTH batches sharing ONE MarketSnapshot per day (40 units/day!)
            for d_str in (days[-4], days[-3], days[-2]):
                dt_now = datetime.combine(date.fromisoformat(d_str), datetime.min.time().replace(hour=21, minute=10), tzinfo=TZ)
                with mock.patch.object(pf, "build_market_snapshot", wraps=pf.build_market_snapshot) as spy:
                    reports = pf.run_all_batches(
                        ledger, res_db, fetch=False, now=dt_now,
                        bars_override=bars_a, policy_ctx_override=ctx,
                    )
                    self.assertEqual(spy.call_count, 1)  # ONE shared snapshot across both batches!
                self.assertEqual(len(reports), 2)
                self.assertEqual(reports[0].status, "complete")
                self.assertEqual(reports[0].expected_count, 15)
                self.assertEqual(reports[0].settled_count, 15)
                self.assertEqual(reports[1].status, "complete")
                self.assertEqual(reports[1].batch_id, "cmp-2026-12-25")
                self.assertEqual(reports[1].expected_count, 25)
                self.assertEqual(reports[1].settled_count, 25)

            # Verify comparison batch export JSON has all 25 slots & independent completion gates
            cmp_json = pf.export_status_json(ledger, res_db, CODES, batch_id="cmp-2026-12-25", now=datetime(2026, 12, 29, 21, 15, tzinfo=TZ))
            self.assertEqual(len(cmp_json["slots"]), 25)
            q4_slots = [s for s in cmp_json["slots"] if s["strategy_id"] == "Q004_LEFT_D_BATCH"]
            q5_slots = [s for s in cmp_json["slots"] if s["strategy_id"] == "Q005_MOMENTUM_ROTATION"]
            self.assertEqual(len(q4_slots), 5)
            self.assertEqual(len(q5_slots), 5)
            self.assertIn("证据不足", q4_slots[0]["gate_summary"])
            # Q005 510300 benchmark slot stays 100% cash
            q5_300 = [s for s in q5_slots if s["code"] == "510300"][0]
            self.assertEqual(q5_300["equity"], STANDARD_BENCHMARK_CASH)
            self.assertEqual(q5_300["trade_count"], 0)
            # Legacy batch still cleanly isolated with 15 slots
            leg_json = pf.export_status_json(ledger, res_db, CODES, now=datetime(2026, 12, 29, 21, 15, tzinfo=TZ))
            self.assertEqual(len(leg_json["slots"]), 15)

    def test_independent_completion_gates(self) -> None:
        g4_low = evaluate_strategy_completion("Q004_LEFT_D_BATCH", active_days=130, ma40_cross_down=0, ma40_cross_up=0, extra_meta={"q004": {"completed_cycles": 0, "crash_add_count": 0}})
        self.assertFalse(g4_low["completed"])
        self.assertFalse(g4_low["evidence_sufficient"])
        g4_ok = evaluate_strategy_completion("Q004_LEFT_D_BATCH", active_days=120, ma40_cross_down=0, ma40_cross_up=0, extra_meta={"q004": {"completed_cycles": 2, "crash_add_count": 1}})
        self.assertTrue(g4_ok["completed"])
        g5_ok = evaluate_strategy_completion("Q005_MOMENTUM_ROTATION", active_days=120, ma40_cross_down=0, ma40_cross_up=0, extra_meta={"q005": {"rebalance_count": 20, "position_change_count": 8}})
        self.assertTrue(g5_ok["completed"])


if __name__ == "__main__":
    unittest.main()
