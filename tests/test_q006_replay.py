"""Comprehensive offline unit tests for Q006 v1 combined strategy and replay engine."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

from etf_monitor.calendar import official_days
from etf_monitor.quotes import classify_security
from tools import paper_forward as pf
from tools import paper_forward_replay as pfr
from tools import q006_replay as q6
from tools.quant_engine import ExecutionConfig, _lagged_etf_flow_confirmed
from tools.paper_forward_strategies import is_week_last_session
from tools.splits import OhlcvBar

CODES = q6.CODES
METAS = q6.META
EXEC = ExecutionConfig(strict=True)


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


def _bar(
    code: str,
    day: str,
    o: float,
    h: float,
    l: float,
    c: float,
    sh: float | None = 1e8,
    vol: float = 2_000_000.0,
) -> OhlcvBar:
    return OhlcvBar(code, day, o, h, l, c, vol, 0.0, sh)


def _flat_bars(
    code: str,
    days: list[str],
    price: float = 1.000,
    shares: float | None = 1e8,
) -> list[OhlcvBar]:
    return [_bar(code, d, price, price, price, price, shares) for d in days]


def _ramp_bars(
    code: str,
    days: list[str],
    start: float,
    step: float,
    *,
    shares_start: float = 1e8,
    shares_step: float = 1_000.0,
) -> list[OhlcvBar]:
    out: list[OhlcvBar] = []
    for i, d in enumerate(days):
        c = round(start + i * step, 4)
        out.append(_bar(code, d, round(c - 0.002, 4), round(c + 0.005, 4), round(c - 0.005, 4), c, shares_start + i * shares_step))
    return out


def _build_synthetic_db(
    db_path: Path,
    sessions: list[str],
    price_fn,
    shares_fn=None,
) -> None:
    """Create a read-only-compatible synthetic history.sqlite covering CODES + BROAD_BASE_GROUPS."""
    all_codes = sorted(set(CODES) | {c for grp in pfr.BROAD_BASE_GROUPS.values() for c in grp})
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute("CREATE TABLE daily(symbol,day,open,high,low,close,volume,PRIMARY KEY(symbol,day))")
        db.execute("CREATE TABLE units(code,day,shares,PRIMARY KEY(code,day))")
        db.execute("CREATE TABLE input_versions(id INTEGER PRIMARY KEY,kind,recorded_utc,body)")
        for i, day in enumerate(sessions):
            for c in all_codes:
                o, h, l, cl, vol = price_fn(c, day, i)
                sh = shares_fn(c, day, i) if shares_fn is not None else (1e8 + i * 1_000.0)
                db.execute(
                    "INSERT INTO daily VALUES(?,?,?,?,?,?,?)",
                    (classify_security(c).symbol, day, o, h, l, cl, vol),
                )
                if sh is not None:
                    db.execute("INSERT INTO units VALUES(?,?,?)", (c, day, sh))


class Q006ReplayTests(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1. Future bar perturbation invariance
    # ------------------------------------------------------------------
    def test_01_future_bar_perturbation_invariance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "history.sqlite"
            base = date(2026, 12, 4)
            end = date(2026, 12, 25)
            warm, days = pfr._window(end, base)
            sessions = warm + days
            self.assertGreaterEqual(len(days), 10)

            slopes = {"588170": 0.004, "512480": 0.003, "515980": 0.0025, "562500": 0.001, "510300": 0.0005}

            def price_fn(c: str, _day: str, i: int):
                step = slopes.get(c, 0.0005)
                close = round(1.0 + i * step, 4)
                return (round(close - 0.002, 4), round(close + 0.008, 4), round(close - 0.008, 4), close, 2_000_000.0)

            _build_synthetic_db(db_path, sessions, price_fn)
            sha_before = hashlib.sha256(db_path.read_bytes()).hexdigest()

            mid_idx = 5
            mid_end = date.fromisoformat(days[mid_idx])
            prefix = q6.replay_q006(db_path, mid_end, base)
            self.assertEqual(hashlib.sha256(db_path.read_bytes()).hexdigest(), sha_before)

            # Violently perturb all future bars (> mid_end), shares (> mid_end), and insert future articles
            with closing(sqlite3.connect(db_path)) as db, db:
                db.execute(
                    "UPDATE daily SET open=close*1.12, high=close*1.18, low=close*0.85, close=close*1.09, volume=volume*9 WHERE day>?",
                    (str(mid_end),),
                )
                db.execute("UPDATE units SET shares=shares*0.5 WHERE day>?", (str(mid_end),))
                body = json.dumps(["http://example.com/1", days[mid_idx], "增持ETF", "huijin"])
                db.execute(
                    "INSERT INTO input_versions VALUES(1,'articles',?,?)",
                    (str(mid_end) + "T07:05:00+00:00", body),
                )

            full = q6.replay_q006(db_path, end, base)

            # Prefix daily equity, shares, exposure, and plans <= mid_end must be bit-for-bit identical
            self.assertEqual(prefix["daily"], full["daily"][: mid_idx + 1])
            prefix_plans = [p for p in prefix["plan_records"] if p["target_day"] <= str(mid_end)]
            full_prefix_plans = [p for p in full["plan_records"] if p["target_day"] <= str(mid_end)]
            self.assertEqual(prefix_plans, full_prefix_plans)
            self.assertTrue(all(f["day"] > f["signal_day"] for f in full["fills"]))

    # ------------------------------------------------------------------
    # 2. Lagged share confirmation (T-1 > T-2 or >= +0.5% vs T-6; ignore T; no volume fallback)
    # ------------------------------------------------------------------
    def test_02_lagged_share_confirmation(self) -> None:
        days = _sessions_ending("2026-12-24", 42)  # Thu (non-rebalance)
        target_day = "2026-12-25"
        base_bars = {c: _flat_bars(c, days, price=1.000, shares=100_000_000.0) for c in CODES}
        # Make 588170 close > ma40 so dip eligibility reaches the flow gate
        base_bars["588170"] = _ramp_bars("588170", days, start=1.000, step=0.002, shares_start=100_000_000.0, shares_step=0.0)
        held_states = q6.initial_q006_states(days[-1])
        held_states["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3500, "buy_price": 1.08, "buy_fee": 0.38, "cost_yuan": 3780.38, "buy_day": days[-5]},),
            position_peak=1.09,
        )

        def eval_with_shares(s_t6, s_t2, s_t1, s_t, vol_t=2_000_000.0):
            bars = {c: list(v) for c, v in base_bars.items()}
            series = list(bars["588170"])
            for idx, sh in ((-7, s_t6), (-3, s_t2), (-2, s_t1), (-1, s_t)):
                series[idx] = replace(series[idx], shares=sh)
            series[-1] = replace(series[-1], volume=vol_t)
            bars["588170"] = series
            flow = _lagged_etf_flow_confirmed(series, len(series) - 1)
            plan = q6.compute_q006_plans(states_by_code=held_states, bars_by_code=bars, target_day=target_day)["588170"]
            return flow, plan

        # (a) T-1 > T-2 even when T-1 < T-6 -> PASS
        flow, plan = eval_with_shares(110_000_000.0, 99_000_000.0, 100_000_000.0, None)
        self.assertTrue(flow)
        self.assertTrue(plan["etf_flow_ok"])
        self.assertFalse(plan["dip_flow_blocked"])
        self.assertEqual(plan["orders"][0]["action"], "limit_buy")

        # (b) T-1 <= T-2, but (T-1 / T-6 - 1) >= +0.5% -> PASS (avoiding IEEE-754 1.005-1.0 < 0.005)
        flow, plan = eval_with_shares(100_000_000.0, 101_000_000.0, 100_500_100.0, None)
        self.assertTrue(flow)
        self.assertEqual(plan["orders"][0]["action"], "limit_buy")

        # (c) T-1 <= T-2 AND (T-1 / T-6 - 1) == +0.499% (< 0.5%) -> BLOCKED
        flow, plan = eval_with_shares(100_000_000.0, 101_000_000.0, 100_499_000.0, None)
        self.assertFalse(flow)
        self.assertTrue(plan["dip_flow_blocked"])
        self.assertEqual(plan["orders"][0]["action"], "hold_position")

        # (d) Huge T-day share surge must be IGNORED when T-1 fails
        flow, plan = eval_with_shares(100_000_000.0, 100_000_000.0, 100_000_000.0, 999_000_000.0)
        self.assertFalse(flow)
        self.assertTrue(plan["dip_flow_blocked"])
        self.assertEqual(plan["orders"][0]["action"], "hold_position")

        # (e) Missing T-1 shares + huge volume spike must NOT fall back to volume
        flow, plan = eval_with_shares(100_000_000.0, 100_000_000.0, None, None, vol_t=500_000_000.0)
        self.assertFalse(flow)
        self.assertTrue(plan["dip_flow_blocked"])
        self.assertEqual(plan["orders"][0]["action"], "hold_position")

    # ------------------------------------------------------------------
    # 3. Industry deduplication & cascade + MA20 slope filter + 510300 stays cash
    # ------------------------------------------------------------------
    def test_03_industry_dedup_cascade_ma20_and_benchmark_cash(self) -> None:
        days = _sessions_ending("2026-12-25", 42)  # Friday (week-last session)
        target_day = "2026-12-28"

        # Case A: 588170 (#1 半导体) and 512480 (#2 半导体) top the ranking -> take 588170, skip 512480, cascade to 515980 (人工智能)
        bars_a = {
            "588170": _ramp_bars("588170", days, start=1.000, step=0.008),  # highest 20d ret
            "512480": _ramp_bars("512480", days, start=1.000, step=0.006),  # #2, same industry (半导体)
            "515980": _ramp_bars("515980", days, start=1.000, step=0.004),  # #3, 人工智能
            "562500": _ramp_bars("562500", days, start=1.000, step=0.003),  # #4, 机器人
            "510300": _ramp_bars("510300", days, start=1.000, step=0.001),  # benchmark
        }
        sel_a = q6.select_q006_weekly_candidates(bars_a)
        self.assertEqual(sel_a["selected"], ["588170", "515980"])
        self.assertEqual(sel_a["skipped_same_industry"], [{"code": "512480", "industry": "半导体"}])

        plans_a = q6.compute_q006_plans(
            states_by_code=q6.initial_q006_states(days[-1]),
            bars_by_code=bars_a,
            target_day=target_day,
        )
        self.assertEqual(plans_a["588170"]["orders"][0]["action"], "open_buy")
        self.assertEqual(plans_a["515980"]["orders"][0]["action"], "open_buy")
        self.assertEqual(plans_a["512480"]["orders"][0]["action"], "hold_flat")
        self.assertEqual(plans_a["562500"]["orders"][0]["action"], "hold_flat")
        self.assertEqual(plans_a["510300"]["orders"][0]["action"], "hold_flat")

        # Case B: Top semiconductor (588170) fails MA20 slope filter (`ma20 < ma20_prev * 0.998`) -> skipped, 512480 takes 半导体
        bars_b = {c: list(v) for c, v in bars_a.items()}
        # Force 588170 to have falling MA20 (> 0.2% drop) while mocking Q005 qualified=True to verify Q006's extra MA20 gate
        falling_588 = _flat_bars("588170", days, price=1.000)
        falling_588[-21] = _bar("588170", days[-21], 1.500, 1.500, 1.500, 1.500)
        bars_b["588170"] = falling_588
        ind_fall = pf._compute_indicators(falling_588)
        self.assertLess(ind_fall["ma20"], ind_fall["ma20_prev"] * q6.MA20_SLOPE_TOL)
        fake_ranking = {
            "signal_day": days[-1],
            "bench_ret20": 0.01,
            "selected": ["588170", "512480"],
            "ranked": [
                {"code": "588170", "close": 1.0, "ma40": 0.9, "ret20": 0.20, "bench_ret20": 0.01, "qualified": True},
                {"code": "512480", "close": 1.2, "ma40": 1.1, "ret20": 0.15, "bench_ret20": 0.01, "qualified": True},
                {"code": "515980", "close": 1.1, "ma40": 1.0, "ret20": 0.10, "bench_ret20": 0.01, "qualified": True},
                {"code": "562500", "close": 1.05, "ma40": 1.0, "ret20": 0.05, "bench_ret20": 0.01, "qualified": True},
            ],
            "by_code": {},
        }
        with mock.patch.object(q6, "rank_q005_candidates", return_value=fake_ranking):
            sel_b = q6.select_q006_weekly_candidates(bars_b)
        self.assertEqual(sel_b["selected"], ["512480", "515980"])

        # Case C: Only semiconductors qualify -> selects ONLY 1 symbol (never 2 from same industry)
        bars_c = {
            "588170": _ramp_bars("588170", days, start=1.000, step=0.008),
            "512480": _ramp_bars("512480", days, start=1.000, step=0.006),
            "515980": _flat_bars("515980", days, price=1.000),  # ret20 == 0 -> unqualified
            "562500": _flat_bars("562500", days, price=1.000),  # ret20 == 0 -> unqualified
            "510300": _ramp_bars("510300", days, start=1.000, step=0.001),
        }
        sel_c = q6.select_q006_weekly_candidates(bars_c)
        self.assertEqual(sel_c["selected"], ["588170"])
        self.assertEqual(len(sel_c["selected"]), 1)

    # ------------------------------------------------------------------
    # 4. Holiday/weekend week-last trading session detection
    # ------------------------------------------------------------------
    def test_04_holiday_weekend_week_last_session(self) -> None:
        # Labor Day: 2026-05-01 (Fri) is holiday -> Thu 2026-04-30 is week-last session
        self.assertTrue(is_week_last_session("2026-04-30"))
        self.assertFalse(is_week_last_session("2026-04-29"))
        # Dragon Boat: 2026-06-19 (Fri) is holiday -> Thu 2026-06-18 is week-last session
        self.assertTrue(is_week_last_session("2026-06-18"))
        self.assertFalse(is_week_last_session("2026-06-17"))
        # National Day: 2026-10-01..07 holiday -> Wed 2026-09-30 is week-last session
        self.assertTrue(is_week_last_session("2026-09-30"))
        self.assertFalse(is_week_last_session("2026-09-29"))
        # Regular week: Fri 2026-12-25 is week-last session, Thu 2026-12-24 is not
        self.assertTrue(is_week_last_session("2026-12-25"))
        self.assertFalse(is_week_last_session("2026-12-24"))

        # Verify compute_q006_plans opens on holiday-shortened Thu 2026-04-30, NOT on Wed 2026-04-29
        days_wed = _sessions_ending("2026-04-29", 42)
        bars_wed = {c: _ramp_bars(c, days_wed, start=1.0, step=0.005 if c == "588170" else 0.001) for c in CODES}
        plans_wed = q6.compute_q006_plans(
            states_by_code=q6.initial_q006_states(days_wed[-1]),
            bars_by_code=bars_wed,
            target_day="2026-04-30",
        )
        self.assertFalse(plans_wed["588170"]["rebalance_today"])
        self.assertEqual(plans_wed["588170"]["orders"][0]["action"], "hold_flat")

        days_thu = _sessions_ending("2026-04-30", 42)
        bars_thu = {c: _ramp_bars(c, days_thu, start=1.0, step=0.005 if c == "588170" else 0.001) for c in CODES}
        plans_thu = q6.compute_q006_plans(
            states_by_code=q6.initial_q006_states(days_thu[-1]),
            bars_by_code=bars_thu,
            target_day="2026-05-06",
        )
        self.assertTrue(plans_thu["588170"]["rebalance_today"])
        self.assertEqual(plans_thu["588170"]["orders"][0]["action"], "open_buy")

    # ------------------------------------------------------------------
    # 5. Strong (78%) vs normal (38%) initial opening sizing & no chasing on existing positions
    # ------------------------------------------------------------------
    def test_05_strong_vs_normal_sizing_and_no_chasing(self) -> None:
        days = _sessions_ending("2026-12-25", 42)  # Friday
        target_day = "2026-12-28"

        # Strong setup: close > ma20 > ma40, ma20 > ma20_prev, 510300 close > 510300 ma40
        bars_strong = {
            "588170": _ramp_bars("588170", days, start=1.000, step=0.006),
            "512480": _flat_bars("512480", days, price=1.000),
            "515980": _flat_bars("515980", days, price=1.000),
            "562500": _flat_bars("562500", days, price=1.000),
            "510300": _ramp_bars("510300", days, start=1.000, step=0.001),
        }
        plans_strong = q6.compute_q006_plans(
            states_by_code=q6.initial_q006_states(days[-1]),
            bars_by_code=bars_strong,
            target_day=target_day,
        )
        od_strong = plans_strong["588170"]["orders"][0]
        self.assertEqual(od_strong["action"], "open_buy")
        self.assertEqual(od_strong["entry_kind"], "strong")
        self.assertAlmostEqual(od_strong["budget_yuan"], 7800.0, places=2)

        # Budget base uses min(slot_cash, seed_cash): cash=12000 caps at 7800; cash=8000 uses 6240
        rich_states = q6.initial_q006_states(days[-1])
        rich_states["588170"] = replace(rich_states["588170"], cash=12_000.0)
        plans_rich = q6.compute_q006_plans(states_by_code=rich_states, bars_by_code=bars_strong, target_day=target_day)
        self.assertAlmostEqual(plans_rich["588170"]["orders"][0]["budget_yuan"], 7800.0, places=2)

        poor_states = q6.initial_q006_states(days[-1])
        poor_states["588170"] = replace(poor_states["588170"], cash=8_000.0)
        plans_poor = q6.compute_q006_plans(states_by_code=poor_states, bars_by_code=bars_strong, target_day=target_day)
        self.assertAlmostEqual(plans_poor["588170"]["orders"][0]["budget_yuan"], 6240.0, places=2)

        # Normal setup 1: 510300 close <= 510300 ma40 -> drops from 78% to 38%
        bars_weak_bench = {
            **bars_strong,
            "510300": _ramp_bars("510300", days, start=1.100, step=-0.001),
        }
        plans_norm1 = q6.compute_q006_plans(
            states_by_code=q6.initial_q006_states(days[-1]),
            bars_by_code=bars_weak_bench,
            target_day=target_day,
        )
        od_norm1 = plans_norm1["588170"]["orders"][0]
        self.assertEqual(od_norm1["action"], "open_buy")
        self.assertEqual(od_norm1["entry_kind"], "normal")
        self.assertAlmostEqual(od_norm1["budget_yuan"], 3800.0, places=2)

        # Normal setup 2: 588170 close > ma40 and close > ma20, but ma20 <= ma40 (V-rebound) -> 38%
        v_series = []
        for i, d in enumerate(days):
            if i < 21:
                p = 1.200
            elif i < 40:
                p = 0.900
            else:
                p = 1.300  # close=1.30 > ma40(~1.07), ret20=1.30/0.90>0, ma20(~0.94) < ma40(~1.07)!
            v_series.append(_bar("588170", d, p, p, p, p))
        bars_v = {**bars_strong, "588170": v_series}
        ind_v = pf._compute_indicators(v_series)
        self.assertGreater(ind_v["prev_c"], ind_v["ma40"])
        self.assertLessEqual(ind_v["ma20"], ind_v["ma40"])
        plans_norm2 = q6.compute_q006_plans(
            states_by_code=q6.initial_q006_states(days[-1]),
            bars_by_code=bars_v,
            target_day=target_day,
        )
        od_norm2 = plans_norm2["588170"]["orders"][0]
        self.assertEqual(od_norm2["action"], "open_buy")
        self.assertEqual(od_norm2["entry_kind"], "normal")
        self.assertAlmostEqual(od_norm2["budget_yuan"], 3800.0, places=2)

        # No chasing on existing position: already holding 38% normal position when strong condition holds -> NO open_buy
        held_states = q6.initial_q006_states(days[-1])
        held_states["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3000, "buy_price": 1.20, "buy_fee": 0.36, "cost_yuan": 3600.36, "buy_day": days[-5]},),
            position_peak=1.25,
            used_dip_tiers=(0, 1),
        )
        plans_held = q6.compute_q006_plans(states_by_code=held_states, bars_by_code=bars_strong, target_day=target_day)
        self.assertEqual(plans_held["588170"]["orders"][0]["action"], "hold_position")

    # ------------------------------------------------------------------
    # 6. Gap-up open causing cash or cost-basis cap breach -> whole order canceled (not resized)
    # ------------------------------------------------------------------
    def test_06_gap_up_cash_and_cost_cap_cancels_whole_order(self) -> None:
        days = _sessions_ending("2026-12-25", 42)  # Friday
        target_day = "2026-12-28"
        bars = {
            "588170": _ramp_bars("588170", days, start=1.000, step=0.005),  # last close = 1.205
            "512480": _flat_bars("512480", days, price=1.000),
            "515980": _flat_bars("515980", days, price=1.000),
            "562500": _flat_bars("562500", days, price=1.000),
            "510300": _ramp_bars("510300", days, start=1.000, step=0.001),
        }
        prev_c = bars["588170"][-1].close
        gap_open = round(prev_c * 1.06, 3)  # +6% gap-up (not limit-up for 588170)
        target_bars_gap = {
            c: _bar(c, target_day, gap_open if c == "588170" else 1.0, (gap_open + 0.01) if c == "588170" else 1.01, (gap_open - 0.01) if c == "588170" else 0.99, gap_open if c == "588170" else 1.0)
            for c in CODES
        }

        # (a) Slot cost-basis cap breach -> whole order canceled, NOT resized
        states = q6.initial_q006_states(days[-1])
        plans_a = q6.compute_q006_plans(
            states_by_code=states, bars_by_code=bars, target_day=target_day, slot_cost_cap=7800.0
        )
        planned_qty = plans_a["588170"]["orders"][0]["shares"]
        self.assertGreater(planned_qty, 0)
        res_a = q6.settle_q006_sessions(
            states_by_code=states,
            bars_before_by_code=bars,
            target_bars_by_code=target_bars_gap,
            recorded_plans=plans_a,
            slot_cost_cap=7800.0,
        )
        self.assertEqual(res_a["states"]["588170"].total_shares(), 0)
        self.assertEqual(res_a["states"]["588170"].cash, 10_000.0)
        self.assertEqual(res_a["plan_outcomes"]["588170"]["status"], "cancelled")
        self.assertIn("单格成本超上限", res_a["plan_outcomes"]["588170"]["unfilled_reason"])

        # (b) Portfolio cost-basis cap breach -> whole order canceled, NOT resized
        states_b = q6.initial_q006_states(days[-1])
        # Slot 515980 already holds 10,000 cost (and stays selected so it does not exit)
        bars_b = {**bars, "515980": _ramp_bars("515980", days, start=1.000, step=0.004)}
        states_b["515980"] = q6.Q006SlotState(
            code="515980",
            as_of_day=days[-1],
            cash=0.0,
            lots=({"kind": "open", "entry_kind": "strong", "tier": None, "shares": 8500, "buy_price": 1.176, "buy_fee": 1.0, "cost_yuan": 9997.0, "buy_day": days[-5]},),
            position_peak=1.20,
            used_dip_tiers=(0, 1),
        )
        plans_b = q6.compute_q006_plans(
            states_by_code=states_b, bars_by_code=bars_b, target_day=target_day, portfolio_cost_cap=17_700.0
        )
        self.assertEqual(plans_b["588170"]["orders"][0]["action"], "open_buy")
        res_b = q6.settle_q006_sessions(
            states_by_code=states_b,
            bars_before_by_code=bars_b,
            target_bars_by_code=target_bars_gap,
            recorded_plans=plans_b,
            portfolio_cost_cap=17_700.0,
        )
        self.assertEqual(res_b["states"]["588170"].total_shares(), 0)
        self.assertEqual(res_b["plan_outcomes"]["588170"]["status"], "cancelled")
        self.assertIn("组合成本超上限", res_b["plan_outcomes"]["588170"]["unfilled_reason"])

        # (c) Cash breach on gap-up -> whole order canceled, NOT resized
        with mock.patch.object(q6, "STRONG_OPEN_PCT", 0.98):
            plans_c = q6.compute_q006_plans(states_by_code=states, bars_by_code=bars, target_day=target_day)
            res_c = q6.settle_q006_sessions(
                states_by_code=states,
                bars_before_by_code=bars,
                target_bars_by_code=target_bars_gap,
                recorded_plans=plans_c,
            )
        self.assertEqual(res_c["states"]["588170"].total_shares(), 0)
        self.assertEqual(res_c["states"]["588170"].cash, 10_000.0)
        self.assertEqual(res_c["plan_outcomes"]["588170"]["status"], "cancelled")
        self.assertIn("现金不足", res_c["plan_outcomes"]["588170"]["unfilled_reason"])

        # (d) Gap-down open does NOT resize quantity upward — fills exact predetermined shares
        gap_down = round(prev_c * 0.96, 3)
        target_bars_down = {
            c: _bar(c, target_day, gap_down if c == "588170" else 1.0, (gap_down + 0.01) if c == "588170" else 1.01, (gap_down - 0.01) if c == "588170" else 0.99, gap_down if c == "588170" else 1.0)
            for c in CODES
        }
        res_d = q6.settle_q006_sessions(
            states_by_code=states,
            bars_before_by_code=bars,
            target_bars_by_code=target_bars_down,
            recorded_plans=plans_a,
            slot_cost_cap=7800.0,
        )
        self.assertEqual(res_d["states"]["588170"].total_shares(), planned_qty)

    # ------------------------------------------------------------------
    # 7. Dip limit-buy: touch-without-penetration, shallowest tier, max 1 fill/tier/cycle, reset after full exit
    # ------------------------------------------------------------------
    def test_07_dip_limit_buy_strict_penetration_tiers_and_cycle_reset(self) -> None:
        days = _sessions_ending("2026-12-25", 47)  # days[-6]..days[-1] span a full week
        # Use non-rebalance days for dip tests: days[41]..days[44] (Mon..Thu)
        # Ensure days[41]..days[44] are NOT week-last sessions
        work_days = _sessions_ending("2026-12-24", 46)  # last 4 days: Mon 12-21, Tue 12-22, Wed 12-23, Thu 12-24
        for d in work_days[-4:]:
            self.assertFalse(is_week_last_session(d))

        # Construct 588170: first 25 bars at 1.000, then 16 bars around 1.250 with a 20d high of 1.300,
        # close at 1.220 (> ma40 ~ 1.11, and > trailing stop 1.300*0.90=1.170).
        # Tier 1 (-8% of 1.300) = 1.196; Tier 2 (-12% of 1.300) = 1.144.
        bars_588 = []
        for i, d in enumerate(work_days[:42]):
            if i < 25:
                p = 1.000
                bars_588.append(_bar("588170", d, p, p, p, p, sh=100_000_000.0 + i * 1000.0))
            elif i == 35:
                bars_588.append(_bar("588170", d, 1.250, 1.300, 1.240, 1.260, sh=100_000_000.0 + i * 1000.0))
            else:
                bars_588.append(_bar("588170", d, 1.220, 1.230, 1.210, 1.220, sh=100_000_000.0 + i * 1000.0))

        bars_map = {c: _flat_bars(c, work_days[:42], price=1.000) for c in CODES}
        bars_map["588170"] = bars_588

        states = q6.initial_q006_states(work_days[41])
        states["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=work_days[41],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3000, "buy_price": 1.250, "buy_fee": 0.38, "cost_yuan": 3750.38, "buy_day": work_days[36]},),
            position_peak=1.300,
            used_dip_tiers=(),
        )

        # Day 42: plan hangs Tier 1 (-8% -> 1.196)
        d42 = work_days[42]
        plans1 = q6.compute_q006_plans(states_by_code=states, bars_by_code=bars_map, target_day=d42)
        od1 = plans1["588170"]["orders"][0]
        self.assertEqual(od1["action"], "limit_buy")
        self.assertEqual(od1["tier"], 0)
        self.assertAlmostEqual(od1["price"], 1.196, places=3)
        self.assertLessEqual(od1["budget_yuan"], 2000.0)

        # Touch WITHOUT penetration (low == 1.196, open == 1.210) -> MUST NOT FILL!
        target_touch = {c: _bar(c, d42, 1.0, 1.0, 1.0, 1.0) for c in CODES}
        target_touch["588170"] = _bar("588170", d42, 1.210, 1.220, 1.196, 1.215, sh=100_042_000.0)
        res_touch = q6.settle_q006_sessions(
            states_by_code=states, bars_before_by_code=bars_map, target_bars_by_code=target_touch, recorded_plans=plans1
        )
        self.assertEqual(res_touch["plan_outcomes"]["588170"]["status"], "unfilled")
        self.assertIn("未穿透1跳", res_touch["plan_outcomes"]["588170"]["unfilled_reason"])
        self.assertEqual(res_touch["states"]["588170"].used_dip_tiers, ())

        # Day 43: Strict 1-tick penetration (low == 1.195 == limit - 0.001) -> FILLS Tier 1 ONLY (even if low crosses Tier 2!)
        bars_map_43 = {c: bars_map[c] + [target_touch[c]] for c in CODES}
        d43 = work_days[43]
        plans2 = q6.compute_q006_plans(states_by_code=res_touch["states"], bars_by_code=bars_map_43, target_day=d43)
        self.assertEqual(plans2["588170"]["orders"][0]["tier"], 0)
        target_fill1 = {c: _bar(c, d43, 1.0, 1.0, 1.0, 1.0) for c in CODES}
        target_fill1["588170"] = _bar("588170", d43, 1.210, 1.215, 1.100, 1.205, sh=100_043_000.0)
        res_fill1 = q6.settle_q006_sessions(
            states_by_code=res_touch["states"], bars_before_by_code=bars_map_43, target_bars_by_code=target_fill1, recorded_plans=plans2
        )
        self.assertEqual(res_fill1["plan_outcomes"]["588170"]["status"], "filled")
        self.assertEqual(len(res_fill1["fills_by_code"]["588170"]), 1)
        self.assertAlmostEqual(res_fill1["fills_by_code"]["588170"][0]["price"], 1.196, places=3)
        self.assertEqual(res_fill1["states"]["588170"].used_dip_tiers, (0,))

        # Day 44: Shallowest UNFILLED tier is now Tier 2 (-12% -> 1.144). Also check min(prev_c, tier_price):
        # If prev_c is 1.180 (> ma40), min(1.180, 1.144) = 1.144. And test prev_c < tier_price separately below.
        bars_map_44 = {c: bars_map_43[c] + [target_fill1[c]] for c in CODES}
        d44 = work_days[44]
        plans3 = q6.compute_q006_plans(states_by_code=res_fill1["states"], bars_by_code=bars_map_44, target_day=d44)
        od3 = plans3["588170"]["orders"][0]
        self.assertEqual(od3["action"], "limit_buy")
        self.assertEqual(od3["tier"], 1)
        self.assertAlmostEqual(od3["price"], 1.144, places=3)

        target_fill2 = {c: _bar(c, d44, 1.0, 1.0, 1.0, 1.0) for c in CODES}
        target_fill2["588170"] = _bar("588170", d44, 1.190, 1.195, 1.143, 1.190, sh=100_044_000.0)
        res_fill2 = q6.settle_q006_sessions(
            states_by_code=res_fill1["states"], bars_before_by_code=bars_map_44, target_bars_by_code=target_fill2, recorded_plans=plans3
        )
        self.assertEqual(res_fill2["plan_outcomes"]["588170"]["status"], "filled")
        self.assertEqual(res_fill2["states"]["588170"].used_dip_tiers, (0, 1))

        # Day 45: Both tiers used -> max 1 fill per tier per holding cycle -> hold_position (NO more dip orders)
        bars_map_45 = {c: bars_map_44[c] + [target_fill2[c]] for c in CODES}
        d45 = work_days[45]
        plans4 = q6.compute_q006_plans(states_by_code=res_fill2["states"], bars_by_code=bars_map_45, target_day=d45)
        self.assertEqual(plans4["588170"]["orders"][0]["action"], "hold_position")

        # Verify limit_p = min(prev_c, ref_high * (1 - dd)) when prev_c is ALREADY below ref_high * 0.92
        low_close_bars = {c: list(v) for c, v in bars_map.items()}
        low_close_bars["588170"][-1] = _bar("588170", work_days[41], 1.185, 1.190, 1.180, 1.185, sh=100_041_000.0)
        plans_cap = q6.compute_q006_plans(states_by_code=states, bars_by_code=low_close_bars, target_day=d42)
        self.assertEqual(plans_cap["588170"]["orders"][0]["action"], "limit_buy")
        self.assertAlmostEqual(plans_cap["588170"]["orders"][0]["price"], 1.185, places=3)  # capped at T close!

        # Verify NO dip limit-buy when prev_c <= ma40 on a non-rebalance day (even with flow confirmed & unused tiers)
        non_rebal_days = work_days[1:43]  # ends on Mon 2026-12-21 (not week-last)
        self.assertFalse(is_week_last_session(non_rebal_days[-1]))
        below_ma40_bars = {c: _flat_bars(c, non_rebal_days, price=1.000) for c in CODES}
        below_ma40_bars["588170"] = _flat_bars("588170", non_rebal_days, price=1.220, shares=100_000_000.0)
        # Ensure flow passes (T-1 > T-2) and close == ma40 (not > ma40), no trailing stop, non-rebalance day
        below_ma40_bars["588170"][-2] = replace(below_ma40_bars["588170"][-2], shares=101_000_000.0)
        plans_below = q6.compute_q006_plans(
            states_by_code={**states, "588170": replace(states["588170"], as_of_day=non_rebal_days[-1], position_peak=1.220)},
            bars_by_code=below_ma40_bars,
            target_day=d43,
        )
        self.assertEqual(plans_below["588170"]["orders"][0]["action"], "hold_position")

        # Verify reset after full exit: trigger trailing stop -> exit -> used_dip_tiers resets to ()
        crash_bars = {c: list(v) for c, v in bars_map_45.items()}
        crash_bars["588170"][-1] = _bar("588170", work_days[44], 1.050, 1.060, 1.040, 1.050, sh=100_044_000.0)
        plans_exit = q6.compute_q006_plans(states_by_code=res_fill2["states"], bars_by_code=crash_bars, target_day=d45)
        self.assertEqual(plans_exit["588170"]["orders"][0]["action"], "open_sell")
        target_exit = {c: _bar(c, d45, 1.050 if c == "588170" else 1.0, 1.060 if c == "588170" else 1.0, 1.040 if c == "588170" else 1.0, 1.050 if c == "588170" else 1.0) for c in CODES}
        res_exit = q6.settle_q006_sessions(
            states_by_code=res_fill2["states"], bars_before_by_code=crash_bars, target_bars_by_code=target_exit, recorded_plans=plans_exit
        )
        self.assertEqual(res_exit["states"]["588170"].total_shares(), 0)
        self.assertEqual(res_exit["states"]["588170"].used_dip_tiers, ())
        self.assertEqual(res_exit["states"]["588170"].position_peak, 0.0)

    # ------------------------------------------------------------------
    # 8. Exit priority over same-symbol buys; daily trailing/MA40-break exits vs weekly drop-out
    # ------------------------------------------------------------------
    def test_08_exit_priority_and_daily_vs_weekly_exits(self) -> None:
        # (a) Mid-week (Thu 2026-12-24): weekly rank drop does NOT exit, but trailing stop and MA40-break DO exit
        days_thu = _sessions_ending("2026-12-24", 42)
        self.assertFalse(is_week_last_session(days_thu[-1]))
        target_fri = "2026-12-25"

        # Held 588170 lags 510300 (would drop out on a rebalance day) but stays above MA40 & above trailing stop -> HOLD
        bars_mid = {
            "588170": _ramp_bars("588170", days_thu, start=1.000, step=0.001),
            "512480": _ramp_bars("512480", days_thu, start=1.000, step=0.005),
            "515980": _ramp_bars("515980", days_thu, start=1.000, step=0.004),
            "562500": _flat_bars("562500", days_thu, price=1.000),
            "510300": _ramp_bars("510300", days_thu, start=1.000, step=0.002),  # beats 588170
        }
        held = q6.initial_q006_states(days_thu[-1])
        held["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=days_thu[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3500, "buy_price": 1.02, "buy_fee": 0.36, "cost_yuan": 3570.36, "buy_day": days_thu[-10]},),
            position_peak=1.05,
        )
        plans_hold = q6.compute_q006_plans(states_by_code=held, bars_by_code=bars_mid, target_day=target_fri)
        self.assertNotEqual(plans_hold["588170"]["orders"][0]["action"], "open_sell")

        # (b) Daily trailing stop overrides dip-buy eligibility even when close > ma40 and flow is confirmed!
        held_trail = dict(held)
        held_trail["588170"] = replace(held["588170"], position_peak=1.30)  # close ~1.041 < 1.30 * 0.90 = 1.17
        plans_trail = q6.compute_q006_plans(states_by_code=held_trail, bars_by_code=bars_mid, target_day=target_fri)
        self.assertEqual(len(plans_trail["588170"]["orders"]), 1)
        self.assertEqual(plans_trail["588170"]["orders"][0]["action"], "open_sell")
        self.assertIn("trailing_stop", plans_trail["588170"]["exit_triggers"])

        # (c) Daily MA40-break requires BOTH `close < ma40 * 0.98` AND `ma20 < ma20_prev`
        bars_ma = {c: _flat_bars(c, days_thu, price=1.000) for c in CODES}
        # Build 588170 with close = 0.970 (< ma40*0.98) and ma20 < ma20_prev (falling)
        s_ma = _flat_bars("588170", days_thu, price=1.000)
        s_ma[-1] = _bar("588170", days_thu[-1], 0.975, 0.980, 0.965, 0.970)
        bars_ma["588170"] = s_ma
        held_ma = dict(held)
        held_ma["588170"] = replace(held["588170"], position_peak=1.00)  # 0.970 > 0.90 -> NO trailing stop
        plans_ma = q6.compute_q006_plans(states_by_code=held_ma, bars_by_code=bars_ma, target_day=target_fri)
        self.assertEqual(plans_ma["588170"]["orders"][0]["action"], "open_sell")
        self.assertEqual(plans_ma["588170"]["exit_triggers"], ["ma40_break"])

        # If close < ma40 * 0.98 BUT ma20 >= ma20_prev (because bar[-21] was lower than bar[-1]), MA40-break must NOT trigger!
        s_ma_rising = list(s_ma)
        s_ma_rising[-21] = _bar("588170", days_thu[-21], 0.950, 0.950, 0.950, 0.950)
        bars_ma_rising = {**bars_ma, "588170": s_ma_rising}
        ind_r = pf._compute_indicators(s_ma_rising)
        self.assertLess(ind_r["prev_c"], ind_r["ma40"] * 0.98)
        self.assertGreaterEqual(ind_r["ma20"], ind_r["ma20_prev"])
        plans_ma_no = q6.compute_q006_plans(states_by_code=held_ma, bars_by_code=bars_ma_rising, target_day=target_fri)
        self.assertNotEqual(plans_ma_no["588170"]["orders"][0]["action"], "open_sell")

        # (d) Weekly drop-out on Friday (2026-12-25) exits held slot even though close > ma40 & no trailing stop & flow OK
        days_fri = _sessions_ending("2026-12-25", 42)
        self.assertTrue(is_week_last_session(days_fri[-1]))
        bars_fri = {
            "588170": _ramp_bars("588170", days_fri, start=1.000, step=0.001),
            "512480": _ramp_bars("512480", days_fri, start=1.000, step=0.005),
            "515980": _ramp_bars("515980", days_fri, start=1.000, step=0.004),
            "562500": _flat_bars("562500", days_fri, price=1.000),
            "510300": _ramp_bars("510300", days_fri, start=1.000, step=0.002),
        }
        held_fri = q6.initial_q006_states(days_fri[-1])
        held_fri["588170"] = replace(held["588170"], as_of_day=days_fri[-1])
        plans_fri = q6.compute_q006_plans(states_by_code=held_fri, bars_by_code=bars_fri, target_day="2026-12-28")
        self.assertEqual(len(plans_fri["588170"]["orders"]), 1)
        self.assertEqual(plans_fri["588170"]["orders"][0]["action"], "open_sell")
        self.assertEqual(plans_fri["588170"]["exit_triggers"], ["weekly_dropout"])

    # ------------------------------------------------------------------
    # 9. Blocked exit retains position & industry/slot occupancy, blocks new entry, retries next day
    # ------------------------------------------------------------------
    def test_09_blocked_exit_retains_slot_and_industry_and_retries(self) -> None:
        days = _sessions_ending("2026-12-25", 42)  # Friday
        mon = "2026-12-28"
        tue = "2026-12-29"

        # Case A: 2-slot cap blocking. Held: 512480 (半导体) + 515980 (人工智能).
        # Friday top-2: 515980 (人工智能) + 562500 (机器人); 512480 drops out.
        bars_a = {
            "588170": _flat_bars("588170", days, price=1.000),
            "512480": _flat_bars("512480", days, price=1.000),  # drops out
            "515980": _ramp_bars("515980", days, start=1.000, step=0.005),  # stays #1
            "562500": _ramp_bars("562500", days, start=1.000, step=0.004),  # new #2
            "510300": _ramp_bars("510300", days, start=1.000, step=0.001),
        }
        states_a = q6.initial_q006_states(days[-1])
        states_a["512480"] = q6.Q006SlotState(
            code="512480", as_of_day=days[-1], cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3800, "buy_price": 1.00, "buy_fee": 0.38, "cost_yuan": 3800.38, "buy_day": days[-10]},),
            position_peak=1.00,
        )
        states_a["515980"] = q6.Q006SlotState(
            code="515980", as_of_day=days[-1], cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3000, "buy_price": 1.15, "buy_fee": 0.35, "cost_yuan": 3450.35, "buy_day": days[-10]},),
            position_peak=1.20, used_dip_tiers=(0, 1),
        )
        plans_a = q6.compute_q006_plans(states_by_code=states_a, bars_by_code=bars_a, target_day=mon)
        self.assertEqual(plans_a["512480"]["orders"][0]["action"], "open_sell")
        self.assertEqual(plans_a["562500"]["orders"][0]["action"], "open_buy")

        # Monday: 512480 is one-price limit-down locked (-10% -> 0.900)
        mon_bars_a = {c: _bar(c, mon, bars_a[c][-1].close, bars_a[c][-1].close, bars_a[c][-1].close, bars_a[c][-1].close) for c in CODES}
        mon_bars_a["512480"] = _bar("512480", mon, 0.900, 0.900, 0.900, 0.900)
        res_mon = q6.settle_q006_sessions(
            states_by_code=states_a, bars_before_by_code=bars_a, target_bars_by_code=mon_bars_a, recorded_plans=plans_a
        )
        self.assertEqual(res_mon["plan_outcomes"]["512480"]["status"], "blocked")
        self.assertEqual(res_mon["states"]["512480"].total_shares(), 3800)
        self.assertTrue(res_mon["states"]["512480"].pending_exit)
        self.assertEqual(res_mon["plan_outcomes"]["562500"]["status"], "cancelled")
        self.assertEqual(res_mon["states"]["562500"].total_shares(), 0)
        self.assertEqual(res_mon["occupied_slots"], 2)

        # Tuesday (non-rebalance): 512480 MUST retry exit; 562500 MUST NOT open mid-week
        bars_tue = {c: bars_a[c] + [mon_bars_a[c]] for c in CODES}
        plans_tue = q6.compute_q006_plans(states_by_code=res_mon["states"], bars_by_code=bars_tue, target_day=tue)
        self.assertEqual(plans_tue["512480"]["orders"][0]["action"], "open_sell")
        self.assertIn("retry_exit", plans_tue["512480"]["exit_triggers"])
        self.assertEqual(plans_tue["562500"]["orders"][0]["action"], "hold_flat")

        tue_bars = {c: _bar(c, tue, bars_tue[c][-1].close, bars_tue[c][-1].close, bars_tue[c][-1].close, bars_tue[c][-1].close) for c in CODES}
        res_tue = q6.settle_q006_sessions(
            states_by_code=res_mon["states"], bars_before_by_code=bars_tue, target_bars_by_code=tue_bars, recorded_plans=plans_tue
        )
        self.assertEqual(res_tue["plan_outcomes"]["512480"]["status"], "filled")
        self.assertEqual(res_tue["states"]["512480"].total_shares(), 0)
        self.assertFalse(res_tue["states"]["512480"].pending_exit)

        # Case B: Same-industry blocking (only 1/2 slots held: 512480 半导体; 588170 半导体 selected)
        bars_b = {
            "588170": _ramp_bars("588170", days, start=1.000, step=0.006),  # #1 半导体
            "512480": _flat_bars("512480", days, price=1.000),  # drops out
            "515980": _flat_bars("515980", days, price=1.000),
            "562500": _flat_bars("562500", days, price=1.000),
            "510300": _ramp_bars("510300", days, start=1.000, step=0.001),
        }
        states_b = q6.initial_q006_states(days[-1])
        states_b["512480"] = states_a["512480"]
        plans_b = q6.compute_q006_plans(states_by_code=states_b, bars_by_code=bars_b, target_day=mon)
        self.assertEqual(plans_b["512480"]["orders"][0]["action"], "open_sell")
        self.assertEqual(plans_b["588170"]["orders"][0]["action"], "open_buy")

        mon_bars_b = {c: _bar(c, mon, bars_b[c][-1].close, bars_b[c][-1].close, bars_b[c][-1].close, bars_b[c][-1].close) for c in CODES}
        mon_bars_b["512480"] = _bar("512480", mon, 0.900, 0.900, 0.900, 0.900)  # locked limit-down
        res_ind_blocked = q6.settle_q006_sessions(
            states_by_code=states_b, bars_before_by_code=bars_b, target_bars_by_code=mon_bars_b, recorded_plans=plans_b
        )
        self.assertEqual(res_ind_blocked["plan_outcomes"]["512480"]["status"], "blocked")
        self.assertEqual(res_ind_blocked["plan_outcomes"]["588170"]["status"], "cancelled")
        self.assertIn("同行业(半导体)", res_ind_blocked["plan_outcomes"]["588170"]["unfilled_reason"])
        self.assertEqual(res_ind_blocked["states"]["588170"].total_shares(), 0)

        # When 512480 open_sell DOES fill in Phase 1, 588170 fills in Phase 2 on the same open
        mon_bars_ok = dict(mon_bars_b)
        mon_bars_ok["512480"] = _bar("512480", mon, 0.990, 0.995, 0.985, 0.990)
        res_ind_ok = q6.settle_q006_sessions(
            states_by_code=states_b, bars_before_by_code=bars_b, target_bars_by_code=mon_bars_ok, recorded_plans=plans_b
        )
        self.assertEqual(res_ind_ok["plan_outcomes"]["512480"]["status"], "filled")
        self.assertEqual(res_ind_ok["plan_outcomes"]["588170"]["status"], "filled")
        self.assertGreater(res_ind_ok["states"]["588170"].total_shares(), 0)

    # ------------------------------------------------------------------
    # 10. Split equity & cost-basis conservation (512480 1:2 on 2026-07-03, 588170 1:3 on 2026-07-06, peak scaling)
    # ------------------------------------------------------------------
    def test_10_split_equity_cost_basis_and_peak_conservation(self) -> None:
        # Unit-level check on multi-lot state for both 1:2 and 1:3
        for code, ratio, pre_close in (("512480", 2, 2.400), ("588170", 3, 3.600)):
            st = q6.Q006SlotState(
                code=code,
                as_of_day="2026-07-02",
                cash=3200.0,
                lots=(
                    {"kind": "open", "entry_kind": "normal", "tier": None, "shares": 1200, "buy_price": pre_close, "buy_fee": 0.43, "cost_yuan": round(1200 * pre_close + 0.43, 6), "buy_day": "2026-06-29"},
                    {"kind": "dip", "tier": 0, "shares": 500, "buy_price": round(pre_close * 0.9, 3), "buy_fee": 0.16, "cost_yuan": round(500 * round(pre_close * 0.9, 3) + 0.16, 6), "buy_day": "2026-07-01"},
                ),
                position_peak=round(pre_close * 1.05, 6),
                used_dip_tiers=(0,),
            )
            post = q6.convert_q006_slot_for_split(st, ratio)
            self.assertEqual(post.total_shares(), st.total_shares() * ratio)
            self.assertAlmostEqual(post.equity_at(pre_close / ratio), st.equity_at(pre_close), places=4)
            self.assertAlmostEqual(post.open_cost_yuan(), st.open_cost_yuan(), places=6)
            self.assertAlmostEqual(post.position_peak, st.position_peak / ratio, places=5)
            self.assertEqual(post.cash, st.cash)
            for old_lot, new_lot in zip(st.lots, post.lots):
                self.assertEqual(new_lot["shares"], old_lot["shares"] * ratio)
                self.assertAlmostEqual(new_lot["buy_price"], old_lot["buy_price"] / ratio, places=5)
                self.assertEqual(new_lot["cost_yuan"], old_lot["cost_yuan"])

        # End-to-end replay_q006 across real split dates (2026-07-03 for 512480 1:2 and 2026-07-06 for 588170 1:3)
        base = date(2026, 6, 25)
        end = date(2026, 7, 10)
        warm, days = pfr._window(end, base)
        sessions = warm + days

        for active_code, ex_day, reg_day, ratio in (
            ("512480", "2026-07-03", "2026-07-02", 2),
            ("588170", "2026-07-06", "2026-07-03", 3),
        ):
            with tempfile.TemporaryDirectory() as tmp:
                db_path = Path(tmp) / "split.sqlite"

                def price_fn(c: str, d: str, i: int):
                    if c == active_code:
                        raw = round(3.0 + i * 0.015, 4)
                        p = round(raw / ratio, 4) if d >= ex_day else raw
                        vol = 2_000_000.0 * (ratio if d >= ex_day else 1.0)
                        return (round(p - 0.002, 4), round(p + 0.005, 4), round(p - 0.005, 4), p, vol)
                    p = round(1.0 + i * 0.0005, 4)
                    return (p, p, p, p, 2_000_000.0)

                def shares_fn(c: str, d: str, i: int):
                    base_sh = 1e8 + i * 1_000.0
                    if c == active_code and d >= reg_day:
                        return base_sh * ratio
                    return base_sh

                _build_synthetic_db(db_path, sessions, price_fn, shares_fn)
                out = q6.replay_q006(db_path, end, base)
                checks = [sc for sc in out["split_checks"] if sc["code"] == active_code and sc["ex_day"] == ex_day]
                self.assertEqual(len(checks), 1)
                sc = checks[0]
                self.assertTrue(sc["conserved"])
                self.assertGreater(sc["shares_before"], 0)
                self.assertEqual(sc["shares_after"], sc["shares_before"] * ratio)
                self.assertAlmostEqual(sc["equity_after"], sc["equity_before"], places=2)
                self.assertAlmostEqual(sc["cost_after"], sc["cost_before"], places=6)

                # Independent equity recomputation across the split must also match exactly
                with closing(sqlite3.connect(db_path)) as db:
                    by_code, splits = pfr._load(db, sessions)
                recomp = q6.recompute_equity_independently(
                    days=days,
                    fills=out["fills"],
                    end_closes={c: by_code[c][days[-1]].close for c in CODES},
                    splits=[{"code": c, "day": d, "ratio": r} for (c, d), r in splits.items()],
                )
                self.assertAlmostEqual(recomp["end_equity"], out["end_equity"], places=3)

    # ------------------------------------------------------------------
    # 11. Dividend non-reinvestment
    # ------------------------------------------------------------------
    def test_11_dividend_non_reinvestment(self) -> None:
        # (a) Non-zero 510300 position across 2026-01-16 (record) -> 2026-01-19 (ex_date):
        # with_dividends adds 123.0 without entering tradable cash!
        curve = {"2026-01-15": 50_000.0, "2026-01-16": 50_000.0, "2026-01-19": 49_877.0, "2026-01-27": 49_950.0}
        positions = {
            "2026-01-16": {"510300": 1000},
            "2026-01-19": {"510300": 1000},
            "2026-01-27": {"510300": 1000},
        }
        wd = pfr._with_dividends(curve, positions)
        self.assertEqual(wd["dividends"], 123.0)
        self.assertEqual(wd["equity_by_day"]["2026-01-16"], 50_000.0)
        self.assertEqual(wd["equity_by_day"]["2026-01-19"], 50_000.0)
        self.assertEqual(wd["equity_by_day"]["2026-01-27"], 50_073.0)
        # Original curve (tradable equity without dividend cash) is untouched
        self.assertEqual(curve["2026-01-19"], 49_877.0)

        recomp = q6.recompute_equity_independently(
            days=["2026-01-15", "2026-01-16", "2026-01-19", "2026-01-27"],
            fills=[{"code": "510300", "day": "2026-01-15", "side": "buy", "shares": 1000, "price": 4.000, "fee": 0.40}],
            end_closes={"588170": 1.0, "512480": 1.0, "515980": 1.0, "562500": 1.0, "510300": 3.950},
            splits=[],
        )
        # Tradable cash = 50000 - 4000.40 = 45999.60 (does NOT include 123.0 dividend!)
        self.assertAlmostEqual(recomp["end_cash"], 45_999.60, places=4)
        self.assertAlmostEqual(recomp["end_equity"], 49_949.60, places=4)
        self.assertEqual(recomp["dividends"], 123.0)
        self.assertAlmostEqual(recomp["end_equity_with_dividends"], 50_072.60, places=4)

        # (b) In Q006 replay across 2026-01-16..2026-01-27, 510300 stays 0 shares -> 0 dividends
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "div.sqlite"
            base = date(2026, 1, 14)
            end = date(2026, 1, 27)
            warm, days = pfr._window(end, base)
            sessions = warm + days

            def price_fn(c: str, _d: str, i: int):
                p = round(1.0 + i * (0.004 if c == "588170" else 0.001), 4)
                return (p, round(p + 0.005, 4), round(p - 0.005, 4), p, 2_000_000.0)

            _build_synthetic_db(db_path, sessions, price_fn)
            out = q6.replay_q006(db_path, end, base)
            self.assertEqual(out["with_dividends"]["dividends"], 0.0)
            self.assertTrue(all(d["shares"]["510300"] == 0 for d in out["daily"]))
            self.assertEqual(out["per_code_summary"]["510300"]["end_cash"], 10_000.0)
            self.assertEqual(out["end_equity_with_dividends"], out["end_equity"])

    # ------------------------------------------------------------------
    # 12. Independent equity recomputation from cash, holdings, close prices, fees, and dividends
    # ------------------------------------------------------------------
    def test_12_independent_equity_recomputation(self) -> None:
        # Hand-verified exact accounting with buys, sells, 1:2 split, 1:3 split, fees, and 510300 dividend
        days = ["2026-01-15", "2026-01-16", "2026-01-19", "2026-07-03", "2026-07-06", "2026-07-07"]
        fills = [
            {"code": "510300", "day": "2026-01-15", "side": "buy", "shares": 2000, "price": 4.000, "fee": 0.80},
            {"code": "512480", "day": "2026-01-16", "side": "buy", "shares": 1000, "price": 2.000, "fee": 0.20},
            {"code": "588170", "day": "2026-01-19", "side": "buy", "shares": 1000, "price": 3.000, "fee": 0.30},
            # After 512480 1:2 split on 2026-07-03 -> 2000 shares; sell 500 at 1.100 on 2026-07-07
            {"code": "512480", "day": "2026-07-07", "side": "sell", "shares": 500, "price": 1.100, "fee": 0.10},
        ]
        splits = [
            {"code": "512480", "day": "2026-07-03", "ratio": 2},
            {"code": "588170", "day": "2026-07-06", "ratio": 3},
        ]
        end_closes = {"588170": 1.200, "512480": 1.150, "515980": 1.000, "562500": 1.000, "510300": 4.100}

        rec = q6.recompute_equity_independently(days=days, fills=fills, end_closes=end_closes, splits=splits)
        # Cash = 50000 - (8000+0.8) - (2000+0.2) - (3000+0.3) + (550-0.1) = 37548.60
        expected_cash = 50_000.0 - 8000.80 - 2000.20 - 3000.30 + 549.90
        # Shares: 510300=2000, 512480=1500, 588170=3000
        expected_mv = 2000 * 4.100 + 1500 * 1.150 + 3000 * 1.200
        expected_eq = expected_cash + expected_mv
        expected_div = round(2000 * 0.123, 2)  # 246.00
        self.assertAlmostEqual(rec["end_cash"], expected_cash, places=4)
        self.assertEqual(rec["end_shares"], {"588170": 3000, "512480": 1500, "515980": 0, "562500": 0, "510300": 2000})
        self.assertAlmostEqual(rec["end_market_value"], expected_mv, places=4)
        self.assertAlmostEqual(rec["end_equity"], expected_eq, places=4)
        self.assertAlmostEqual(rec["dividends"], expected_div, places=2)
        self.assertAlmostEqual(rec["end_equity_with_dividends"], expected_eq + expected_div, places=4)
        self.assertAlmostEqual(rec["total_fees"], 1.40, places=2)
        self.assertEqual(rec["trade_count"], 4)

        # Also verify end-to-end replay_q006 matches recompute_equity_independently across opens, dips, and exits
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "recomp.sqlite"
            base = date(2026, 11, 20)
            end = date(2026, 12, 25)
            warm, r_days = pfr._window(end, base)
            sessions = warm + r_days

            def price_fn(c: str, _d: str, i: int):
                if c == "588170":
                    # Rise through warmup + first week, dip sharply mid-run, then fall to trigger exit
                    if i < 50:
                        close = round(1.0 + i * 0.008, 4)
                        return (round(close - 0.002, 4), round(close + 0.008, 4), round(close - 0.015, 4), close, 2_000_000.0)
                    elif i < 56:
                        close = round(1.40 - (i - 49) * 0.025, 4)
                        return (round(close + 0.01, 4), round(close + 0.015, 4), round(close - 0.05, 4), close, 2_000_000.0)
                    else:
                        close = round(1.15 - (i - 55) * 0.01, 4)
                        return (close, round(close + 0.005, 4), round(close - 0.005, 4), close, 2_000_000.0)
                p = round(1.0 + i * 0.0005, 4)
                return (p, round(p + 0.004, 4), round(p - 0.004, 4), p, 2_000_000.0)

            _build_synthetic_db(db_path, sessions, price_fn)
            out = q6.replay_q006(db_path, end, base)
            self.assertGreater(out["trade_count"], 0)
            with closing(sqlite3.connect(db_path)) as db:
                by_code, splits = pfr._load(db, sessions)
            rec_e2e = q6.recompute_equity_independently(
                days=r_days,
                fills=out["fills"],
                end_closes={c: by_code[c][r_days[-1]].close for c in CODES},
                splits=[{"code": c, "day": d, "ratio": r} for (c, d), r in splits.items()],
            )
            self.assertAlmostEqual(rec_e2e["end_equity"], out["end_equity"], places=3)
            self.assertAlmostEqual(rec_e2e["end_equity_with_dividends"], out["end_equity_with_dividends"], places=3)
            self.assertAlmostEqual(rec_e2e["total_fees"], out["fees"], places=2)
            self.assertEqual(rec_e2e["trade_count"], out["trade_count"])

    # ------------------------------------------------------------------
    # 13. Input SHA-256 verification fail-closed & rules determinism
    # ------------------------------------------------------------------
    def test_13_verify_input_hashes_and_rules_determinism(self) -> None:
        r1 = q6.q006_rules_definition()
        r2 = q6.q006_rules_definition()
        self.assertEqual(r1["rules_sha256"], r2["rules_sha256"])

        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            f1 = folder / "a.txt"
            f1.write_text("hello", encoding="utf-8")
            sha = hashlib.sha256(b"hello").hexdigest()
            ok = q6.verify_input_hashes(folder, {"a.txt": sha})
            self.assertTrue(ok["all_ok"])

            with self.assertRaisesRegex(ValueError, "mismatch"):
                q6.verify_input_hashes(folder, {"a.txt": "0" * 64})
            with self.assertRaisesRegex(ValueError, "missing"):
                q6.verify_input_hashes(folder, {"missing.txt": sha})
            with self.assertRaisesRegex(ValueError, "拒绝写入"):
                q6.run_full_study(folder, folder)


if __name__ == "__main__":
    unittest.main()
