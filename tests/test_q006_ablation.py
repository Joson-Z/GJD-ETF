"""Offline unit tests for Q006 v1 ablation, counterfactual, and stability engine."""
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

from etf_monitor.calendar import official_days
from etf_monitor.quotes import classify_security
from tools import paper_forward as pf
from tools import paper_forward_replay as pfr
from tools import q006_ablation as qa
from tools import q006_replay as q6
from tools.splits import OhlcvBar

CODES = q6.CODES
INPUT_DIR = Path("data/pf-release-20261226")
Q006_DIR = Path("data/q006-v1")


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
        out.append(
            _bar(
                code,
                d,
                round(c - 0.002, 4),
                round(c + 0.005, 4),
                round(c - 0.005, 4),
                c,
                shares_start + i * shares_step,
            )
        )
    return out


def _build_synthetic_db(db_path: Path, sessions: list[str], price_fn, shares_fn=None) -> None:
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


class Q006AblationTests(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1. Exact baseline match to q006_replay.replay_q006 & replay-1y-q006.json
    # ------------------------------------------------------------------
    def test_strict_window_rejects_partial_and_corrupt_random_audit(self):
        self.assertFalse(qa.strict_window_verified({}))
        audit = dict(fractional_share_violations=0, close_fallback_count=0,
                     all_cash_conserved=True, max_slot_cost_yuan_observed=10000,
                     max_portfolio_cost_yuan_observed=20000)
        identity = dict(return_distortion_pp=0, mdd_distortion_pp=0, cash_conserved=True,
                        fractional_share_violations=0, close_fallback_count=0)
        result = dict(identity_strict_check=identity, random_timing_and_selection={"execution_audit": audit},
                      matched_timing_random_selection={"execution_audit": audit})
        w = {"strict_matched_random": {"Q006_v1": result, "Q006_Lite_A1_no_dip": result}}
        self.assertTrue(qa.strict_window_verified(w))
        for key, bad in (("all_cash_conserved", False), ("max_portfolio_cost_yuan_observed", 20001),
                         ("fractional_share_violations", 1), ("close_fallback_count", 1)):
            old = audit[key]
            audit[key] = bad
            self.assertFalse(qa.strict_window_verified(w))
            audit[key] = old
        identity["mdd_distortion_pp"] = 0.01
        self.assertFalse(qa.strict_window_verified(w))

    def test_01_baseline_exact_match_synthetic_and_real(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "history.sqlite"
            base = date(2026, 11, 20)
            end = date(2026, 12, 25)
            warm, days = pfr._window(end, base)
            sessions = warm + days

            slopes = {"588170": 0.005, "512480": 0.004, "515980": 0.003, "562500": 0.001, "510300": 0.0005}

            def price_fn(c: str, _day: str, i: int):
                step = slopes.get(c, 0.0005)
                close = round(1.0 + i * step, 4)
                # Inject a dip midway so dip orders also exercise
                low = round(close * 0.88, 4) if (i % 7 == 0 and c == "588170") else round(close - 0.005, 4)
                return (round(close - 0.002, 4), round(close + 0.01, 4), low, close, 2_000_000.0)

            _build_synthetic_db(db_path, sessions, price_fn)
            direct = q6.replay_q006(db_path, end, base)
            ab_base = qa.replay_q006_ablation(db_path, end, base, config=qa.BASELINE_CONFIG)
            self.assertEqual(ab_base["daily"], direct["daily"])
            self.assertEqual(ab_base["fills"], direct["fills"])
            self.assertEqual(ab_base["plan_records"], direct["plan_records"])
            self.assertEqual(ab_base["order_stats"], direct["order_stats"])
            self.assertEqual(ab_base["per_code_summary"], direct["per_code_summary"])
            self.assertEqual(ab_base["with_dividends"], direct["with_dividends"])
            self.assertEqual(ab_base["end_equity"], direct["end_equity"])

        # Real fixed snapshot exact match against both replay_q006 and replay-1y-q006.json
        if (INPUT_DIR / "history.sqlite").is_file() and (Q006_DIR / "replay-1y-q006.json").is_file():
            pre = q6.verify_input_hashes(INPUT_DIR)
            self.assertTrue(pre["all_ok"])
            ref_1y = json.loads((Q006_DIR / "replay-1y-q006.json").read_text(encoding="utf-8"))
            direct_1y = q6.replay_q006(INPUT_DIR / "history.sqlite", qa.FULL_YEAR_END, qa.FULL_YEAR_BASE)
            ab_1y = qa.replay_q006_ablation(
                INPUT_DIR / "history.sqlite", qa.FULL_YEAR_END, qa.FULL_YEAR_BASE, config=qa.BASELINE_CONFIG
            )
            chk = qa.verify_baseline_matches_artifact(
                ab_1y, ref_1y["strategies"][q6.Q006_STRATEGY_ID], direct_1y
            )
            self.assertTrue(chk["matched"])
            post = q6.verify_input_hashes(INPUT_DIR)
            self.assertTrue(post["all_ok"])

    # ------------------------------------------------------------------
    # 2. Zero-lookahead future bar perturbation invariance across ALL ablation variants
    # ------------------------------------------------------------------
    def test_02_zero_lookahead_all_ablation_variants(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "history.sqlite"
            base = date(2026, 12, 4)
            end = date(2026, 12, 25)
            warm, days = pfr._window(end, base)
            sessions = warm + days
            mid_idx = 5
            mid_end = date.fromisoformat(days[mid_idx])

            slopes = {"588170": 0.004, "512480": 0.0035, "515980": 0.0025, "562500": 0.001, "510300": 0.0005}

            def price_fn(c: str, _day: str, i: int):
                step = slopes.get(c, 0.0005)
                close = round(1.0 + i * step, 4)
                return (round(close - 0.002, 4), round(close + 0.008, 4), round(close - 0.008, 4), close, 2_000_000.0)

            _build_synthetic_db(db_path, sessions, price_fn)
            sha_before = hashlib.sha256(db_path.read_bytes()).hexdigest()

            prefixes = {
                cfg.name: qa.replay_q006_ablation(db_path, mid_end, base, config=cfg)
                for cfg in qa.CORE_ABLATION_CONFIGS
            }
            self.assertEqual(hashlib.sha256(db_path.read_bytes()).hexdigest(), sha_before)

            # Violently mutate future prices, shares, and articles strictly after mid_end
            with closing(sqlite3.connect(db_path)) as db, db:
                db.execute(
                    "UPDATE daily SET open=close*1.12, high=close*1.18, low=close*0.85, close=close*1.09 WHERE day>?",
                    (str(mid_end),),
                )
                db.execute("UPDATE units SET shares=shares*0.4 WHERE day>?", (str(mid_end),))
                body = json.dumps(["http://example.com/future", days[mid_idx], "增持ETF", "huijin"])
                db.execute(
                    "INSERT INTO input_versions VALUES(1,'articles',?,?)",
                    (str(mid_end) + "T07:05:00+00:00", body),
                )

            for cfg in qa.CORE_ABLATION_CONFIGS:
                full = qa.replay_q006_ablation(db_path, end, base, config=cfg)
                pref = prefixes[cfg.name]
                self.assertEqual(pref["daily"], full["daily"][: mid_idx + 1], f"{cfg.name} daily drifted")
                pref_plans = [p for p in pref["plan_records"] if p["target_day"] <= str(mid_end)]
                full_plans = [p for p in full["plan_records"] if p["target_day"] <= str(mid_end)]
                self.assertEqual(pref_plans, full_plans, f"{cfg.name} plans drifted")
                self.assertTrue(all(f["day"] > f["signal_day"] for f in full["fills"]), f"{cfg.name} fill<=signal")

    # ------------------------------------------------------------------
    # 3. Ablation isolation: A1_no_dip alters ONLY dip limit-buys
    # ------------------------------------------------------------------
    def test_03_isolation_a1_no_dip(self) -> None:
        a1 = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A1_no_dip")
        # Non-rebalance day with held slot above MA40 & flow confirmed
        days = _sessions_ending("2026-12-24", 42)
        bars = {c: _flat_bars(c, days, price=1.000) for c in CODES}
        bars["588170"] = _ramp_bars("588170", days, start=1.000, step=0.002, shares_start=1e8, shares_step=50_000.0)
        states = q6.initial_q006_states(days[-1])
        states["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3500, "buy_price": 1.08, "buy_fee": 0.38, "cost_yuan": 3780.38, "buy_day": days[-5]},),
            position_peak=1.09,
        )
        p_base = qa.compute_q006_plans_ablation(states_by_code=states, bars_by_code=bars, target_day="2026-12-25", config=qa.BASELINE_CONFIG)
        p_a1 = qa.compute_q006_plans_ablation(states_by_code=states, bars_by_code=bars, target_day="2026-12-25", config=a1)
        self.assertEqual(p_base["588170"]["orders"][0]["action"], "limit_buy")
        self.assertEqual(p_a1["588170"]["orders"][0]["action"], "hold_position")
        self.assertFalse(p_a1["588170"]["dip_flow_blocked"])

        # Rebalance day opening buy (strong 78% + industry dedup) MUST be identical to baseline
        fri_days = _sessions_ending("2026-12-25", 42)
        fri_bars = {
            "588170": _ramp_bars("588170", fri_days, start=1.0, step=0.006),
            "512480": _ramp_bars("512480", fri_days, start=1.0, step=0.005),
            "515980": _ramp_bars("515980", fri_days, start=1.0, step=0.003),
            "562500": _flat_bars("562500", fri_days, price=1.0),
            "510300": _ramp_bars("510300", fri_days, start=1.0, step=0.001),
        }
        empty = q6.initial_q006_states(fri_days[-1])
        pb_fri = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=fri_bars, target_day="2026-12-28", config=qa.BASELINE_CONFIG)
        pa_fri = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=fri_bars, target_day="2026-12-28", config=a1)
        self.assertEqual(pb_fri, pa_fri)

    # ------------------------------------------------------------------
    # 4. Ablation isolation: A2_no_flow_filter alters ONLY lagged flow filter on dips
    # ------------------------------------------------------------------
    def test_04_isolation_a2_no_flow_filter(self) -> None:
        a2 = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A2_no_flow_filter")
        days = _sessions_ending("2026-12-24", 42)
        bars = {c: _flat_bars(c, days, price=1.000) for c in CODES}
        # Declining shares -> _lagged_etf_flow_confirmed == False
        bars["588170"] = _ramp_bars("588170", days, start=1.000, step=0.002, shares_start=1e8, shares_step=-50_000.0)
        states = q6.initial_q006_states(days[-1])
        states["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3500, "buy_price": 1.08, "buy_fee": 0.38, "cost_yuan": 3780.38, "buy_day": days[-5]},),
            position_peak=1.09,
        )
        p_base = qa.compute_q006_plans_ablation(states_by_code=states, bars_by_code=bars, target_day="2026-12-25", config=qa.BASELINE_CONFIG)
        p_a2 = qa.compute_q006_plans_ablation(states_by_code=states, bars_by_code=bars, target_day="2026-12-25", config=a2)

        self.assertFalse(p_base["588170"]["etf_flow_ok"])
        self.assertTrue(p_base["588170"]["dip_flow_blocked"])
        self.assertEqual(p_base["588170"]["orders"][0]["action"], "hold_position")

        self.assertFalse(p_a2["588170"]["etf_flow_ok"])
        self.assertFalse(p_a2["588170"]["dip_flow_blocked"])
        self.assertEqual(p_a2["588170"]["orders"][0]["action"], "limit_buy")
        # Limit price & shares match the blocked detail exactly
        self.assertEqual(p_a2["588170"]["orders"][0]["price"], p_base["588170"]["dip_blocked_detail"]["price"])
        self.assertEqual(p_a2["588170"]["orders"][0]["shares"], p_base["588170"]["dip_blocked_detail"]["shares"])

        # When flow IS confirmed, A2 places exact same tier/price/shares as baseline
        bars_ok = {**bars, "588170": _ramp_bars("588170", days, start=1.000, step=0.002, shares_start=1e8, shares_step=50_000.0)}
        pb_ok = qa.compute_q006_plans_ablation(states_by_code=states, bars_by_code=bars_ok, target_day="2026-12-25", config=qa.BASELINE_CONFIG)
        pa_ok = qa.compute_q006_plans_ablation(states_by_code=states, bars_by_code=bars_ok, target_day="2026-12-25", config=a2)
        self.assertEqual(pb_ok["588170"]["orders"][0]["price"], pa_ok["588170"]["orders"][0]["price"])
        self.assertEqual(pb_ok["588170"]["orders"][0]["shares"], pa_ok["588170"]["orders"][0]["shares"])

    # ------------------------------------------------------------------
    # 5. Ablation isolation: A3_no_strong_boost alters ONLY 78% strong sizing
    # ------------------------------------------------------------------
    def test_05_isolation_a3_no_strong_boost(self) -> None:
        a3 = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A3_no_strong_boost")
        fri_days = _sessions_ending("2026-12-25", 42)
        bars_strong = {
            "588170": _ramp_bars("588170", fri_days, start=1.000, step=0.006),
            "512480": _flat_bars("512480", fri_days, price=1.000),
            "515980": _flat_bars("515980", fri_days, price=1.000),
            "562500": _flat_bars("562500", fri_days, price=1.000),
            "510300": _ramp_bars("510300", fri_days, start=1.000, step=0.001),
        }
        empty = q6.initial_q006_states(fri_days[-1])
        p_base = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=bars_strong, target_day="2026-12-28", config=qa.BASELINE_CONFIG)
        p_a3 = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=bars_strong, target_day="2026-12-28", config=a3)

        self.assertEqual(p_base["588170"]["orders"][0]["entry_kind"], "strong")
        self.assertAlmostEqual(p_base["588170"]["orders"][0]["budget_yuan"], 7800.0, places=2)
        self.assertEqual(p_a3["588170"]["orders"][0]["entry_kind"], "normal")
        self.assertAlmostEqual(p_a3["588170"]["orders"][0]["budget_yuan"], 3800.0, places=2)
        self.assertEqual(p_base["588170"]["weekly_selected"], p_a3["588170"]["weekly_selected"])

        # Under weak benchmark (normal sizing), A3 and baseline are 100% identical
        bars_norm = {**bars_strong, "510300": _ramp_bars("510300", fri_days, start=1.100, step=-0.001)}
        pb_n = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=bars_norm, target_day="2026-12-28", config=qa.BASELINE_CONFIG)
        pa_n = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=bars_norm, target_day="2026-12-28", config=a3)
        self.assertEqual(pb_n, pa_n)

    # ------------------------------------------------------------------
    # 6. Ablation isolation: A4_no_industry_dedup allows dual semiconductor (588170 + 512480)
    # ------------------------------------------------------------------
    def test_06_isolation_a4_no_industry_dedup(self) -> None:
        a4 = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A4_no_industry_dedup")
        fri_days = _sessions_ending("2026-12-25", 42)
        target_day = "2026-12-28"
        bars = {
            "588170": _ramp_bars("588170", fri_days, start=1.000, step=0.008),  # #1 半导体
            "512480": _ramp_bars("512480", fri_days, start=1.000, step=0.006),  # #2 半导体
            "515980": _ramp_bars("515980", fri_days, start=1.000, step=0.004),  # #3 人工智能
            "562500": _ramp_bars("562500", fri_days, start=1.000, step=0.002),  # #4 机器人
            "510300": _ramp_bars("510300", fri_days, start=1.000, step=0.001),  # 基准
        }
        sel_base = qa.select_q006_weekly_candidates_ablation(bars, enable_industry_dedup=True)
        sel_a4 = qa.select_q006_weekly_candidates_ablation(bars, enable_industry_dedup=False)
        self.assertEqual(sel_base["selected"], ["588170", "515980"])
        self.assertEqual(sel_a4["selected"], ["588170", "512480"])

        # Settle A4 and verify BOTH 588170 and 512480 fill simultaneously while 510300 stays flat & slot cap <= 2
        empty = q6.initial_q006_states(fri_days[-1])
        target_bars = {
            c: _bar(c, target_day, bars[c][-1].close, bars[c][-1].close + 0.01, bars[c][-1].close - 0.01, bars[c][-1].close)
            for c in CODES
        }
        plans_a4 = qa.compute_q006_plans_ablation(states_by_code=empty, bars_by_code=bars, target_day=target_day, config=a4)
        settled_a4 = qa.settle_q006_sessions_ablation(
            states_by_code=empty,
            bars_before_by_code=bars,
            target_bars_by_code=target_bars,
            config=a4,
            recorded_plans=plans_a4,
        )
        self.assertGreater(settled_a4["states"]["588170"].total_shares(), 0)
        self.assertGreater(settled_a4["states"]["512480"].total_shares(), 0)
        self.assertEqual(settled_a4["states"]["515980"].total_shares(), 0)
        self.assertEqual(settled_a4["states"]["510300"].total_shares(), 0)
        self.assertEqual(settled_a4["occupied_slots"], 2)
        self.assertEqual(settled_a4["occupied_industries"], ["半导体"])

    # ------------------------------------------------------------------
    # 7. Ablation isolation: A5_no_daily_exit (plus A5a/A5b sub-flags)
    # ------------------------------------------------------------------
    def test_07_isolation_a5_no_daily_exit_and_subflags(self) -> None:
        a5 = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A5_no_daily_exit")
        a5a = next(c for c in qa.DIAGNOSTIC_EXIT_DECOMP_CONFIGS if c.name == "A5a_no_ma40_break")
        a5b = next(c for c in qa.DIAGNOSTIC_EXIT_DECOMP_CONFIGS if c.name == "A5b_no_trailing_stop")

        # (a) Non-rebalance day with MA40 break ONLY (peak low enough that trailing stop doesn't trigger)
        thu_days = _sessions_ending("2026-12-24", 42)
        bars_ma40 = {c: _flat_bars(c, thu_days, price=1.000) for c in CODES}
        seq = _flat_bars("588170", thu_days, price=1.000)
        # Drop last 3 days gently so close < ma40 * 0.98 and ma20 < ma20_prev, while drop from peak < 10%
        seq[-3] = _bar("588170", thu_days[-3], 0.985, 0.990, 0.980, 0.982)
        seq[-2] = _bar("588170", thu_days[-2], 0.980, 0.985, 0.975, 0.978)
        seq[-1] = _bar("588170", thu_days[-1], 0.975, 0.978, 0.970, 0.972)
        bars_ma40["588170"] = seq
        ind = pf._compute_indicators(seq)
        self.assertLess(ind["prev_c"], ind["ma40"] * q6.MA40_BREAK_BAND)
        self.assertLess(ind["ma20"], ind["ma20_prev"])

        st = q6.initial_q006_states(thu_days[-1])
        st["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=thu_days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3800, "buy_price": 1.00, "buy_fee": 0.38, "cost_yuan": 3800.38, "buy_day": thu_days[-5]},),
            position_peak=1.00,
        )
        pb = qa.compute_q006_plans_ablation(states_by_code=st, bars_by_code=bars_ma40, target_day="2026-12-25", config=qa.BASELINE_CONFIG)
        p5 = qa.compute_q006_plans_ablation(states_by_code=st, bars_by_code=bars_ma40, target_day="2026-12-25", config=a5)
        p5a = qa.compute_q006_plans_ablation(states_by_code=st, bars_by_code=bars_ma40, target_day="2026-12-25", config=a5a)
        p5b = qa.compute_q006_plans_ablation(states_by_code=st, bars_by_code=bars_ma40, target_day="2026-12-25", config=a5b)

        self.assertEqual(pb["588170"]["exit_triggers"], ["ma40_break"])
        self.assertEqual(pb["588170"]["orders"][0]["action"], "open_sell")
        self.assertEqual(p5["588170"]["exit_triggers"], [])
        self.assertEqual(p5["588170"]["orders"][0]["action"], "hold_position")
        self.assertEqual(p5a["588170"]["exit_triggers"], [])
        self.assertEqual(p5b["588170"]["exit_triggers"], ["ma40_break"])

        # (b) Non-rebalance day with trailing_stop ONLY (still above MA40)
        bars_trail = {c: _flat_bars(c, thu_days, price=1.000) for c in CODES}
        tseq = _ramp_bars("588170", thu_days, start=1.000, step=0.003)
        bars_trail["588170"] = tseq
        st_trail = q6.initial_q006_states(thu_days[-1])
        st_trail["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=thu_days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3000, "buy_price": 1.10, "buy_fee": 0.33, "cost_yuan": 3300.33, "buy_day": thu_days[-5]},),
            position_peak=1.45,  # >15% above close ~1.123 -> trailing stop fires while close > ma40
        )
        pb_t = qa.compute_q006_plans_ablation(states_by_code=st_trail, bars_by_code=bars_trail, target_day="2026-12-25", config=qa.BASELINE_CONFIG)
        p5_t = qa.compute_q006_plans_ablation(states_by_code=st_trail, bars_by_code=bars_trail, target_day="2026-12-25", config=a5)
        p5a_t = qa.compute_q006_plans_ablation(states_by_code=st_trail, bars_by_code=bars_trail, target_day="2026-12-25", config=a5a)
        p5b_t = qa.compute_q006_plans_ablation(states_by_code=st_trail, bars_by_code=bars_trail, target_day="2026-12-25", config=a5b)

        self.assertEqual(pb_t["588170"]["exit_triggers"], ["trailing_stop"])
        self.assertEqual(p5_t["588170"]["exit_triggers"], [])
        self.assertEqual(p5a_t["588170"]["exit_triggers"], ["trailing_stop"])
        self.assertEqual(p5b_t["588170"]["exit_triggers"], [])

        # (c) Weekly rebalance drop-out AND pending_exit retry STILL work under A5_no_daily_exit
        fri_days = _sessions_ending("2026-12-25", 42)
        fri_bars = {c: _flat_bars(c, fri_days, price=1.000) for c in CODES}
        st_fri = q6.initial_q006_states(fri_days[-1])
        st_fri["588170"] = q6.Q006SlotState(
            code="588170",
            as_of_day=fri_days[-1],
            cash=6200.0,
            lots=({"kind": "open", "entry_kind": "normal", "tier": None, "shares": 3800, "buy_price": 1.00, "buy_fee": 0.38, "cost_yuan": 3800.38, "buy_day": fri_days[-5]},),
            position_peak=1.00,
        )
        p5_drop = qa.compute_q006_plans_ablation(states_by_code=st_fri, bars_by_code=fri_bars, target_day="2026-12-28", config=a5)
        self.assertEqual(p5_drop["588170"]["exit_triggers"], ["weekly_dropout"])
        self.assertEqual(p5_drop["588170"]["orders"][0]["action"], "open_sell")

        st_retry = q6.initial_q006_states(thu_days[-1])
        st_retry["588170"] = replace(st["588170"], pending_exit=True)
        p5_retry = qa.compute_q006_plans_ablation(states_by_code=st_retry, bars_by_code=bars_ma40, target_day="2026-12-25", config=a5)
        self.assertEqual(p5_retry["588170"]["exit_triggers"], ["retry_exit"])
        self.assertEqual(p5_retry["588170"]["orders"][0]["action"], "open_sell")

    # ------------------------------------------------------------------
    # 8. Lot-level PnL reconciliation (including across splits) & counterfactual classification
    # ------------------------------------------------------------------
    def test_08_lot_reconciliation_with_split_and_subwindow_slicing(self) -> None:
        # Synthetic cycle crossing a 1:3 split on 588170 (2026-07-06)
        fake_res = {
            "end_day": "2026-07-10",
            "end_equity": 50_600.0,
            "per_code_summary": {
                c: {
                    "industry": qa.INDUSTRY_MAP[c],
                    "net_pnl_yuan": 600.0 if c == "588170" else 0.0,
                    "realized_pnl_yuan": 600.0 if c == "588170" else 0.0,
                    "unrealized_pnl_yuan": 0.0,
                    "trade_count": 3 if c == "588170" else 0,
                    "open_buy_fills": 1 if c == "588170" else 0,
                    "dip_buy_fills": 1 if c == "588170" else 0,
                    "exit_fills": 1 if c == "588170" else 0,
                    "fees": 1.0 if c == "588170" else 0.0,
                    "exposed_days": 5 if c == "588170" else 0,
                }
                for c in CODES
            },
            "round_trips": [
                {
                    "code": "588170",
                    "industry": "半导体",
                    "entry_day": "2026-07-02",
                    "exit_day": "2026-07-08",
                    "entry_kind": "open_normal",
                    "dip_tiers_filled": [1],
                    "total_cost_yuan": 5000.5,
                    "exit_price": 0.6223,  # post 1:3 split price
                    "exit_shares": 9000,   # 3000 pre-split * 3
                    "exit_reason": "trailing_stop",
                    "sell_fee": 0.56,
                    "pnl_yuan": round(9000 * 0.6223 - 0.56 - 5000.5, 2),
                    "status": "closed",
                    "buy_lots": [
                        {
                            "day": "2026-07-02",
                            "signal_day": "2026-07-01",
                            "order_kind": "open_normal",
                            "tier": None,
                            "shares": 2000,
                            "price": 1.70,
                            "fee": 0.34,
                            "cost_yuan": 3400.34,
                            "etf_flow_ok": True,
                        },
                        {
                            "day": "2026-07-03",
                            "signal_day": "2026-07-02",
                            "order_kind": "dip_tier1",
                            "tier": 0,
                            "shares": 1000,
                            "price": 1.60,
                            "fee": 0.16,
                            "cost_yuan": 1600.16,
                            "etf_flow_ok": True,
                        },
                    ],
                }
            ],
        }
        splits = {("588170", "2026-07-06"): 3}
        attr = qa.compute_lot_and_concentration_attribution(fake_res, splits)
        self.assertLess(attr["lot_reconcile_max_err_yuan"], 0.01)
        self.assertEqual(attr["lot_records"][0]["split_factor"], 3)
        self.assertEqual(attr["lot_records"][1]["split_factor"], 3)

        # Verify continuous subwindow slicer
        fake_strat = {
            "equity_by_day": {"2026-06-30": 50000.0, "2026-07-01": 52000.0, "2026-07-02": 50960.0, "2026-07-03": 51480.0},
            "with_dividends": {
                "equity_by_day": {"2026-06-30": 50000.0, "2026-07-01": 52000.0, "2026-07-02": 50960.0, "2026-07-03": 51480.0}
            },
            "daily": [
                {"day": "2026-07-01", "exposure_pct": 20.0},
                {"day": "2026-07-02", "exposure_pct": 10.0},
                {"day": "2026-07-03", "exposure_pct": 30.0},
            ],
            "fills": [{"day": "2026-07-02", "fee": 1.25}],
        }
        sub = qa.slice_continuous_subwindow(fake_strat, "2026-07-01", "2026-07-03")
        self.assertAlmostEqual(sub["with_dividends_return_pct"], -1.0, places=4)
        self.assertAlmostEqual(sub["max_drawdown_pct"], -2.0, places=4)
        self.assertAlmostEqual(sub["average_exposure_pct"], 20.0, places=4)
        self.assertEqual(sub["trade_count"], 1)

    # ------------------------------------------------------------------
    # 9. A6 determinism & exact open-to-open identity check on A1_no_dip
    # ------------------------------------------------------------------
    def test_09_a6_determinism_and_open_identity(self) -> None:
        if not (INPUT_DIR / "history.sqlite").is_file():
            self.skipTest("fixed snapshot missing")
        win = qa.load_window_readonly(INPUT_DIR / "history.sqlite", qa.INDEPENDENT_PERIODS[0][1], qa.INDEPENDENT_PERIODS[0][0])
        a1 = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A1_no_dip")
        a1_res = qa._replay_q006_loaded(win, a1)
        out1 = qa.run_a6_exposure_and_random_benchmarks(window=win, q006_res=a1_res, n_trials=40, seed=12345)
        out2 = qa.run_a6_exposure_and_random_benchmarks(window=win, q006_res=a1_res, n_trials=40, seed=12345)
        self.assertEqual(out1, out2)
        ident = out1["methodology"]["identity_open_to_open_check"]
        # A1_no_dip trades strictly at open -> identity reconstruction must match to <0.02pp
        self.assertLess(abs(float(ident["return_pct"]) - float(a1_res["return_pct"])), 0.02)
        self.assertLess(abs(float(ident["max_drawdown_pct"]) - float(a1_res["max_drawdown_pct"])), 0.02)

    # ------------------------------------------------------------------
    # 10. Real snapshot SHA-256 untouched & ablation.json artifact integrity
    # ------------------------------------------------------------------
    def test_10_input_hashes_and_ablation_artifact_integrity(self) -> None:
        if not (INPUT_DIR / "history.sqlite").is_file():
            self.skipTest("fixed snapshot missing")
        hashes = q6.verify_input_hashes(INPUT_DIR)
        self.assertTrue(hashes["all_ok"])

        ab_path = Q006_DIR / "ablation.json"
        if not ab_path.is_file():
            self.skipTest("ablation.json not generated yet")
        data = json.loads(ab_path.read_text(encoding="utf-8"))
        self.assertTrue(data["verification"]["all_passed"])
        self.assertTrue(data["verification"]["baseline_exact_match"]["matched"])
        self.assertTrue(data["verification"]["input_hashes_pre"]["all_ok"])
        self.assertTrue(data["verification"]["input_hashes_post"]["all_ok"])
        for vname in ("baseline", "A1_no_dip", "A2_no_flow_filter", "A3_no_strong_boost", "A4_no_industry_dedup", "A5_no_daily_exit"):
            self.assertIn(vname, data["full_year"]["variants"])
        self.assertEqual(data["full_year"]["flow_filter_counterfactual"]["blocked_opportunities_total"], 78)
        self.assertEqual(len(data["independent_periods"]), 4)
        self.assertEqual(data["second_half_2026H2"]["sessions"], 121)

        # P1-02 artifact schema & governance checks
        a6 = data["full_year"]["a6_equal_exposure_random"]
        self.assertIn("exploratory_open_model", a6)
        self.assertIn("strict_matched_random", a6)
        smr = a6["strict_matched_random"]
        for key in ("Q006_v1", "Q006_Lite_A1_no_dip"):
            self.assertIn(key, smr)
            ident = smr[key]["identity_strict_check"]
            self.assertEqual(ident["return_distortion_pp"], 0.0)
            self.assertEqual(ident["mdd_distortion_pp"], 0.0)
            self.assertEqual(ident["fractional_share_violations"], 0)
            self.assertEqual(ident["close_fallback_count"], 0)
            self.assertTrue(ident["cash_conserved"])
            for mode in ("random_timing_and_selection", "matched_timing_random_selection"):
                dist = smr[key][mode]["return_pct"]
                for pct_key in ("p10", "median", "p90", "q006_percentile", "one_sided_p_value"):
                    self.assertIn(pct_key, dist)
                audit = smr[key][mode]["execution_audit"]
                self.assertEqual(audit["fractional_share_violations"], 0)
                self.assertEqual(audit["close_fallback_count"], 0)
                self.assertTrue(audit["all_cash_conserved"])
                self.assertLessEqual(audit["max_slot_cost_yuan_observed"], qa.SLOT_COST_CAP + 1e-6)
                self.assertLessEqual(audit["max_portfolio_cost_yuan_observed"], qa.PORTFOLIO_COST_CAP + 1e-6)
        gov = data["research_governance"]
        self.assertEqual(gov["q006_v1_status"], "frozen_archive")
        self.assertEqual(gov["q006_lite_candidate"]["variant_name"], "A1_no_dip")
        self.assertFalse(gov["q006_lite_candidate"]["production_authorized"])
        self.assertEqual(gov["trailing_stop_sample_caveat"]["independent_trailing_stop_exits"], 4)
        self.assertEqual(gov["trailing_stop_sample_caveat"]["concurrent_trailing_stop_exits"], 1)

    # ------------------------------------------------------------------
    # 11. P1-02: Strict random baseline enforces 100-share lots & ZERO close fallback on locked limits
    # ------------------------------------------------------------------
    def test_11_strict_random_integer_lots_and_no_close_fallback_on_limits(self) -> None:
        days = ["2026-05-06", "2026-05-07", "2026-05-08"]

        def _make_step(day: str, prev_c: float, bar: OhlcvBar, sratio: int = 1) -> dict[str, object]:
            meta = q6.META[bar.code]
            lu, ld, lku, lkd = qa._bar_price_limits(bar, prev_c, meta.decimals)
            return {
                "day": day,
                "split_ratio": sratio,
                "prev_c": prev_c,
                "ma40": prev_c * 0.95,
                "ref_high": prev_c * 1.05,
                "etf_flow_ok": False,
                "target_bar": bar,
                "lim_up": lu,
                "locked_up": lku,
                "open_buy_px": qa._try_open_buy(bar, meta.decimals, lu, lku, qa.EXECUTION),
                "open_sell_px": qa._try_open_sell(bar, meta.decimals, ld, lkd, qa.EXECUTION),
                "close": bar.close,
            }

        # Case A: Locked limit-up on buy day (515980: 10% limit -> prev_c=1.000, lim_up=1.100, O=H=L=C=1.100)
        mkt_lu = {c: [_make_step(d, 1.000, _bar(c, d, 1.000, 1.010, 0.990, 1.000)) for d in days] for c in CODES}
        mkt_lu["515980"][0] = _make_step(days[0], 1.000, _bar("515980", days[0], 1.100, 1.100, 1.100, 1.100))
        self.assertIsNone(mkt_lu["515980"][0]["open_buy_px"])
        res_lu = qa.run_strict_matched_trial(
            days, mkt_lu, [(0, "515980", 0, 2, 0.38)], enable_dip_tiers=False
        )
        self.assertEqual(res_lu["locked_up_cancellations"], 1)
        self.assertEqual(res_lu["trade_count"], 0)
        self.assertEqual(res_lu["close_fallback_count"], 0)
        self.assertEqual(res_lu["fractional_share_violations"], 0)
        self.assertAlmostEqual(float(res_lu["end_equity"]), qa.TOTAL_CASH, places=2)

        # Case B: Locked limit-down on exit day (515980 bought on day 0, scheduled exit day 1 is locked limit-down 0.900)
        # MUST defer exit to day 2 open (NOT fall back to day 1 close!), and keep slot/industry occupied on day 1!
        mkt_ld = {c: [_make_step(d, 1.000, _bar(c, d, 1.000, 1.010, 0.990, 1.000)) for d in days] for c in CODES}
        # Day 0: buy 515980 at open 1.234 (strict 1-tick -> 1.235) with 38% budget=3800 -> integer 3000 shares (NOT 3076.9!)
        mkt_ld["515980"][0] = _make_step(days[0], 1.234, _bar("515980", days[0], 1.234, 1.240, 1.230, 1.234))
        # Day 1: locked limit-down at round(1.234*0.9, 3) = 1.111
        mkt_ld["515980"][1] = _make_step(days[1], 1.234, _bar("515980", days[1], 1.111, 1.111, 1.111, 1.111))
        # Day 2: tradable open at 1.150 (strict 1-tick sell -> 1.149)
        mkt_ld["515980"][2] = _make_step(days[2], 1.111, _bar("515980", days[2], 1.150, 1.160, 1.140, 1.150))
        self.assertIsNone(mkt_ld["515980"][1]["open_sell_px"])
        res_ld = qa.run_strict_matched_trial(
            days, mkt_ld, [(0, "515980", 0, 1, 0.38)], enable_dip_tiers=False
        )
        self.assertEqual(res_ld["locked_down_deferrals"], 1)
        self.assertEqual(res_ld["close_fallback_count"], 0)
        self.assertEqual(res_ld["fractional_share_violations"], 0)
        self.assertEqual(res_ld["trade_count"], 2)  # bought day 0, retried & sold day 2
        self.assertTrue(res_ld["cash_conserved"])
        # Exact hand calculation: opening_buy_shares(3800, 1.234) -> quote=1.235 -> 3000 shares!
        # Buy cost = 3000 * 1.235 = 3705.0, fee = max(0.10, 0.3705) = 0.37 (calc_trade_fee rounds to 2 decimals)
        buy_fee = qa.calc_trade_fee(3000 * 1.235, "buy", q6.META["515980"].kind, qa.EXECUTION)
        sell_fee = qa.calc_trade_fee(3000 * 1.149, "sell", q6.META["515980"].kind, qa.EXECUTION)
        expected_eq = round(qa.TOTAL_CASH - (3000 * 1.235 + buy_fee) + (3000 * 1.149 - sell_fee), 2)
        self.assertAlmostEqual(float(res_ld["end_equity"]), expected_eq, places=2)
        self.assertAlmostEqual(float(res_ld["fees"]), round(buy_fee + sell_fee, 2), places=2)

    # ------------------------------------------------------------------
    # 12. P1-02: Strict random baseline enforces exact 10k slot / 20k portfolio caps & splits
    # ------------------------------------------------------------------
    def test_12_strict_random_caps_and_split_conservation(self) -> None:
        days = ["2026-07-03", "2026-07-06", "2026-07-07"]

        def _make_step(day: str, prev_c: float, bar: OhlcvBar, sratio: int = 1) -> dict[str, object]:
            meta = q6.META[bar.code]
            lu, ld, lku, lkd = qa._bar_price_limits(bar, prev_c, meta.decimals)
            return {
                "day": day,
                "split_ratio": sratio,
                "prev_c": prev_c,
                "ma40": prev_c * 0.95,
                "ref_high": prev_c * 1.05,
                "etf_flow_ok": False,
                "target_bar": bar,
                "lim_up": lu,
                "locked_up": lku,
                "open_buy_px": qa._try_open_buy(bar, meta.decimals, lu, lku, qa.EXECUTION),
                "open_sell_px": qa._try_open_sell(bar, meta.decimals, ld, lkd, qa.EXECUTION),
                "close": bar.close,
            }

        # (a) Gap-up open breaching 10,000 slot cap (budget_pct=0.98 at prev_c=1.000 -> 9700 shares; gap open 1.05 -> cost > 10,000) -> cancelled!
        mkt_cap = {c: [_make_step(d, 1.000, _bar(c, d, 1.000, 1.010, 0.990, 1.000)) for d in days] for c in CODES}
        mkt_cap["588170"][0] = _make_step(days[0], 1.000, _bar("588170", days[0], 1.050, 1.060, 1.040, 1.050))
        res_cap = qa.run_strict_matched_trial(
            days, mkt_cap, [(0, "588170", 0, 2, 0.98)], enable_dip_tiers=False, slot_cost_cap=10_000.0
        )
        self.assertEqual(res_cap["cap_or_cash_cancellations"], 1)
        self.assertEqual(res_cap["trade_count"], 0)
        self.assertEqual(res_cap["max_slot_cost_yuan"], 0.0)

        # (b) Portfolio cap (15,000): 2 strong buys of 7,800 each (588170 + 515980) -> #1 fills (~7800), #2 breaches 15,000 -> cancelled!
        mkt_pcap = {c: [_make_step(d, 1.000, _bar(c, d, 1.000, 1.010, 0.990, 1.000)) for d in days] for c in CODES}
        res_pcap = qa.run_strict_matched_trial(
            days,
            mkt_pcap,
            [(0, "588170", 0, 2, 0.78), (1, "515980", 0, 2, 0.78)],
            enable_dip_tiers=False,
            portfolio_cost_cap=15_000.0,
        )
        self.assertEqual(res_pcap["cap_or_cash_cancellations"], 1)
        self.assertLessEqual(float(res_pcap["max_portfolio_cost_yuan"]), 15_000.0)

        # (c) 1:3 split on 588170 on day 1 (2026-07-06): buy 1000 shares @ 3.000 on day 0, split 1:3 -> 3000 shares @ 1.000 on day 1, sell @ 1.000 on day 2
        mkt_sp = {c: [_make_step(d, 1.000, _bar(c, d, 1.000, 1.010, 0.990, 1.000)) for d in days] for c in CODES}
        mkt_sp["588170"][0] = _make_step(days[0], 3.000, _bar("588170", days[0], 3.000, 3.010, 2.990, 3.000), sratio=1)
        mkt_sp["588170"][1] = _make_step(days[1], 1.000, _bar("588170", days[1], 1.000, 1.010, 0.990, 1.000), sratio=3)
        mkt_sp["588170"][2] = _make_step(days[2], 1.000, _bar("588170", days[2], 1.000, 1.010, 0.990, 1.000), sratio=1)
        res_sp = qa.run_strict_matched_trial(
            days, mkt_sp, [(0, "588170", 0, 2, 0.38)], enable_dip_tiers=False
        )
        self.assertEqual(res_sp["fractional_share_violations"], 0)
        self.assertEqual(res_sp["trade_count"], 2)
        self.assertTrue(res_sp["cash_conserved"])
        # 1200 pre-split shares bought @ 3.001 (=3601.20 + 0.36 fee), split to 3600 shares, sold @ 0.999 (=3596.40 - 0.36 fee)
        # Net PnL ~= -5.52 RMB (strictly 1-tick buy + 1-tick sell + fees, ZERO split distortion!)
        self.assertAlmostEqual(float(res_sp["end_equity"]), 50_000.0 - 5.52, delta=0.10)

    # ------------------------------------------------------------------
    # 13. P1-02: Bit-for-bit identity of strict random baseline to Q006 v1 AND Q006-Lite (A1_no_dip)
    # ------------------------------------------------------------------
    def test_13_strict_random_identity_matches_q006_v1_and_q006_lite(self) -> None:
        if not (INPUT_DIR / "history.sqlite").is_file():
            self.skipTest("fixed snapshot missing")
        win = qa.load_window_readonly(INPUT_DIR / "history.sqlite", qa.FULL_YEAR_END, qa.FULL_YEAR_BASE)
        base_res = qa._replay_q006_loaded(win, qa.BASELINE_CONFIG)
        a1_cfg = next(c for c in qa.CORE_ABLATION_CONFIGS if c.name == "A1_no_dip")
        lite_res = qa._replay_q006_loaded(win, a1_cfg)
        mkt = qa.prepare_strict_market_arrays(win)

        smr_v1 = qa.run_strict_matched_random_baseline(
            window=win, strategy_res=base_res, strategy_label="Q006 v1", enable_dip_tiers=True, n_trials=20, seed=42, precomputed_mkt=mkt
        )
        smr_lite = qa.run_strict_matched_random_baseline(
            window=win, strategy_res=lite_res, strategy_label="Q006-Lite", enable_dip_tiers=False, n_trials=20, seed=42, precomputed_mkt=mkt
        )
        # Q006 v1 exact bit-for-bit identity
        iv1 = smr_v1["identity_strict_check"]
        self.assertEqual(iv1["return_distortion_pp"], 0.0)
        self.assertEqual(iv1["mdd_distortion_pp"], 0.0)
        self.assertEqual(iv1["trade_count"], base_res["trade_count"])
        self.assertEqual(iv1["fees"], base_res["fees"])
        self.assertAlmostEqual(iv1["end_equity"], round(float(base_res["end_equity"]), 2), places=2)

        # Q006-Lite (A1_no_dip) exact bit-for-bit identity
        il = smr_lite["identity_strict_check"]
        self.assertEqual(il["return_distortion_pp"], 0.0)
        self.assertEqual(il["mdd_distortion_pp"], 0.0)
        self.assertEqual(il["trade_count"], lite_res["trade_count"])
        self.assertEqual(il["fees"], lite_res["fees"])
        self.assertAlmostEqual(il["end_equity"], round(float(lite_res["end_equity"]), 2), places=2)


if __name__ == "__main__":
    unittest.main()
