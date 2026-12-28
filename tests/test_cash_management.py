"""Unit tests for tools.cash_management (offline idle cash evaluation overlay)."""
from __future__ import annotations

import copy
import csv
import json
import tempfile
import unittest
from pathlib import Path

from etf_monitor.calendar import CalendarUnavailable
from tools import cash_management as cm


def _make_synthetic_strategy(
    days: list[str],
    fills: list[dict],
    *,
    base_day: str = "2026-01-02",
    initial_slot_cash: float = 10000.0,
    codes: tuple[str, ...] = cm.DEFAULT_CODES,
) -> dict:
    """Build a self-consistent synthetic strategy payload with 0%-interest baseline."""
    slot_cash = {c: float(initial_slot_cash) for c in codes}
    slot_shares = {c: 0 for c in codes}
    last_price = {c: 1.0 for c in codes}
    fills_by_day: dict[str, list[dict]] = {}
    for fl in fills:
        fills_by_day.setdefault(fl["day"], []).append(fl)

    daily = []
    equity_by_day = {base_day: round(initial_slot_cash * len(codes), 6)}
    total_fees = 0.0
    for day in days:
        for fl in fills_by_day.get(day, []):
            c = fl["code"]
            px = float(fl["price"])
            sh = int(fl["shares"])
            fee = float(fl.get("fee", 0.0))
            last_price[c] = px
            total_fees += fee
            if fl["side"] == "buy":
                slot_cash[c] -= sh * px + fee
                slot_shares[c] += sh
            else:
                slot_cash[c] += sh * px - fee
                slot_shares[c] -= sh
        cash = sum(slot_cash.values())
        equity = cash + sum(slot_shares[c] * last_price[c] for c in codes)
        exp_pct = (1.0 - cash / equity) * 100.0 if equity > 0 else 0.0
        daily.append(
            {
                "day": day,
                "equity": round(equity, 6),
                "cash": round(cash, 6),
                "exposure_pct": round(exp_pct, 4),
                "shares": dict(slot_shares),
                "equity_per_code": {c: round(slot_cash[c] + slot_shares[c] * last_price[c], 6) for c in codes},
            }
        )
        equity_by_day[day] = round(equity, 6)

    metrics = cm.compute_curve_metrics(equity_by_day)
    return {
        "label": "Synthetic-Test",
        "daily": daily,
        "fills": fills,
        "trade_count": len(fills),
        "fees": round(total_fees, 2),
        "equity_by_day": equity_by_day,
        **metrics,
        "with_dividends": {
            **metrics,
            "equity_by_day": dict(equity_by_day),
            "events": [],
            "dividends": 0.0,
        },
    }


class CashManagementTests(unittest.TestCase):
    def test_fee_carry_and_empty_plan_rejection(self):
        days = ["2026-01-05", "2026-01-06"]
        fills = [{"day": days[1], "code": "588170", "side": "buy",
                  "shares": 10000, "price": 1.0, "fee": 0.0}]
        strat = _make_synthetic_strategy(days, fills, base_day="2026-01-02")
        records = cm.reconstruct_daily_cash_records(strat, plans=[])
        def run(mode):
            return cm.simulate_money_etf_t0_causal(
                strat, records, cm.MoneyEtfConfig(annual_rate=0, funding_mode=mode),
                base_day="2026-01-02", end_day=days[-1], include_daily_log=True)
        with self.assertRaises(ValueError):
            run("t1_plan_prefund")
        result = run("working_cash_buffer")
        self.assertEqual(result["daily_log"][1]["pre_open_free_yuan"], 9996.0)
        self.assertEqual(result["pre_open_shortfall_days"], 1)

    def test_01_calendar_holiday_and_weekend_occupancy(self) -> None:
        self.assertEqual(cm.repo_1d_occupancy("2026-01-05")["occupancy_days"], 1)
        self.assertEqual(cm.repo_1d_occupancy("2026-01-06")["occupancy_days"], 1)
        self.assertEqual(cm.repo_1d_occupancy("2026-01-07")["occupancy_days"], 1)

        thu = cm.repo_1d_occupancy("2026-01-08")
        self.assertEqual(thu["available_day"], "2026-01-09")
        self.assertEqual(thu["withdrawable_day"], "2026-01-12")
        self.assertEqual(thu["occupancy_days"], 3)

        fri = cm.repo_1d_occupancy("2026-01-09")
        self.assertEqual(fri["available_day"], "2026-01-12")
        self.assertEqual(fri["withdrawable_day"], "2026-01-13")
        self.assertEqual(fri["occupancy_days"], 1)

        sf_t_minus_2 = cm.repo_1d_occupancy("2026-02-12")
        self.assertEqual(sf_t_minus_2["available_day"], "2026-02-13")
        self.assertEqual(sf_t_minus_2["withdrawable_day"], "2026-02-24")
        self.assertEqual(sf_t_minus_2["occupancy_days"], 11)

        sf_last = cm.repo_1d_occupancy("2026-02-13")
        self.assertEqual(sf_last["available_day"], "2026-02-24")
        self.assertEqual(sf_last["withdrawable_day"], "2026-02-25")
        self.assertEqual(sf_last["occupancy_days"], 1)

        self.assertEqual(cm.repo_1d_occupancy("2026-09-29")["occupancy_days"], 8)
        self.assertEqual(cm.repo_1d_occupancy("2026-04-29")["occupancy_days"], 6)
        self.assertEqual(cm.repo_1d_occupancy("2025-12-30")["occupancy_days"], 5)

        self.assertEqual(cm.money_etf_accrual_days("2026-01-08"), 1)
        self.assertEqual(cm.money_etf_accrual_days("2026-01-09"), 3)
        self.assertEqual(cm.money_etf_accrual_days("2026-02-13"), 11)
        self.assertEqual(cm.money_etf_accrual_days("2026-12-25", end_day="2026-12-25"), 1)

        with self.assertRaises(ValueError):
            cm.repo_1d_occupancy("2026-02-16")
        with self.assertRaises(CalendarUnavailable):
            cm.repo_1d_occupancy("2035-01-02")

    def test_02_repo_lot_rounding_fee_deduction_and_pooling(self) -> None:
        days = ["2026-01-08"]
        fills = [
            {"day": "2026-01-08", "code": c, "side": "buy", "shares": 8100, "price": 1.0, "fee": 0.0}
            for c in cm.DEFAULT_CODES
        ]
        strat = _make_synthetic_strategy(days, fills, base_day="2026-01-07")
        records = cm.reconstruct_daily_cash_records(strat)

        cfg_pooled = cm.RepoConfig(annual_rate=0.018, pooling_mode="account_pooled")
        res_pooled = cm.simulate_overnight_repo_1d(strat, records, cfg_pooled, base_day="2026-01-07")
        expected_gross_p = 9000.0 * 0.018 * 3 / 365.0
        expected_fee_p = 9000.0 * 0.00001
        self.assertAlmostEqual(res_pooled["avg_deployed_principal_yuan"], 9000.0, places=2)
        self.assertAlmostEqual(res_pooled["avg_odd_lot_stranded_yuan"], 500.0, places=2)
        self.assertAlmostEqual(res_pooled["total_gross_interest_yuan"], expected_gross_p, places=4)
        self.assertAlmostEqual(res_pooled["total_friction_yuan"], expected_fee_p, places=4)
        self.assertAlmostEqual(res_pooled["total_net_income_yuan"], expected_gross_p - expected_fee_p, places=4)

        cfg_slot = cm.RepoConfig(annual_rate=0.018, pooling_mode="per_slot_isolated")
        res_slot = cm.simulate_overnight_repo_1d(strat, records, cfg_slot, base_day="2026-01-07")
        expected_gross_s = 5000.0 * 0.018 * 3 / 365.0
        expected_fee_s = 5000.0 * 0.00001
        self.assertAlmostEqual(res_slot["avg_deployed_principal_yuan"], 5000.0, places=2)
        self.assertAlmostEqual(res_slot["avg_odd_lot_stranded_yuan"], 4500.0, places=2)
        self.assertAlmostEqual(res_slot["total_net_income_yuan"], expected_gross_s - expected_fee_s, places=4)
        self.assertEqual(res_slot["switch_count"], 5)

        fills_sub1k = [
            {"day": "2026-01-08", "code": c, "side": "buy", "shares": 9850, "price": 1.0, "fee": 0.0}
            for c in cm.DEFAULT_CODES
        ]
        strat_sub = _make_synthetic_strategy(days, fills_sub1k, base_day="2026-01-07")
        rec_sub = cm.reconstruct_daily_cash_records(strat_sub)
        res_sub = cm.simulate_overnight_repo_1d(strat_sub, rec_sub, cfg_pooled, base_day="2026-01-07")
        self.assertEqual(res_sub["avg_deployed_principal_yuan"], 0.0)
        self.assertEqual(res_sub["total_friction_yuan"], 0.0)
        self.assertEqual(res_sub["switch_count"], 0)

    def test_03_baseline_immutability_and_additive_overlay(self) -> None:
        days = ["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08", "2026-01-09"]
        fills = [{"day": "2026-01-06", "code": "588170", "side": "buy", "shares": 5000, "price": 1.0, "fee": 0.5}]
        strat = _make_synthetic_strategy(days, fills, base_day="2026-01-02")
        before_copy = copy.deepcopy(strat)
        before_digest = cm.strategy_baseline_digest(strat)

        records = cm.reconstruct_daily_cash_records(strat)
        repo_res = cm.simulate_overnight_repo_1d(
            strat, records, cm.RepoConfig(annual_rate=0.015), base_day="2026-01-02"
        )
        mmf_res = cm.simulate_money_etf_t0_causal(
            strat,
            records,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=1.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=10000.0,
            ),
            base_day="2026-01-02",
            end_day="2026-01-09",
        )

        self.assertEqual(strat, before_copy)
        self.assertEqual(cm.strategy_baseline_digest(strat), before_digest)
        self.assertEqual(mmf_res["causal_shortfall_days"], 0)
        self.assertAlmostEqual(
            repo_res["overlay_with_dividends"]["end_equity"] - repo_res["baseline_with_dividends"]["end_equity"],
            repo_res["total_net_income_yuan"],
            places=4,
        )
        self.assertAlmostEqual(
            mmf_res["overlay_with_dividends"]["end_equity"] - mmf_res["baseline_with_dividends"]["end_equity"],
            mmf_res["total_net_income_yuan"],
            places=4,
        )

    def test_04_p103_repro_20251229_shortfall_and_causal_t1_prefund(self) -> None:
        # Exact reproduction of Codex P1-03 counterexample:
        # Fri 2025-12-26: flat 50,000 cash; weekly close plans 11,600 opening buy for Mon 2025-12-29.
        # Mon 2025-12-29: actual 09:30 opening buy = 11,522.85 RMB.
        days = ["2025-12-26", "2025-12-29", "2025-12-30"]
        fills = [
            {
                "day": "2025-12-29",
                "signal_day": "2025-12-26",
                "code": "588170",
                "side": "buy",
                "order_kind": "open_strong",
                "shares": 5100,
                "price": 1.523,
                "fee": 0.7767,
            },
            {
                "day": "2025-12-29",
                "signal_day": "2025-12-26",
                "code": "562500",
                "side": "buy",
                "order_kind": "open_normal",
                "shares": 3800,
                "price": 0.988,
                "fee": 0.3754,
            },
        ]
        plans = [
            {
                "signal_day": "2025-12-26",
                "target_day": "2025-12-29",
                "code": "588170",
                "action": "open_buy",
                "budget_yuan": 7800.0,
                "status": "filled",
            },
            {
                "signal_day": "2025-12-26",
                "target_day": "2025-12-29",
                "code": "562500",
                "action": "open_buy",
                "budget_yuan": 3800.0,
                "status": "filled",
            },
        ]
        strat = _make_synthetic_strategy(days, fills, base_day="2025-12-25")
        records = cm.reconstruct_daily_cash_records(strat, plans=plans)

        # 1) Old non-causal naive diagnostic reproduces 0.00 pre-open free cash vs 11,522.85 opening buy!
        naive = cm.simulate_money_etf_t0_causal(
            strat,
            records,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=1.0,
                min_hold_days=5,
                funding_mode="naive_intraday_upper_bound",
            ),
            base_day="2025-12-25",
            end_day="2025-12-30",
            include_daily_log=True,
        )
        self.assertFalse(naive["is_causal"])
        self.assertEqual(naive["pre_open_shortfall_days"], 1)
        sf0 = naive["pre_open_shortfall_events"][0]
        self.assertEqual(sf0["day"], "2025-12-29")
        self.assertAlmostEqual(sf0["pre_open_free_yuan"], 0.0, places=2)
        self.assertAlmostEqual(sf0["required_buy_yuan"], 11522.85, places=2)

        # 2) Diagnostic t1_plan_prefund reserves on Fri 2025-12-26 BEFORE Mon 2025-12-29 open -> 0 shortfalls!
        causal_t1 = cm.simulate_money_etf_t0_causal(
            strat,
            records,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=1.0,
                min_hold_days=5,
                funding_mode="t1_plan_prefund",
                open_gap_buffer_pct=0.05,
                allow_intraday_t0_for_limits=False,
            ),
            base_day="2025-12-25",
            end_day="2025-12-30",
            include_daily_log=True,
        )
        self.assertFalse(causal_t1["is_causal"])
        self.assertTrue(causal_t1["diagnostic_only"])
        self.assertEqual(causal_t1["causal_shortfall_days"], 0)
        # Fri 2025-12-26: reserves 11,600 * 1.0502 = 12,182.32 -> max MMF = 37,817.68 -> buys 30,000 (3 lots)
        # 20,000 minus the 3 yuan entry cost remains available.
        self.assertEqual(causal_t1["daily_log"][0]["mmf_pos_yuan"], 30000.0)
        self.assertEqual(causal_t1["daily_log"][1]["pre_open_free_yuan"], 19997.0)
        self.assertEqual(causal_t1["intraday_limit_t0_switches"], 0)
        self.assertEqual(causal_t1["daily_log"][1]["prior_overlay_fees_yuan"], 3.0)

        # 3) Strict causal working_cash_buffer (20,000) without plan logs -> also 0 shortfalls!
        records_no_plans = cm.reconstruct_daily_cash_records(strat, plans=None)
        causal_buf = cm.simulate_money_etf_t0_causal(
            strat,
            records_no_plans,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=1.0,
                min_hold_days=5,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=20000.0,
            ),
            base_day="2025-12-25",
            end_day="2025-12-30",
            include_daily_log=True,
        )
        self.assertEqual(causal_buf["causal_shortfall_days"], 0)
        # 50,000 - 20,000 buffer = 30,000 avail; with 1bp upfront entry fee 3 lots need 30,003 > 30,000 -> buys 2 lots (20,000)
        self.assertEqual(causal_buf["daily_log"][0]["mmf_pos_yuan"], 20000.0)
        self.assertEqual(causal_buf["daily_log"][1]["pre_open_free_yuan"], 29998.0)

        # 4) Fail-closed: t1_plan_prefund refuses to run without exact plan logs
        with self.assertRaises(ValueError):
            cm.simulate_money_etf_t0_causal(
                strat,
                records_no_plans,
                cm.MoneyEtfConfig(annual_rate=0.015, funding_mode="t1_plan_prefund"),
                base_day="2025-12-25",
                end_day="2025-12-30",
            )

    def test_05_explicit_redemption_timing_intraday_limits_and_upfront_fee_reservation(self) -> None:
        # A) Upfront entry & exit fee reservation test:
        # Spread = 10 bps (0.001) on 10,000 lot -> 1 lot requires 10,010.00 to buy and nets 9,990.00 to sell.
        days = ["2026-01-05", "2026-01-06"]
        # Spend 40,000 on day 0 -> 10,000.00 exact cash left (< 10,010 needed with 10 bps fee!) -> 0 MMF bought!
        fills_exact10k = [
            {"day": "2026-01-05", "code": c, "side": "buy", "shares": 8000, "price": 1.0, "fee": 0.0}
            for c in cm.DEFAULT_CODES
        ]
        strat_exact = _make_synthetic_strategy(days, fills_exact10k, base_day="2026-01-02")
        rec_exact = cm.reconstruct_daily_cash_records(strat_exact)
        res_exact = cm.simulate_money_etf_t0_causal(
            strat_exact,
            rec_exact,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=10.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=0.0,
            ),
            base_day="2026-01-02",
            end_day="2026-01-06",
            include_daily_log=True,
        )
        self.assertEqual(res_exact["daily_log"][0]["mmf_pos_yuan"], 0.0)
        self.assertEqual(res_exact["buy_switches"], 0)

        # Upfront EXIT fee reservation test:
        # Day 0 buys 40,000 plus 40 fees, leaving 9,960 free.
        # Day 1 intraday limit buy = 20,000 -> shortfall = 10,040.
        # At 10 bps exit friction, 1 lot nets only 9,990 < 10,000 -> MUST redeem 2 lots (20,000, net 19,980 >= 10,000)!
        fills_lim = [
            {"day": "2026-01-06", "code": "588170", "side": "buy", "order_kind": "dip_tier1", "shares": 10000, "price": 1.0, "fee": 0.0},
            {"day": "2026-01-06", "code": "512480", "side": "buy", "order_kind": "dip_tier1", "shares": 10000, "price": 1.0, "fee": 0.0},
        ]
        strat_lim = _make_synthetic_strategy(days, fills_lim, base_day="2026-01-02")
        rec_lim = cm.reconstruct_daily_cash_records(strat_lim)
        res_lim_ok = cm.simulate_money_etf_t0_causal(
            strat_lim,
            rec_lim,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=10.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=0.0,
                allow_intraday_t0_for_limits=True,
                intraday_t0_liquidity_ok=True,
            ),
            base_day="2026-01-02",
            end_day="2026-01-06",
            include_daily_log=True,
        )
        self.assertEqual(res_lim_ok["daily_log"][0]["mmf_pos_yuan"], 40000.0)
        self.assertEqual(res_lim_ok["daily_log"][1]["mmf_sell_intraday_limit_yuan"], 20000.0)
        self.assertEqual(res_lim_ok["intraday_limit_t0_switches"], 1)
        self.assertEqual(res_lim_ok["causal_shortfall_days"], 0)

        # B) Explicit intraday T+0 liquidity failure blocks intraday limit funding -> logs shortfall
        res_lim_illiq = cm.simulate_money_etf_t0_causal(
            strat_lim,
            rec_lim,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=10.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=0.0,
                allow_intraday_t0_for_limits=True,
                intraday_t0_liquidity_ok=False,
            ),
            base_day="2026-01-02",
            end_day="2026-01-06",
        )
        self.assertEqual(res_lim_illiq["intraday_limit_shortfall_days"], 1)
        self.assertEqual(res_lim_illiq["intraday_limit_t0_switches"], 0)

        # C) Intraday T+0 is NEVER allowed to rescue a 09:30 opening buy!
        fills_open = [
            {"day": "2026-01-06", "code": "588170", "side": "buy", "order_kind": "open_strong", "shares": 10000, "price": 1.0, "fee": 0.0},
            {"day": "2026-01-06", "code": "512480", "side": "buy", "order_kind": "open_strong", "shares": 10000, "price": 1.0, "fee": 0.0},
        ]
        strat_open = _make_synthetic_strategy(days, fills_open, base_day="2026-01-02")
        rec_open = cm.reconstruct_daily_cash_records(strat_open)
        res_open_fail = cm.simulate_money_etf_t0_causal(
            strat_open,
            rec_open,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=10.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=0.0,
                allow_intraday_t0_for_limits=True,
                intraday_t0_liquidity_ok=True,
            ),
            base_day="2026-01-02",
            end_day="2026-01-06",
        )
        self.assertEqual(res_open_fail["pre_open_shortfall_days"], 1)
        self.assertEqual(res_open_fail["intraday_limit_t0_switches"], 0)

    def test_06_order_day_reservation_and_t1_sell_proceeds_repo_and_mmf(self) -> None:
        days = ["2026-01-05", "2026-01-06", "2026-01-07"]
        fills = [
            *[{"day": "2026-01-06", "code": c, "side": "buy", "shares": 3000, "price": 1.0, "fee": 0.0} for c in cm.DEFAULT_CODES],
            {"day": "2026-01-07", "code": "512480", "side": "sell", "shares": 3000, "price": 1.0, "fee": 0.0},
            {"day": "2026-01-07", "code": "515980", "side": "sell", "shares": 3000, "price": 1.0, "fee": 0.0},
        ]
        plans = [
            {
                "signal_day": "2026-01-06",
                "target_day": "2026-01-07",
                "code": "588170",
                "action": "limit_buy",
                "budget_yuan": 12000.0,
                "status": "unfilled",
            }
        ]
        strat = _make_synthetic_strategy(days, fills, base_day="2026-01-02")
        records = cm.reconstruct_daily_cash_records(strat, plans=plans)

        self.assertAlmostEqual(records[1].buy_fill_cash, 15000.0, places=2)
        self.assertAlmostEqual(records[1].eod_cash, 35000.0, places=2)
        self.assertAlmostEqual(records[2].sell_fill_proceeds, 6000.0, places=2)
        self.assertAlmostEqual(records[2].withdrawable_eod_cash, 35000.0, places=2)
        self.assertAlmostEqual(records[2].unfilled_limit_reserved, 12000.0, places=2)

        r_post = cm.simulate_overnight_repo_1d(
            strat, records, cm.RepoConfig(annual_rate=0.015, sweep_timing="post_close_1500_1530"),
            base_day="2026-01-02", include_daily_log=True,
        )
        r_pre = cm.simulate_overnight_repo_1d(
            strat, records, cm.RepoConfig(annual_rate=0.015, sweep_timing="pre_close_1450"),
            base_day="2026-01-02", include_daily_log=True,
        )
        r_wd = cm.simulate_overnight_repo_1d(
            strat, records, cm.RepoConfig(annual_rate=0.015, sweep_timing="withdrawable_only"),
            base_day="2026-01-02", include_daily_log=True,
        )
        r_skip = cm.simulate_overnight_repo_1d(
            strat, records, cm.RepoConfig(annual_rate=0.015, skip_buy_days=True),
            base_day="2026-01-02", include_daily_log=True,
        )

        self.assertEqual([x["deployed_yuan"] for x in r_post["daily_log"]], [50000.0, 35000.0, 41000.0])
        self.assertEqual([x["deployed_yuan"] for x in r_pre["daily_log"]], [50000.0, 35000.0, 29000.0])
        self.assertEqual([x["deployed_yuan"] for x in r_wd["daily_log"]], [50000.0, 35000.0, 35000.0])
        self.assertEqual([x["deployed_yuan"] for x in r_skip["daily_log"]], [50000.0, 0.0, 41000.0])

        # Causal MMF with 20k working buffer: never double-spends the 15k buy or 12k unfilled limit reserve!
        mmf = cm.simulate_money_etf_t0_causal(
            strat,
            records,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=1.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=20000.0,
            ),
            base_day="2026-01-02",
            end_day="2026-01-07",
            include_daily_log=True,
        )
        self.assertEqual(mmf["causal_shortfall_days"], 0)
        # Day 0: 50k - 20k buf = 30k (buys 20k due to 1bp entry fee on 30k: 30,000 < 30,003!) -> free=30k
        # Day 1: buy 15k (free=30k>=15k), eod=35k, max_eod=15k -> redeems 10k -> pos=10k
        # Day 2: reserve the prior plan regardless of outcome, ignoring the later 6k sale.
        self.assertEqual(mmf["daily_log"][2]["sweep_basis"], "post_open")
        self.assertFalse(r_pre["is_causal"])
        self.assertTrue(r_pre["diagnostic_only"])
        self.assertEqual([x["mmf_pos_yuan"] for x in mmf["daily_log"]], [20000.0, 10000.0, 0.0])
        # Changing the later outcome and sale proceeds cannot change the opening sweep.
        changed = _make_synthetic_strategy(days, fills[:-2] + [{
            "day": days[2], "code": "588170", "side": "buy", "order_kind": "limit_buy",
            "shares": 100, "price": 1.0, "fee": 0.0}], base_day="2026-01-02")
        alt = cm.reconstruct_daily_cash_records(changed, plans=[dict(plans[0], status="filled")])
        other = cm.simulate_money_etf_t0_causal(
            changed, alt, cm.MoneyEtfConfig(**mmf["config"]),
            base_day="2026-01-02", end_day=days[-1], include_daily_log=True)
        self.assertEqual(other["daily_log"][2]["mmf_pos_yuan"], mmf["daily_log"][2]["mmf_pos_yuan"])

    def test_07_money_etf_friction_and_anti_churn_guard(self) -> None:
        days = [
            "2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08", "2026-01-09",
            "2026-01-12", "2026-01-13", "2026-01-14", "2026-01-15", "2026-01-16",
            "2026-01-19", "2026-01-20", "2026-01-21", "2026-01-22", "2026-01-23",
        ]
        fills = []
        for cycle_start in (0, 3, 6, 9, 12):
            for c in ("588170", "512480"):
                fills.append({"day": days[cycle_start], "code": c, "side": "buy", "shares": 10000, "price": 1.0, "fee": 0.0})
                fills.append({"day": days[cycle_start + 1], "code": c, "side": "sell", "shares": 10000, "price": 1.0, "fee": 0.0})

        strat = _make_synthetic_strategy(days, fills, base_day="2026-01-02")
        records = cm.reconstruct_daily_cash_records(strat)

        cfg_naive = cm.MoneyEtfConfig(
            annual_rate=0.012,
            lot_yuan=10000.0,
            spread_bps_per_switch=2.0,
            commission_rate=0.00005,
            min_hold_days=0,
            funding_mode="working_cash_buffer",
            working_cash_buffer_yuan=20000.0,
        )
        cfg_guard = cm.MoneyEtfConfig(
            annual_rate=0.012,
            lot_yuan=10000.0,
            spread_bps_per_switch=2.0,
            commission_rate=0.00005,
            min_hold_days=5,
            funding_mode="working_cash_buffer",
            working_cash_buffer_yuan=20000.0,
        )
        res_naive = cm.simulate_money_etf_t0_causal(strat, records, cfg_naive, base_day="2026-01-02", end_day=days[-1])
        res_guard = cm.simulate_money_etf_t0_causal(strat, records, cfg_guard, base_day="2026-01-02", end_day=days[-1])

        self.assertEqual(res_naive["causal_shortfall_days"], 0)
        self.assertEqual(res_guard["causal_shortfall_days"], 0)
        self.assertAlmostEqual(res_naive["total_spread_drag_yuan"], res_naive["turnover_yuan"] * 0.0002, places=4)
        self.assertAlmostEqual(res_naive["total_commission_yuan"], res_naive["turnover_yuan"] * 0.00005, places=4)
        self.assertGreater(res_naive["switch_count"], res_guard["switch_count"])
        self.assertGreater(res_naive["total_friction_yuan"], res_guard["total_friction_yuan"])
        self.assertGreater(res_guard["days_blocked_by_cooldown"], 0)
        self.assertGreater(res_guard["total_net_income_yuan"], res_naive["total_net_income_yuan"])

    def test_08_settled_vs_accrued_end_of_period_interest_separation(self) -> None:
        # Window ending Friday 2026-12-25:
        # - Thu 2026-12-24: Repo available_day = 2026-12-25 (SETTLED, 3 occ days); MMF next_session = 2026-12-25 (SETTLED, 1 day)
        # - Fri 2026-12-25: Repo available_day = 2026-12-28 (UNSETTLED, 1 occ day, fee paid on 12-25);
        #                   MMF next_session = 2026-12-28 (1 day in-window accrued + 2 days post-window weekend memo)
        days = ["2026-12-24", "2026-12-25"]
        strat = _make_synthetic_strategy(days, [], base_day="2026-12-23")
        records = cm.reconstruct_daily_cash_records(strat)

        # Model A: 50,000 RMB @ 1.5%
        repo = cm.simulate_overnight_repo_1d(
            strat, records, cm.RepoConfig(annual_rate=0.015), base_day="2026-12-23"
        )
        thu_gross = 50000.0 * 0.015 * 3 / 365.0
        fri_gross = 50000.0 * 0.015 * 1 / 365.0
        total_fees = 2 * (50000.0 * 0.00001)  # 0.50 * 2 = 1.00
        self.assertEqual(repo["settled_occupancy_days"], 3)
        self.assertEqual(repo["unsettled_occupancy_days"], 1)
        self.assertAlmostEqual(repo["settled_cash_interest_yuan"], thu_gross - total_fees, places=4)
        self.assertAlmostEqual(repo["accrued_unsettled_interest_yuan"], fri_gross, places=4)
        self.assertAlmostEqual(
            repo["settled_cash_interest_yuan"] + repo["accrued_unsettled_interest_yuan"],
            repo["total_net_income_yuan"],
            places=4,
        )
        self.assertAlmostEqual(
            repo["overlay_settled_only_with_dividends"]["end_equity"] - 50000.0,
            repo["settled_cash_interest_yuan"],
            places=4,
        )

        # Model B: 50,000 cash, 10,000 working buffer -> 30,000 MMF (Wait: 40,000 needs 40,004 @ 1bp -> buys 30,000!)
        mmf = cm.simulate_money_etf_t0_causal(
            strat,
            records,
            cm.MoneyEtfConfig(
                annual_rate=0.015,
                lot_yuan=10000.0,
                spread_bps_per_switch=1.0,
                min_hold_days=0,
                funding_mode="working_cash_buffer",
                working_cash_buffer_yuan=10000.0,
            ),
            base_day="2026-12-23",
            end_day="2026-12-25",
        )
        # 50k - 10k buf = 40k; at 1bp entry fee 4 lots cost 40,004 > 40,000 -> buys 3 lots = 30,000!
        self.assertAlmostEqual(mmf["avg_deployed_principal_yuan"], 30000.0, places=2)
        one_day = 30000.0 * 0.015 * 1 / 365.0
        two_days = 30000.0 * 0.015 * 2 / 365.0
        entry_fee = 30000.0 * 0.0001
        self.assertAlmostEqual(mmf["settled_cash_interest_yuan"], one_day - entry_fee, places=4)
        self.assertAlmostEqual(mmf["accrued_unsettled_interest_yuan"], one_day, places=4)
        self.assertAlmostEqual(mmf["post_window_weekend_accrual_yuan"], two_days, places=4)
        self.assertAlmostEqual(
            mmf["settled_cash_interest_yuan"] + mmf["accrued_unsettled_interest_yuan"],
            mmf["total_net_income_yuan"],
            places=4,
        )

    def test_09_per_slot_10k_stranding_and_end_to_end_frozen_study(self) -> None:
        # Per-slot 10k lot stranding check
        days = ["2026-01-05", "2026-01-06"]
        fills = [
            {"day": "2026-01-05", "code": c, "side": "buy", "shares": 3800, "price": 1.0, "fee": 0.0}
            for c in cm.DEFAULT_CODES
        ]
        strat = _make_synthetic_strategy(days, fills, base_day="2026-01-02")
        records = cm.reconstruct_daily_cash_records(strat)
        decomp = cm.decompose_cash_availability("TEST", "Test", records)
        self.assertAlmostEqual(decomp["investable_pooled_10k_yuan"], 30000.0, places=2)
        self.assertAlmostEqual(decomp["investable_per_slot_10k_yuan"], 0.0, places=2)

        replay_5 = Path("data/pf-release-20261226/replay-1y.json")
        replay_q6 = Path("data/q006-v1/replay-1y-q006.json")
        plans_q6 = Path("data/q006-v1/plans-and-fills.json")
        if not (replay_5.exists() and replay_q6.exists() and plans_q6.exists()):
            self.skipTest("Offline snapshot inputs not present")

        with self.assertRaises(ValueError):
            cm.load_replay_inputs(replay_5, replay_q6, plans_q6, expected_replay_5_sha256="0" * 64)

        pre_hash = cm.sha256_file(replay_5)
        self.assertEqual(pre_hash, cm.EXPECTED_REPLAY_1Y_SHA256)

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            result = cm.run_cash_management_study(replay_5, replay_q6, plans_q6, out_dir)

            self.assertEqual(result["remediation_version"], "P1-03_causal_v3")
            self.assertEqual(result["window"]["sessions"], 242)
            self.assertEqual(result["window"]["repo_1d_total_occupancy_days"], 365)
            self.assertEqual(result["window"]["repo_1d_settled_occupancy_days"], 364)
            self.assertEqual(result["window"]["repo_1d_unsettled_occupancy_days"], 1)
            self.assertEqual(result["window"]["money_etf_total_accrual_days"], 365)
            self.assertTrue(result["input_verification"]["baseline_immutability_verified"])
            self.assertTrue(result["input_verification"]["causal_mmf_zero_shortfalls_verified"])
            self.assertEqual(result["input_verification"]["causal_mmf_scenarios_checked"], 54)
            diagnostics = [v for s in result["strategies"].values()
                           for v in s["money_etf_t0_timing_diagnostic"].values()]
            self.assertEqual(len(diagnostics), 8)
            self.assertTrue(all(v["diagnostic_only"] and not v["is_causal"] for v in diagnostics))

            # Verify exact Codex P1-03 naive shortfall repro counts across Q001-Q006
            expected_naive_sf = {
                "Q003_NAIVE_MA40_CAP": 9,
                "Q001_TREND_CAP_SHIELD": 12,
                "Q002_TREND_CAP_HUNTER_SHADOW": 16,
                "Q004_LEFT_D_BATCH": 11,
                "Q005_MOMENTUM_ROTATION": 8,
                "Q006_COMBINED_V1": 8,
            }
            for sid, exp_sf in expected_naive_sf.items():
                s = result["strategies"][sid]
                naive = s["money_etf_t0_naive_diagnostic"]["mmf_naive_diag_10k_mh5_1bp_1.5pct"]
                self.assertEqual(naive["pre_open_shortfall_days"], exp_sf, f"Naive shortfall mismatch on {sid}")
                for scen_id, cres in s["money_etf_t0_causal"].items():
                    self.assertTrue(cres["is_causal"], f"{sid}/{scen_id} must be causal")
                    self.assertEqual(cres["causal_shortfall_days"], 0, f"{sid}/{scen_id} had shortfall")

            # Verify exact 2025-12-29 Q006 shortfall in naive diagnostic
            q6_naive_sf0 = result["strategies"]["Q006_COMBINED_V1"]["money_etf_t0_naive_diagnostic"][
                "mmf_naive_diag_10k_mh5_1bp_1.5pct"
            ]["pre_open_shortfall_events"][0]
            self.assertEqual(q6_naive_sf0["day"], "2025-12-29")
            self.assertAlmostEqual(q6_naive_sf0["pre_open_free_yuan"], 0.0, places=2)
            self.assertAlmostEqual(q6_naive_sf0["required_buy_yuan"], 11522.85, places=2)

            # Verify JSON & CSV outputs + CLI smoke
            json_out = out_dir / "cash-study-1y.json"
            csv_out = out_dir / "summary.csv"
            self.assertTrue(json_out.exists())
            self.assertTrue(csv_out.exists())
            parsed = json.loads(json_out.read_text(encoding="utf-8"))
            self.assertEqual(parsed["remediation_version"], "P1-03_causal_v3")
            with csv_out.open("r", encoding="utf-8", newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertGreater(len(rows), 100)

            rc = cm.main(
                [
                    "--replay-5", str(replay_5),
                    "--replay-q006", str(replay_q6),
                    "--q006-plans", str(plans_q6),
                    "--out-dir", tmp,
                ]
            )
            self.assertEqual(rc, 0)

        self.assertEqual(cm.sha256_file(replay_5), pre_hash)


if __name__ == "__main__":
    unittest.main()
