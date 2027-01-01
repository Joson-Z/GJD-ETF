"""Synthetic paths only. No forward ledger, public network or fees from personal data."""
import unittest
from copy import deepcopy
from datetime import date
from unittest.mock import patch

from tools import strategy_robustness as study


class StressTest(unittest.TestCase):
    def test_buy_and_hold_sleeves_drift_instead_of_daily_rebalancing(self):
        paths = {
            "a": dict(nav=[1, 2, 1], assets=[0, 1, .4], traded=[0, 2, 2]),
            "b": dict(nav=[1, 1, 2], assets=[0, .9, 1.5], traded=[0, 0, 1])}
        mixed = study.mix(paths, {"a": .5, "b": .5})
        self.assertEqual(mixed["nav"], [1, 1.5, 1.5])
        self.assertEqual(mixed["traded"], [0, 1, 1.5])
        self.assertAlmostEqual(study.exposure(mixed), .95/1.5)
        with self.assertRaisesRegex(ValueError, "bad_mix"):
            study.mix(paths, {"a": .6, "b": .5})
        paths["b"]["nav"].pop()
        with self.assertRaisesRegex(ValueError, "unaligned"):
            study.mix(paths, {"a": .5, "b": .5})

    def test_matched_exposure_cash_has_no_return_fee_or_leverage(self):
        path = dict(nav=[1, .75, 1.25], assets=[0, .6, .9], traded=[0, 1, 1])
        reduced = study.with_cash(path, .6)
        ratio = study.exposure_control(path, study.exposure(reduced))
        self.assertAlmostEqual(ratio, .6)
        self.assertEqual(reduced["nav"], [1, .85, 1.15])
        self.assertEqual(reduced["traded"], [0, .6, .6])
        self.assertEqual(study.exposure(study.with_cash(path, 0)), 0)
        with self.assertRaisesRegex(ValueError, "no_leverage"):
            study.with_cash(path, 1.1)
        with self.assertRaisesRegex(ValueError, "unreachable_exposure"):
            study.exposure_control(path, 1.0)

    def test_quarterly_path_includes_first_move_and_no_period_reset(self):
        dates = ["2025-12-31", "2026-03-31", "2026-04-01"]
        row = study.mix_report(dates, dict(nav=[1, 2, 1.6], assets=[0, 1, 1], traded=[0, 0, 0]))
        self.assertEqual(row["quarterly"]["2026Q1"]["return_pct"], 100)
        self.assertEqual(row["quarterly"]["2026Q2"]["return_pct"], -20)
        self.assertEqual(row["extra_bps"]["0"]["return_pct"], 60)

    def test_prefix_detects_changes_to_trades_prices_and_dividends(self):
        old = dict(daily=[dict(day="b", equity=1)], fills=[dict(day="b", price=1)],
                   with_dividends=dict(equity_by_day={"a": 1, "b": 1}))
        short = dict(base_day="a", end_day="b", strategies={"TEST": old})
        full = deepcopy(short)
        full["end_day"] = "c"
        full["strategies"]["TEST"]["daily"].append(dict(day="c", equity=1))
        study.check_prefix(full, short)
        for part in ("daily", "fills", "with_dividends"):
            broken = deepcopy(short)
            block = broken["strategies"]["TEST"][part]
            if part == "with_dividends":
                block["equity_by_day"]["b"] = 2
            else:
                block.clear()
            with self.assertRaisesRegex(ValueError, "prefix_"):
                study.check_prefix(full, broken)

    def test_historical_extension_never_changes_default_engine_or_accepts_wrong_range(self):
        before = dict(study.replay.SPLITS)
        with patch.object(study.replay, "replay") as call, self.assertRaisesRegex(ValueError, "study_range"):
            study.run(None, date(2025, 12, 31), date(2026, 12, 17), ledger="wrong")
        call.assert_not_called()
        self.assertEqual(study.replay.SPLITS, before)

    def test_cost_hits_buy_and_sell_on_execution_date_without_mutating_path(self):
        fills = [{"signal_day": "a", "day": "b", "side": "buy", "price": 1, "shares": 100},
                 {"signal_day": "b", "day": "c", "side": "sell", "price": 1, "shares": 100}]
        curve = [100, 100, 100]
        result = study.shocks(list("abc"), curve, fills)
        self.assertEqual(result["fills"], 2)
        self.assertEqual(result["gross_traded_over_start_pct"], 200)
        self.assertEqual(result["extra_bps"]["0"]["return_pct"], 0)
        self.assertEqual(result["extra_bps"]["5"]["return_pct"], -.1)
        self.assertEqual(result["extra_bps"]["10"]["max_drawdown_pct"], -.2)
        self.assertEqual(curve, [100]*3)

    def test_same_day_and_early_signals_do_not_count_as_t_plus_one(self):
        for signal, target in [("a", "a"), ("b", "a"), ("b", "b"), ("a", "c"), ("b", "d")]:
            fill = dict(signal_day=signal, day=target, side="buy", price=1, shares=100)
            with self.subTest(signal=signal, target=target), self.assertRaisesRegex(ValueError, "execution_day"):
                study.shocks(list("abc"), [100]*3, [fill])

    def test_wrong_order_or_duplicate_dates_rejected(self):
        for days in ("aba", "cba"):
            with self.assertRaisesRegex(ValueError, "date_mismatch"):
                study.shocks(list(days), [100]*3, [])

    def test_peak_recovery_resets_underwater_age(self):
        stats = study.metrics([100, 90, 95, 100, 120, 60, 90, 119])
        self.assertEqual(stats["longest_underwater"], 3)
        self.assertEqual(stats["max_drawdown_pct"], -50)
        self.assertEqual(stats["return_pct"], 19)
        with self.assertRaisesRegex(ValueError, "invalid_curve"):
            study.metrics([1, float("nan")])

    def test_best_five_flat_is_compounded_and_never_removes_losses(self):
        out, _ = study.sensitivity([100, 120, 60, 120])
        self.assertEqual(out["best_five_flat_pct"], -50)
        self.assertEqual(out["gain_days_removed"], 2)
        self.assertIsNone(out["worst_20_pct"])
        out, _ = study.sensitivity([100, 90, 80])
        self.assertEqual(out["gain_days_removed"], 0)
        self.assertEqual(out["best_five_flat_pct"], -20)
        out, _ = study.sensitivity([2**i for i in range(8)])
        self.assertEqual(out["gain_days_removed"], 5)
        self.assertEqual(out["best_five_flat_pct"], 300)

    def test_rolling_window_uses_the_close_before_the_first_return(self):
        out, _ = study.sensitivity([100]+[95]*20+[80]*40)
        self.assertAlmostEqual(out["worst_20_pct"], (80/95-1)*100, places=4)
        self.assertEqual(out["worst_60_pct"], -20)

    def test_missing_shares_live_inputs_and_non_strict_runs_rejected(self):
        raw = dict(kind="historical_reconstruction", forward_days=0,
                   execution={"strict": True}, share_gaps={})
        for bad in [dict(share_gaps={"day": 1}), dict(kind="live"),
                    dict(forward_days=1), dict(execution={"strict":False})]:
            with self.assertRaisesRegex(ValueError, "unverified_replay"):
                study.analyze({**raw, **bad})
