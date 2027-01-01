"""Independent arithmetic and adverse cases for A2. No database reads."""
import contextlib
from copy import deepcopy
from dataclasses import replace
from datetime import date, timedelta
import io
import math
from types import SimpleNamespace
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch

from tools import strategy_event_study as lab
from tools import strategy_event_view as view
from tools import strategy_events as ev
from tools import strategy_risk_pair as pair

A, B, C, D, BASE = pair.CODES


def day_grid(size):
    return tuple((date(2026, 1, 5)+timedelta(days=i)).isoformat() for i in range(size))


def zeros(v=0):
    return dict.fromkeys(pair.CODES, v)


def path(nav, *, dates=None):
    n = len(nav)
    return pair.PathData(dates or day_grid(n), tuple(nav), (0.,)*n, (0.,)*n, 0., 0, 1., zeros(),
                         tuple(zeros() for _ in nav[1:]))


def fill(code, side="sell", price=10., n=100, fee=.1, *, day="2026-01-06", signal="2026-01-05"):
    return dict(day=day, code=code, side=side, price=price, shares=n, fee=fee, signal_day=signal)


def context(dates, holdings):
    n = len(dates)
    daily = [dict(day=d, shares=zeros() | h) for d, h in zip(dates[1:], holdings, strict=True)]
    m = {(d, c): 10. for d in dates for c in pair.CODES}
    return path([1.]*n, dates=dates), dict(daily=daily, fills=[]), m


class ShieldTests(unittest.TestCase):
    def test_weakest_decile_ceiling_unambiguously_tied_on_earliest_date(self):
        x = path([1., .95, .95, 1.02]+[1.01]*18)
        control = dict.fromkeys(x.days, 1.)
        result = ev.downside(dict(Q001=x, Q003=path([1.]*22)), control)
        self.assertEqual(result["tail_count"], 3)
        self.assertEqual(result["weak_dates"], list(x.days[1:4]))
        self.assertEqual(result["strong_dates"], list(x.days[1:4]))
        row = result["by_cost"]["0"]["values"]["Q001"]
        self.assertAlmostEqual(row["weak_mean_pct"], 100*(-.05+1.02/.95-1)/3)
        self.assertAlmostEqual(row["drawdown_pct"], -5.)
        self.assertEqual(row["worst20_span"], [x.days[1], x.days[20]])
        self.assertAlmostEqual(row["worst20_pct"], 1.)
        self.assertFalse(result["consistent"])

    def test_uses_pool_not_strategy_for_pressure_days_and_compounds_window(self):
        x = path([1.3**i for i in range(21)])
        y = path([.98**i for i in range(21)])
        control = dict(zip(x.days, [1.]*19+[.9, .1], strict=True))
        result = ev.downside(dict(Q001=x, Q003=y), control)
        self.assertEqual(result["weak_dates"], [x.days[-1], x.days[-2]])
        self.assertTrue(result["consistent"])
        row = result["by_cost"]["0"]["differences_pp"]
        self.assertAlmostEqual(row["weak_mean_pct"], 32.)
        self.assertAlmostEqual(row["worst20_pct"], 100*(1.3**20-.98**20))

    def test_one_failed_shock_disqualifies_full_claim(self):
        x = path([1.]+[.999]*20)
        x = replace(x, traded=(0.,)+(2.,)*20)
        y = path([1.]+[.9975]*20)
        result = ev.downside(dict(Q001=x, Q003=y), dict.fromkeys(x.days, 1.))
        self.assertTrue(all(result["by_cost"]["0"]["improved"].values()))
        self.assertFalse(any(result["by_cost"]["10"]["improved"].values()))
        self.assertFalse(result["consistent"])

    def test_unavailable_or_misaligned_market_input_blocks_comparison(self):
        x = path([1.]*21)
        control = dict.fromkeys(x.days, 1.)
        for other, market in [(path([1.]*20), control), (x, {}), (x, control | {x.days[0]:0.}),
                              (x, control | {x.days[0]:math.inf}), (replace(x, days=x.days[::-1]), control)]:
            with self.subTest(size=len(market)), self.assertRaises(ValueError):
                ev.downside(dict(Q001=x, Q003=other), market)

    def test_only_registered_calibrations_use_prior_sample_and_round_down(self):
        curves = dict(Q001=[1., .8, 1.05], Q003=[1., .9, 1.03])
        risk, cash = pair.pair_budgets(curves, "Q001", seed=10.)
        self.assertLessEqual(cash["Q001"], 10*risk["Q003"]/risk["Q001"])
        self.assertGreater(cash["Q001"]+.01, 10*risk["Q003"]/risk["Q001"])
        self.assertEqual(cash["Q003"], 10.)
        with self.assertRaises(ValueError):
            pair.pair_budgets(curves, "Q004")
        with self.assertRaises(ValueError):
            pair.budgets(curves)
        with self.assertRaisesRegex(ValueError, "overlap_in_calibration"):
            test = {k:path(v) for k, v in curves.items()}
            lab._shield(test, test, {})


class EntitlementTests(unittest.TestCase):
    def test_no_entitlement_before_purchase_and_no_split_before_start(self):
        t = day_grid(7)
        actions = {(A, t[0]): 3., (A, t[1]): 2., (A, t[3]): 2., (A, t[5]): 1.5, (A, t[6]): 2.}
        div = ((A, t[0], t[1], t[1], 1., ""), (B, t[1], t[2], t[4], 1., ""),
               (A, t[1], t[2], t[5], .05, ""), (A, t[4], t[5], t[6], .02, ""),
               (A, t[5], t[6], t[6], 3., ""))
        value = ev.terminal_unit(A, t[1], t[5], {(t[5], A): 2.}, splits=actions, dividends=div)
        self.assertAlmostEqual(value, 6.09)

    def test_bad_mark_fails_even_for_an_eligible_exit(self):
        for invalid in (None, .0, -.01, math.nan, math.inf):
            end = "2026-01-07"
            marks = {(end, A): invalid} if invalid is not None else {}
            with self.assertRaises(ValueError):
                ev.exit_effect([fill(A)], end, marks, 0)

    def test_same_symbol_exit_together_weighted_by_gross_and_one_sided_fee(self):
        d = "2026-01-08"
        fills = [fill(A, fee=1.), fill(A, price=12., n=200, fee=2.)]
        value = ev.exit_effect(fills, d, {(d, A):11.}, 5)
        self.assertAlmostEqual(value, 100*((3400-3-3300)/3400-.0005))
        with self.assertRaises(ValueError):
            ev.exit_effect([*fills, fill(C)], d, {}, 0)

    def test_same_day_change_includes_both_fees_and_symmetric_friction(self):
        d = "2026-01-06"
        fills = [fill(A, fee=1.), fill(B, "buy", 12., 300, 3.6)]
        value = ev.switch_effect(fills, d, {(d, A): 9., (d, B): 13.}, 10)
        self.assertAlmostEqual(value, 100*(.998*13/12/1.002-.9))

    def test_two_sold_two_bought_equal_weights_not_trade_size_weighted(self):
        d = "2026-01-08"
        m = {(d, A):9., (d, B):10., (d, C):11., (d, D):12.}
        fills = [fill(A, fee=1.), fill(B, n=400, fee=12.),
                 fill(C, "buy", n=500, fee=20.), fill(D, "buy", fee=2.)]
        value = ev.switch_effect(fills, d, m, 0)
        self.assertAlmostEqual(value, 100*(.998*(1.1/1.004+1.2/1.002)/2-.95))

    def test_mixed_dates_duplicates_impossible_fee_and_sides_fail(self):
        for second in (fill(A, "buy"), fill(B), fill(B, "buy", fee=-1.),
                       fill(B, "buy", day="2026-01-07"), fill(C, "buy", fee=999.9)):
            with self.subTest(second=second), self.assertRaises(ValueError):
                ev.switch_effect([fill(A), second], "2026-01-08",
                                 {("2026-01-08", c):1. for c in pair.CODES}, 10)

    def test_never_invent_zero_or_mistake_repeated_date_for_more_samples(self):
        unknown = dict(day="x", effect_pp=None)
        one = dict(day="a", effect_pp={"0": 1., "5": .9, "10": .8})
        x = ev.describe_events([unknown, *([one]*6)])
        self.assertEqual((x["censored"], x["complete"], x["distinct_days"]), (1, 6, 1))
        self.assertFalse(x["sufficient_dates"])
        for y in ([], [unknown]):
            self.assertIsNone(ev.describe_events(y)["costs"]["0"])
        passed = ev.describe_events([dict(one, day=i) for i in range(5)])
        self.assertEqual(ev.switch_verdict([passed, x]), "insufficient")
        self.assertEqual(ev.switch_verdict([passed, passed]), "consistent")
        neutral = deepcopy(passed)
        neutral["costs"]["10"]["median_pp"] = 0.
        self.assertEqual(ev.switch_verdict([passed, neutral]), "not_consistent")
        with self.assertRaisesRegex(ValueError, "require_both"):
            ev.switch_verdict([passed])


def left_case(size=9):
    days = day_grid(size)
    p, s, m = context(days, [{A:100}, {A:100}, {}, {}, {B:100}]+[{B:100}]*(size-6))
    obs = {d: {c:dict(emergency=False, pending=False, crash=0, closed=0) for c in pair.CODES}
           for d in days[1:]}
    obs[days[1]][A]["crash"] = 1
    obs[days[2]][A].update(emergency=True, pending=True)
    obs[days[3]][A].update(emergency=True, closed=1)
    obs[days[4]][A]["emergency"] = True
    s["fills"] = [fill(A, "buy"), fill(A, n=60, day=days[3], signal=days[2]),
                  fill(A, n=40, day=days[3], signal=days[2]),
                  fill(B, "buy", day=days[5], signal=days[4])]
    p.daily_pnl[2][A] = -.03
    p.daily_pnl[4][B] = .01
    p = replace(p, nav=(1., 1., 1., .97, .97)+(.98,)*(size-5))
    return p, s, obs, m


class CycleTests(unittest.TestCase):
    def test_multiple_legs_one_exit_open_cycle_flat_pause_and_retry_are_separate(self):
        p, s, obs, m = left_case()
        m[p.days[-1], A] = 9.
        a = ev.left_cycles(p, s, obs, m)
        self.assertEqual((a["flat_pauses"], a["blocked_slot_days"], a["exit_count"]), (1, 1, 1))
        self.assertEqual(a["cycles"][0]["state"], "emergency")
        self.assertEqual(a["cycles"][1]["state"], "open")
        self.assertIsNone(a["cycles"][1]["end"])
        self.assertEqual(a["totals"]["open"]["pnl_pp"], 1.)
        self.assertEqual(a["totals"]["reserve"]["pnl_pp"], -3.)
        self.assertEqual(a["totals"]["regular"]["pnl_pp"], 1.)
        self.assertEqual(a["exits"][0]["orders"], 2)
        self.assertEqual(a["exits"][0]["horizons"]["5"]["end"], p.days[-1])
        self.assertAlmostEqual(a["exit_review"]["5"]["costs"]["0"]["mean_pp"], 9.98)
        self.assertEqual(a["exit_review"]["20"]["censored"], 1)
        self.assertIsNone(a["exit_review"]["20"]["costs"]["5"])

    def test_minimum_complete_horizon_includes_only_days_after_exit(self):
        p, s, obs, m = left_case(24)
        m[p.days[-1], A] = 11.
        result = ev.left_cycles(p, s, obs, m)
        self.assertAlmostEqual(result["exit_review"]["20"]["costs"]["0"]["median_pp"], -10.02)
        self.assertEqual(result["exit_review"]["20"]["distinct_days"], 1)

    def test_nonempty_ordinary_close_is_not_an_emergency(self):
        p, s, obs, m = left_case()
        obs[p.days[2]][A].update(pending=False, emergency=False)
        obs[p.days[3]][A].update(emergency=False)
        row = ev.left_cycles(p, s, obs, m)
        self.assertEqual(row["profit_closures"], 1)
        self.assertEqual(row["exit_count"], 0)

    def test_dropped_fill_from_future_or_counter_disagreement_is_rejected(self):
        for bad in ("omitted", "lookahead", "not_closed", "false_crash", "ignored_pending",
                    "wrong_total", "negative_position", "unowned_pnl", "bad_day"):
            p, s, obs, m = left_case()
            if bad == "omitted":
                s["fills"].pop()
            elif bad == "lookahead":
                s["fills"][0]["signal_day"] = p.days[1]
            elif bad == "not_closed":
                obs[p.days[3]][A]["closed"] = 0
            elif bad == "false_crash":
                obs[p.days[2]][A]["crash"] = 1
            elif bad == "ignored_pending":
                obs[p.days[2]][A]["emergency"] = False
            elif bad == "wrong_total":
                p = replace(p, nav=(*p.nav[:-1], 1.))
            elif bad == "negative_position":
                s["daily"][0]["shares"][A] = -100
            elif bad == "unowned_pnl":
                p.daily_pnl[1][D] += .1
            else:
                s["daily"][0]["day"] = p.days[0]
            with self.subTest(case=bad), self.assertRaises(ValueError):
                ev.left_cycles(p, s, obs, m)


def rotations(stop="2026-01-16", *, uneven=False):
    days = ("2025-12-31", "2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08",
            "2026-01-09", "2026-01-12", "2026-01-13", "2026-01-14", "2026-01-15", "2026-01-16")
    dates = days[:days.index(stop)+1]
    targets = {A:100, B:100} if uneven else {A:100}
    p, s, m = context(dates, [{C:100}]*5+[targets]*(len(dates)-6))
    info = {d:dict(selected=[C] if d < days[6] else list(targets), retry=False) for d in dates[1:]}
    s["fills"] = [fill(C, "buy", day=days[1], signal=days[0]), fill(C, day=days[6], signal=days[5])]
    for c in targets:
        s["fills"].append(fill(c, "buy", day=days[6], signal=days[5]))
    return p, s, info, m


class RotationTests(unittest.TestCase):
    def test_holiday_week_and_next_week_cutoff_use_official_calendar(self):
        p, s, info, m = rotations()
        q = ev.rotation(p, s, info, m)
        self.assertEqual(q["scheduled"], 2)
        self.assertEqual(q["calendar"][0]["signal"], "2025-12-31")
        self.assertEqual(q["calendar"][0]["kind"], "only_buy")
        self.assertEqual(q["switches"][0]["end"], "2026-01-16")
        self.assertEqual(q["review"]["complete"], 1)

    def test_partial_final_week_has_no_forced_endpoint(self):
        q = ev.rotation(*rotations("2026-01-15"))
        self.assertEqual(q["review"]["censored"], 1)
        self.assertIsNone(q["switches"][0]["end"])
        self.assertIsNone(q["switches"][0]["effect_pp"])

    def test_unbalanced_legs_retries_and_benchmark_do_not_become_switches(self):
        q = ev.rotation(*rotations(uneven=True))
        self.assertEqual(q["counts"]["uneven"], 1)
        self.assertEqual(q["calendar"][-1]["bought"], sorted([A, B]))
        self.assertEqual(q["switches"], [])
        self.assertEqual(q["concentration"]["both_days"], 5)
        p, s, info, m = rotations()
        info["2026-01-12"]["retry"] = True
        q = ev.rotation(p, s, info, m)
        self.assertEqual(q["counts"]["retry"], 1)
        self.assertEqual(q["switches"], [])
        for chosen in ([A, BASE], [A, A], [A, "other"], [D], [A, B, C]):
            info["2026-01-12"]["selected"] = chosen
            with self.subTest(chosen=chosen), self.assertRaises(ValueError):
                ev.rotation(p, s, info, m)

    def test_off_schedule_sell_and_no_fill_are_observable_but_not_eligible(self):
        p, s, info, m = rotations()
        s["fills"] = [s["fills"][0], fill(C, day=p.days[2], signal=p.days[1])]
        for row in s["daily"][1:]:
            row["shares"] = zeros()
        q = ev.rotation(p, s, info, m)
        self.assertEqual([c["kind"] for c in q["calendar"]], ["only_buy", "off_schedule", "no_fill"])
        self.assertEqual(q["review"]["events"], 0)
        s["fills"].pop()
        with self.assertRaisesRegex(ValueError, "rotation_inventory"):
            ev.rotation(p, s, info, m)

    def test_drawdown_includes_trough_excludes_last_equal_peak(self):
        p, s, m = context(day_grid(5), [{A:100}, {A:100, B:100}, {A:100, B:100}, {C:100}])
        p = replace(p, nav=(1., 1.1, 1.1, .88, 1.2))
        p.daily_pnl[0][A] = .10
        p.daily_pnl[2][A] = -.12
        p.daily_pnl[2][B] = -.10
        x = ev.overlap(p, s["daily"], m)
        self.assertEqual((x["both_days"], x["holding_days"], x["semiconductor_days"]), (2, 4, 3))
        self.assertEqual(x["peak"], p.days[2])
        self.assertEqual(x["trough"], p.days[3])
        self.assertAlmostEqual(x["drawdown_contribution_pp"], -20.)
        p.daily_pnl[2][A] += .01
        with self.assertRaisesRegex(ValueError, "peak_to_trough"):
            ev.overlap(p, s["daily"], m)

    def test_flat_exposure_or_no_drawdown_marked_unknown(self):
        p, s, m = context(day_grid(3), [{}, {}])
        x = ev.overlap(p, s["daily"], m)
        self.assertIsNone(x["both_pct"])
        self.assertIsNone(x["drawdown_contribution_pp"])
        self.assertIsNone(x["peak"])
        s["daily"][0]["shares"][BASE] = 100
        with self.assertRaisesRegex(ValueError, "rotation_cap"):
            ev.overlap(p, s["daily"], m)

    def test_all_five_counts_strategies_not_number_of_funds(self):
        raw = {"strategies": {sid: {"daily": [
            dict(day="d1", shares={A:10, B:10}), dict(day="d2", shares={A:0, B:0})]}
            for sid in lab.IDS.values()}}
        data = lab._all_overlap(raw, ("base", "d1", "d2"))
        self.assertEqual(data["number_exposed_days"], [1, 0, 0, 0, 0, 1])


class IsolationTests(unittest.TestCase):
    def test_no_unreviewed_values_can_enter_view(self):
        with self.assertRaisesRegex(ValueError, "unreviewed"):
            view.render({"plan_commit":"<script>1</script>"})
        with patch.object(lab, "run") as live, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(view.main(["--any"]), 2)
            live.assert_not_called()

    def test_view_output_is_reproducible_and_does_not_replace_other_content(self):
        with TemporaryDirectory() as tmp, patch.object(lab, "run", return_value={}), \
                patch.object(view, "render", return_value="离线"), contextlib.redirect_stdout(io.StringIO()), \
                patch.object(view, "FOLDER", Path(tmp).resolve() / "sub"):
            self.assertEqual(view.main(["--run-history"]), 0)
            self.assertEqual(view.main(["--run-history"]), 0)
            out = view.FOLDER / "comparison.html"
            self.assertEqual(out.read_bytes(), "离线".encode())
            out.write_bytes(b"different")
            with self.assertRaisesRegex(ValueError, "refuse_unrelated"):
                view.main(["--run-history"])
            self.assertEqual(out.read_bytes(), b"different")

    def test_isolated_settlement_removed_after_error(self):
        with self.assertRaisesRegex(ValueError, "isolated"):
            lab._trace(pair.replay, pair.BASE, pair.PIVOT)
        def fail(*args):
            raise ArithmeticError
        marker = object()
        engine = SimpleNamespace(SEED=pair.SEED, _settle=marker, replay=fail)
        with self.assertRaises(ArithmeticError):
            lab._trace(engine, pair.BASE, pair.PIVOT)
        self.assertIs(engine._settle, marker)

    def test_digest_refuses_nonfinite_and_ignores_key_order(self):
        self.assertEqual(lab.result_digest(dict(x=1,y=2)), lab.result_digest(dict(y=2,x=1)))
        with self.assertRaises(ValueError):
            lab.result_digest(dict(a=math.nan))

    def test_refuse_alternate_source_and_do_not_open_history_by_default(self):
        with patch.object(lab, "run") as runner, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(lab.main([]), 2)
            self.assertEqual(lab.main(["--run-history", "--source=x"]), 2)
            runner.assert_not_called()


if __name__ == "__main__":
    unittest.main()
