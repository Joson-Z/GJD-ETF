"""Known-answer tests for the offline A2 pair. No history file or forward account is opened."""
from collections import defaultdict
from contextlib import redirect_stderr
from copy import deepcopy
from dataclasses import replace
from datetime import date, timedelta
from decimal import localcontext
from io import StringIO
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from tools import strategy_risk_pair as pair
from tools import strategy_risk_view as view


def series(values, *, start=date(2026, 1, 1)):
    dates = tuple((start+timedelta(days=i)).isoformat() for i in range(len(values)))
    return pair.PathData(dates, tuple(values), tuple([0.]*len(values)),
                         tuple([0.]*len(values)), 0., 0, 1., {})


def manufactured():
    days = ["2026-07-01", "2026-07-02", "2026-07-03", "2026-07-06", "2026-07-07"]
    code = "512480"
    seed = pair.SEED/2
    total = seed*len(pair.CODES)
    sid, version = pair.PAIR["Q002"]
    fills = [
        dict(code=code, signal_day=days[0], day=days[1], shares=100, side="buy", price=10., fee=.1),
        dict(code=code, signal_day=days[3], day=days[4], shares=200, side="sell", price=5.6,
             fee=pair.replay.pf.calc_trade_fee(1120, "sell", "etf", pair.replay.EXECUTION)),
    ]
    fees = sum(f["fee"] for f in fills)
    closes, daily = {}, []
    for day, shares, price, change in zip(days[1:], (100, 200, 200, 0), (10., 5., 5.5, 5.5),
                                          (-1000.1, -1000.1, -1000.1, 120-fees), strict=True):
        qty = dict.fromkeys(pair.CODES, 0)
        qty[code] = shares
        equity = dict.fromkeys(pair.CODES, seed)
        equity[code] += change + shares*price
        for c in pair.CODES:
            closes[day, c] = price
        daily.append(dict(day=day, shares=qty, cash=total+change, equity=sum(equity.values()),
                          equity_per_code=equity))
    dividends = pair.replay._with_dividends({days[0]: total, **{r["day"]: r["equity"] for r in daily}},
                                            {r["day"]: r["shares"] for r in daily})
    strategy = dict(version=version, daily=daily, fills=fills, fees=round(fees, 2),
                    trade_count=len(fills), with_dividends=dividends)
    raw = dict(kind="historical_reconstruction", forward_days=0, share_gaps={}, initial_cash=total,
               execution=dict(strict=True, commission_rate=.0001, min_commission=.1),
               base_day=days[0], start_day=days[1], end_day=days[-1], sessions=4, checked_settlements=100,
               core_protocol=pair.CORE, extension_protocol=pair.EXTENSION,
               splits=[dict(code=code, day=days[2], ratio=2), dict(code="588170", day=days[3], ratio=3)],
               strategies={sid: strategy})
    return raw, days, seed, closes


class Calibration(unittest.TestCase):
    def test_estimator_uses_preperiod_only_one_pass_floor_without_borrowing(self):
        train = {"Q002": [1., 1.125, 1.125*.875], "Q003": [1., 1.0625, 1.0625*.9375]}
        with localcontext() as ctx:
            ctx.prec = 2
            risks, funds = pair.budgets(train, seed=101.01)
        self.assertEqual(funds, {"Q002": 50.5, "Q003": 101.01})
        self.assertAlmostEqual(risks["Q002"], math.sqrt(2)*.125)
        self.assertAlmostEqual(risks["Q002"]/risks["Q003"], 2)
        self.assertEqual(pair.budgets(dict(Q002=train["Q003"], Q003=train["Q002"]),
                                      seed=101.01)[1]["Q002"], 101.01)

    def test_bad_variance_missing_pair_or_zero_budget_cannot_generate_result(self):
        valid = [1, 2, 1]
        for values in ([1], [1, 2], [1, 0, 1], [1, 1, 1], [1, -1, 1], [1, float("nan"), 2],
                       [1, 2, float("inf")]):
            with self.assertRaises(ValueError):
                pair.budgets(dict(Q002=values, Q003=valid))
        with self.assertRaises(ValueError):
            pair.budgets(dict(Q003=valid))
        with self.assertRaises(ValueError):
            pair.budgets(dict(Q002=valid, Q003=valid), seed=.001)

    def test_research_engine_does_not_change_registered_rules_or_seed(self):
        before = (pair.replay.SEED, pair.replay.TOTAL, dict(pair.replay.SPLITS))
        altered = pair._isolated(pair.SEED/2)
        self.assertIsNot(altered, pair.replay)
        self.assertEqual((altered.SEED, altered.TOTAL), (pair.SEED/2, pair.TOTAL/2))
        self.assertEqual((pair.replay.SEED, pair.replay.TOTAL, pair.replay.SPLITS), before)
        self.assertIs(altered.pf, pair.replay.pf)
        with self.assertRaises(ValueError):
            pair._isolated(pair.SEED+1)

    def test_no_account_or_alternate_input_arguments(self):
        stderr = StringIO()
        with redirect_stderr(stderr), patch.object(pair, "run", side_effect=AssertionError):
            self.assertEqual(pair.main(["--run-history", "untrusted-file"]), 2)
            self.assertNotIn("untrusted-file", stderr.getvalue())

    def test_reject_hot_or_revised_input_before_engine_execution(self):
        with TemporaryDirectory() as tmp:
            db = Path(tmp).resolve()/"dummy.sqlite"
            db.write_bytes(b"unrecognized")
            with patch.object(pair, "HISTORY", db), patch.object(pair, "RADAR", db), \
                 patch.object(pair, "calibrate", side_effect=AssertionError):
                with self.assertRaisesRegex(ValueError, "new_input_version"):
                    pair.run()
                db.with_name(db.name+"-wal").touch()
                with self.assertRaisesRegex(ValueError, "hot_database"):
                    pair.run()


class Reconstruction(unittest.TestCase):
    def setUp(self):
        self.raw, self.days, self.seed, self.closes = manufactured()
        self.row = self.raw["strategies"][pair.PAIR["Q002"][0]]

    def results(self):
        return pair.reconstruct(self.raw, "Q002", self.days, self.seed, self.closes)

    def test_reserve_remains_cash_and_double_share_at_half_price_is_pnl_neutral(self):
        before = deepcopy(self.raw)
        path = self.results()
        self.assertEqual(path.allocation, .5)
        self.assertAlmostEqual(path.nav[1], 1-.1/pair.TOTAL)
        self.assertEqual(path.nav[1], path.nav[2])
        self.assertEqual(path.daily_pnl[1]["512480"], 0)
        self.assertAlmostEqual(path.daily_pnl[2]["512480"], 100/pair.TOTAL)
        self.assertAlmostEqual((path.nav[-1]-1)*pair.TOTAL, 120-path.fees*pair.TOTAL)
        self.assertAlmostEqual(sum(path.contributions.values()), path.nav[-1]-1)
        self.assertAlmostEqual(path.traded[-1], 2120/pair.TOTAL)
        self.assertEqual(before, self.raw)

    def test_cash_dividend_once_and_separate_from_split_effect(self):
        with patch.object(pair.replay, "DIVIDENDS",
                          (("512480", self.days[2], self.days[3], self.days[4], .05, "fixture"),)):
            daily = self.row["daily"]
            self.row["with_dividends"] = pair.replay._with_dividends(
                {self.days[0]: self.seed*5, **{r["day"]: r["equity"] for r in daily}},
                {r["day"]: r["shares"] for r in daily})
            path = self.results()
            self.assertAlmostEqual(path.daily_pnl[2]["512480"], 110/pair.TOTAL)
            self.assertAlmostEqual((path.nav[-1]-1+path.fees)*pair.TOTAL, 130)

    def test_one_fill_cannot_be_both_prepositioned_and_same_day_sale(self):
        sell = dict(self.row["fills"][0], side="sell")
        self.row["fills"].append(sell)
        self.row.update(trade_count=3, fees=round(sum(f["fee"] for f in self.row["fills"]), 2))
        with self.assertRaisesRegex(ValueError, "same_day_sale"):
            self.results()

    def test_run_contract_strict_protocol_coverage_and_window(self):
        for override in (dict(kind="live"), dict(forward_days=2), dict(share_gaps={"missing": True}),
                         dict(sessions=3), dict(base_day=self.days[1]), dict(checked_settlements=99),
                         dict(execution=dict(self.raw["execution"], strict=False)), dict(initial_cash=1),
                         dict(core_protocol="wrong"), dict(extension_protocol="wrong"), dict(splits=[]),
                         dict(splits=self.raw["splits"]*2)):
            with self.assertRaises(ValueError):
                pair.reconstruct(dict(self.raw, **override), "Q002", self.days, self.seed, self.closes)

    def test_execution_evidence_rechecked_against_daily_cash_and_prices(self):
        for edit in (lambda s: s.update(version=0), lambda s: s["daily"][0].update(cash=0),
                     lambda s: s["daily"][1]["shares"].update({"512480": 100}),
                     lambda s: s["fills"][0].update(signal_day=self.days[1]),
                     lambda s: s["fills"][0].update(shares=101), lambda s: s["fills"][0].update(fee=0.),
                     lambda s: s["fills"][0].update(code="other"), lambda s: s["daily"].pop(),
                     lambda s: s.update(with_dividends={}), lambda s: s.update(trade_count=900)):
            raw = deepcopy(self.raw)
            edit(raw["strategies"][pair.PAIR["Q002"][0]])
            with self.assertRaises(ValueError):
                pair.reconstruct(raw, "Q002", self.days, self.seed, self.closes)
        self.closes[self.days[2], "512480"] = 10.
        with self.assertRaisesRegex(ValueError, "slot_mark"):
            self.results()

    def test_fees_and_additional_friction_count_buy_and_sell_on_their_own_day(self):
        path = self.results()
        nav = pair.cost_path(path, 10)
        self.assertAlmostEqual(nav[1], path.nav[1]-1/pair.TOTAL)
        self.assertAlmostEqual(nav[-1], path.nav[-1]-2.12/pair.TOTAL)
        self.assertAlmostEqual(nav[1], nav[2])
        self.assertEqual(path.nav, pair.cost_path(path, 0))
        with self.assertRaises(ValueError):
            pair.cost_path(path, 1)
        with self.assertRaises(ValueError):
            pair.cost_path(replace(path, traded=(0., .2, 0., .3, .3)), 5)

    def test_reject_loss_on_unadjusted_split_in_daily_decomposition(self):
        qty = {self.days[1]: {**dict.fromkeys(pair.CODES, 0), "512480": 100}}
        with self.assertRaisesRegex(ValueError, "daily_pnl"):
            pair._explain(self.days[:3], qty, defaultdict(list), self.closes, [], (1., 1., .99))


class PairDecision(unittest.TestCase):
    @staticmethod
    def sample():
        # The largest gain is in the 12-day stub. It cannot enter the win count or exclusion choice.
        a = [1.] + [1.2]*20 + [1.08]*200 + [1.728]*12
        b = [1.] * len(a)
        return series(a), series(b)

    def test_windows_include_day_one_preserve_stub_and_compound_after_omission(self):
        result = pair.paired_windows(*self.sample())
        self.assertEqual((result["full_windows"], result["wins"]), (11, 1))
        self.assertEqual(result["rows"][-1]["days"], 12)
        self.assertEqual(result["omitted_end"], result["rows"][0]["end"])
        self.assertAlmostEqual(result["rows"][0]["q002_pct"], 20)
        self.assertAlmostEqual(result["rows"][1]["q002_pct"], -10)
        self.assertAlmostEqual(result["without_best_pp"], 44)

    def test_omit_identical_dates_from_both_return_paths(self):
        a, b = self.sample()
        b = replace(b, nav=tuple([1.] + [1.1]*20 + [1.21]*212))
        p = pair.paired_windows(a, b)
        self.assertAlmostEqual(p["without_best_pp"], 34)
        with self.assertRaisesRegex(ValueError, "unaligned"):
            pair.paired_windows(a, replace(b, days=b.days[::-1]))

    def test_follow_up_effect_uses_value_before_window_and_does_not_change_gates(self):
        a, b = self.sample()
        audit = []
        for path in (a, b):
            daily = tuple({**dict.fromkeys(pair.CODES, 0.), "512480": y-x}
                          for x, y in zip(path.nav, path.nav[1:]))
            audit.append(replace(path, daily_pnl=daily))
        windows = pair.paired_windows(*audit)
        result = pair.event_check(dict(zip(pair.PAIR, audit)), windows)
        self.assertAlmostEqual(result["window_gap_by_code"]["512480"], 20)
        self.assertFalse(result["split_rows"])
        with self.assertRaisesRegex(ValueError, "event_coverage"):
            pair.event_check({"Q002": a, "Q003": b}, windows)

    def test_all_five_gates_and_strict_zero_boundary(self):
        stats = {s: dict(daily_volatility_pct=1., costs={
            str(b): dict(return_pct=2. if s=="Q002" else 1., drawdown_pct=-5.) for b in pair.BPS})
            for s in pair.PAIR}
        w = dict(pair.paired_windows(*self.sample()), wins=6)
        self.assertEqual(pair.judge(stats, w)["decision"], "new_sample_only")
        for ratio in (.9, 1.1):
            stats["Q002"]["daily_volatility_pct"] = ratio
            self.assertTrue(pair.judge(stats, w)["gates"]["risk_close"])
        for edit in (lambda s, p: s.update(daily_volatility_pct=1.10001),
                     lambda s, p: s["costs"]["0"].update(drawdown_pct=-5.1),
                     lambda s, p: s["costs"]["10"].update(return_pct=1.),
                     lambda s, p: p.update(wins=5), lambda s, p: p.update(without_best_pp=0.)):
            rows, periods = deepcopy(stats), deepcopy(w)
            edit(rows["Q002"], periods)
            result = pair.judge(rows, periods)
            self.assertEqual(result["decision"], "insufficient_support")
            self.assertEqual(sum(result["gates"].values()), 4)
        with self.assertRaisesRegex(ValueError, "incomplete_window_count"):
            pair.judge(stats, dict(w, rows=w["rows"][:-1]))

    def test_view_never_promotes_a_live_or_inconsistent_report(self):
        with self.assertRaisesRegex(ValueError, "unexpected_report"):
            view.render(dict(kind="live"))
        with self.assertRaisesRegex(ValueError, "unexpected_report"):
            view.render(dict(kind="known_history", approved_for_trading=False, forward_days=1))
        a, b = self.sample()
        rows = {s: dict(daily_volatility_pct=1., costs={str(cost): {
            "return_pct": 0., "drawdown_pct": -5.} for cost in pair.BPS}) for s in pair.PAIR}
        windows = pair.paired_windows(a, b)
        report = dict(kind="known_history", version="a2-pair-v1", approved_for_trading=False,
                      forward_days=0, comparison={}, windows=windows, test=dict(matched=rows))
        with self.assertRaisesRegex(ValueError, "changed_gates"):
            view.render(report)
        report["comparison"] = pair.judge(rows, windows)
        with self.assertRaisesRegex(ValueError, "historical narrative"):
            view.render(report)

    def test_signed_bars_include_last_stub_and_reject_invalid_dates(self):
        a, b = self.sample()
        blocks = pair.paired_windows(a, b)["rows"]
        html = view._bars(blocks)
        self.assertEqual(html.count('class="bar"'), 12)
        self.assertIn('class="down"', html)
        self.assertIn('class="up"', html)
        with self.assertRaises(ValueError):
            view._bars([dict(blocks[0], start="<script>")])


if __name__ == "__main__":
    unittest.main()
