"""No real holdings, prices, limits or external dependencies."""
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from dataclasses import replace
from decimal import Decimal as D, localcontext
from pathlib import Path

from tools.personal_cio import Ledger, build_exposures, build_valuation, evaluate_risk, stress_test
from tools.personal_cio.cli import main
from tools.personal_cio.models import dumps
from tools.personal_cio.risk_demo import (START, END, COMBINED, GROUP, POLICY, case, labels, market,
                                         seed, stamp)


def snapshot(*extra, changing=False, missing=False):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "risk.sqlite"
        with Ledger(path) as writer:
            writer.append(seed()+list(extra))
        with Ledger(path, readonly=True) as db:
            return build_valuation(db, END, stamp(END), market(END, moving=changing, missing=missing))


def check(report, name, subject="portfolio"):
    return next(c for c in report.checks if c.rule == name and c.subject == subject)


def impact(result, symbol):
    return next(x for x in result.impacts if x.symbol == symbol)


class ExposureAndRiskTests(unittest.TestCase):
    def setUp(self):
        self.snap = snapshot()
        self.base = evaluate_risk(self.snap, policy=POLICY, mappings=labels())

    def test_grouped_once_and_weight_denominator_includes_cash(self):
        expo = self.base.exposure
        self.assertEqual((expo.denominator, expo.proxy_coverage, expo.sector_coverage), (10000, 1, 1))
        self.assertEqual(sum(a.value for a in expo.assets), 6000)
        e = next(g for g in expo.proxies if g.name == "E")
        self.assertEqual((e.symbols, e.known_value, e.weight), (("A", "B", "E"), 5000, D("0.5")))
        self.assertEqual(check(self.base, "proxy", "E").status, "ok")
        self.assertEqual(check(self.base, "sector", "industry").status, "warning")
        self.assertEqual(self.base.status, "warning")
        self.assertTrue(self.base.reference_only)

    def test_effective_and_observed_times_and_duplicate_order(self):
        original = labels()
        future = [dict(original[0], proxy_symbol="LATE", observed_at="2027-01-07T13:00:01Z"),
                  dict(original[1], proxy_symbol="FUTURE", effective_day="2027-01-08")]
        same = build_exposures(self.snap, future+original[::-1]+original)
        self.assertEqual(same, self.base.exposure)
        new = dict(original[0], observed_at=stamp(END), proxy_symbol="OTHER")
        changed = build_exposures(self.snap, [new]+original)
        self.assertEqual(changed.assets[0].proxy_group, "OTHER")
        self.assertEqual(changed.assets[0].observed_at, stamp(END))
        self.assertNotEqual(changed.mapping_hash, same.mapping_hash)
        with self.assertRaises(ValueError):
            build_exposures(self.snap, [dict(original[0], proxy_symbol="DUP")]+original)
        with self.assertRaises(ValueError):
            build_exposures(self.snap, [dict(original[0], proxy_symbol="B")]+original[1:])

    def test_proxy_provenance_and_conflict_never_invent_a_holding(self):
        updating = snapshot(changing=True)
        expo = build_exposures(updating)
        self.assertEqual(expo.assets[0].proxy_source, "synthetic")
        self.assertEqual(expo.assets[0].proxy_observed_at, END+"T14:00:00+08:00")
        wrong = labels()
        wrong[0]["proxy_symbol"] = "OTHER"
        r = evaluate_risk(updating, policy=POLICY, mappings=wrong)
        self.assertIn("A", r.exposure.unknown_proxies)
        self.assertNotIn("OTHER", {x.symbol for x in r.exposure.assets})
        self.assertIn("proxy/A", r.unknown)
        self.assertIsNone(stress_test(r, GROUP).total_loss)

    def test_multi_sector_labels_descriptive_only(self):
        mapping = labels()
        mapping[0]["sectors"] = ["industry", "second", "second"]
        r = evaluate_risk(self.snap, mappings=mapping, policy=POLICY)
        self.assertEqual(r.exposure.sector_coverage, 1)
        self.assertEqual(sum(g.known_value for g in r.exposure.sectors), 7700)
        s = stress_test(r, {"name":"equal", "sector":{"industry":"-0.08","second":"-0.08"}})
        self.assertEqual(s.total_loss, 400)
        bad = stress_test(r, {"name":"conflict", "sector":{"industry":"-0.08","second":"-0.1"}})
        self.assertIsNone(bad.total_loss)
        self.assertEqual(bad.unknown_symbols, ("A",))

    def test_unknown_mapping_and_zero_config_cannot_report_green(self):
        report = evaluate_risk(self.snap)
        self.assertEqual(report.status, "unknown")
        self.assertEqual(report.exposure.unknown_proxies, ("A", "B"))
        self.assertAlmostEqual(report.exposure.proxy_coverage, D(3500)/6000)
        self.assertEqual(report.exposure.unknown_sectors, ("A", "B", "E", "Q"))
        self.assertIsNone(report.budget_used)
        self.assertIsNone(report.cash_shortfall)
        self.assertFalse(report.cooldown_review)

    def test_limits_equality_breach_and_validation_stage(self):
        exact = dict(POLICY, max_symbol="0.25", minimum_cash=4000, max_exploration="0.08",
                     max_sector="0.5")
        report = evaluate_risk(self.snap, policy=exact, mappings=labels())
        self.assertFalse(report.breaches)
        self.assertEqual(check(report, "holding_days", "A").status, "ok")
        self.assertEqual(check(report, "exploration").status, "ok")
        tight = dict(exact, max_symbol="0.24", minimum_cash=4001, max_exploration="0.079",
                     min_holding_days=2, max_sector="0.49", max_proxy="0.4")
        report = evaluate_risk(self.snap, policy=tight, mappings=labels())
        self.assertTrue(report.cooldown_review)
        self.assertTrue({"cash/portfolio","symbol/E","exploration/portfolio","proxy/E",
                         "sector/industry"} <= set(report.breaches))
        self.assertNotIn("holding_days/A", report.breaches)
        self.assertEqual(check(report, "holding_days", "A").status, "advisory")
        reached = evaluate_risk(self.snap, policy=dict(tight, validation_days=60), mappings=labels())
        self.assertEqual(check(reached, "exploration").status, "not_applicable")
        self.assertIn("symbol/E", reached.breaches)

    def test_explicit_realized_buffer_not_added_to_assets(self):
        policy = dict(POLICY, principal=11000, realized_buffer=500, reserved_cash=600)
        report = evaluate_risk(self.snap, policy=policy, mappings=labels())
        self.assertEqual((report.principal_loss, report.budget_used, report.exposure.denominator),
                         (1000, 1, 10000))
        self.assertEqual(report.cash_shortfall, 100)
        self.assertEqual(check(report,"loss_budget").status, "ok")
        exceeded = evaluate_risk(self.snap, policy=dict(policy, principal=11001), mappings=labels())
        self.assertIn("loss_budget/portfolio", exceeded.breaches)

    def test_short_lots_are_redemption_advisories_only(self):
        new = snapshot(
            dict(kind="buy", day=END, event_id="today", account="demo", symbol="E",
                 asset_type="etf", amount=10, shares=1),
            dict(kind="subscribe", day=END, event_id="order", account="demo", symbol="A",
                 asset_type="otc_fund", amount=2),
            dict(kind="confirm", day=END, event_id="confirmed", ref="order", shares=2, amount=2))
        r = evaluate_risk(new, policy=dict(POLICY, min_holding_days=7, max_proxy="0.6"), mappings=labels())
        self.assertFalse(r.breaches or r.cooldown_review)
        self.assertEqual({c.subject for c in r.checks if c.status == "advisory"},
                         {"A", "B", "Q", "confirmed"})
        self.assertEqual(check(r, "holding_days", "confirmed").actual, 0)
        self.assertFalse(any(c.rule == "holding_days" and c.subject in ("E", "today") for c in r.checks))

    def test_budget_warning_inclusive_then_breach(self):
        for principal, expected in [(10799, "ok"), (10800, "warning"), (11000, "warning"),
                                    (11001, "breach")]:
            r = evaluate_risk(self.snap, mappings=labels(),
                              policy=dict(POLICY, principal=principal, warn_loss_budget="0.8"))
            self.assertEqual(check(r, "loss_budget").status, expected)
            self.assertEqual("loss_budget/portfolio" in r.warnings, expected == "warning")
        self.assertIsNone(check(self.base, "loss_budget").warning)
        for bad in (1, "1.01", -1, 0.5, True):
            with self.assertRaises(ValueError):
                evaluate_risk(self.snap, policy=dict(POLICY, warn_loss_budget=bad))

    def test_proxy_mapping_provenance_only_when_no_proxy_quote(self):
        mapping = [dict(m, source="file_labels") for m in labels()]
        a = build_exposures(self.snap, mapping).assets[0]
        self.assertEqual((a.proxy_source, a.proxy_observed_at), ("file_labels", stamp(START)))
        b = build_exposures(snapshot(changing=True), mapping).assets[0]
        self.assertEqual((b.proxy_source, b.proxy_observed_at), ("synthetic", END+"T14:00:00+08:00"))

    def test_policy_bad_types_and_conflicting_configuration(self):
        for change in (dict(warn_sector="0.9"), dict(max_symbol=0.1), dict(principal=False),
                       dict(max_symbol="1.5"), dict(validation_days=True), dict(required_days=0),
                       dict(loss_budget=-1), dict(exploration_symbols="B"), dict(bad_input=1)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                evaluate_risk(self.snap, policy=dict(POLICY, **change))
        with self.assertRaises(ValueError):
            build_exposures(replace(self.snap, total_net_assets=0), labels())


class StressTests(unittest.TestCase):
    def setUp(self):
        self.snap = snapshot()
        self.risk = evaluate_risk(self.snap, policy=POLICY, mappings=labels())

    def test_compounded_asset_and_currency_shock_exactly_once(self):
        simple, combo = stress_test(self.risk, GROUP), stress_test(self.risk, COMBINED)
        self.assertEqual((simple.total_loss, simple.stressed_net_assets), (400, 9600))
        self.assertEqual((combo.total_loss, combo.stressed_net_assets, combo.scenario_return),
                         (D("410.6"), D("9589.4"), D("-0.04106")))
        self.assertEqual(impact(combo, "Q").change, D("-10.6"))
        self.assertEqual(sum(i.change for i in combo.impacts), -combo.total_loss)
        self.assertTrue(combo.reference_only)
        partial = labels()
        partial[-1]["fx_weight"] = "0.5"
        hedged = stress_test(evaluate_risk(self.snap, mappings=partial), COMBINED)
        self.assertEqual(impact(hedged, "Q").stressed, D("979.7"))

    def test_unknown_fx_blocks_combined_but_not_group_only(self):
        r = evaluate_risk(self.snap, mappings=labels()[:-1])
        result = stress_test(r, COMBINED)
        self.assertEqual(result.unknown_symbols, ("Q",))
        self.assertFalse(result.complete)
        self.assertIsNone(result.stressed_net_assets)
        self.assertIsNone(result.scenario_return)
        self.assertEqual(stress_test(r, GROUP).total_loss, 400)

    def test_illiquid_and_reserved_shares_cannot_fill_cash_gap(self):
        pending = dict(kind="redeem_apply", event_id="lock", day=END, symbol="E", account="demo", shares=50)
        fresh = dict(kind="buy", event_id="new", day=END, symbol="E", account="demo", shares=10,
                     amount=100, asset_type="etf")
        reserve = dict(kind="subscribe", day=END, symbol="W", event_id="pending", amount=900,
                       asset_type="otc_fund", account="demo")
        r = evaluate_risk(snapshot(pending, fresh, reserve), policy=POLICY, mappings=labels())
        e = next(x for x in r.exposure.assets if x.symbol=="E")
        self.assertEqual([(x.shares,x.locked_shares) for x in e.lots], [(250,50),(10,0)])
        tradable = stress_test(r, GROUP)
        halted = stress_test(r, dict(GROUP, untradable=["E"]))
        self.assertEqual(impact(tradable, "E").unlocked_exchange_value, 1932)
        self.assertEqual(impact(halted, "E").unlocked_exchange_value, 0)
        self.assertEqual(halted.cash_shortfall, 500)
        self.assertEqual(halted.total_loss, tradable.total_loss)
        self.assertTrue(impact(halted, "E").unavailable_to_sell)

    def test_missing_price_and_cash_alarm_coexist(self):
        a, _, risk = case(freeze=True, missing=True)
        self.assertIsNone(a.investment_pnl)
        self.assertIsNone(a.period_return)
        self.assertEqual(a.unknown_symbols, ("E",))
        self.assertEqual(risk.status, "breach")
        self.assertTrue(risk.unknown)
        self.assertIsNone(risk.budget_used)
        loss = stress_test(risk, GROUP)
        self.assertEqual(loss.cash_shortfall, 500)
        self.assertIn("cash/portfolio", loss.breaches)
        self.assertIsNone(loss.total_loss)
        self.assertEqual(loss.known_change, -200)

    def test_unmatched_keys_bad_shocks_and_hash_mismatch(self):
        rejected = stress_test(self.risk, dict(name="miss", asset={"typo":"-0.05"}))
        self.assertEqual(rejected.unmatched_shocks, ("asset/typo",))
        self.assertIsNone(rejected.total_loss)
        for bad in (dict(name="none"), dict(name="test", asset={"E":-0.2}),
                    dict(name="low", asset={"E":"-1.01"}), dict(GROUP,untradable=["unknown"])):
            with self.assertRaises(ValueError):
                stress_test(self.risk, bad)
        with self.assertRaises(ValueError):
            stress_test(replace(self.risk, usable_cash=D(1)), GROUP)

    def test_demo_order_precision_and_repeatability(self):
        with localcontext() as ctx:
            ctx.prec = 3
            r = evaluate_risk(self.snap, policy=POLICY, mappings=labels()[::-1]+labels())
            result = stress_test(r, dict(reversed(list(COMBINED.items()))))
        self.assertEqual(dumps(result), dumps(stress_test(self.risk, COMBINED)))
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["demo-risk"]), 0)
        demo = json.loads(out.getvalue())
        self.assertEqual(demo["combined"]["total_loss"], "410.6")
        self.assertIsNone(demo["outage"]["total_loss"])
        self.assertEqual(demo["illiquid_cash_gap"], "500")
