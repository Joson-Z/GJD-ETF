"""Synthetic B2/B4 as-of, close provenance and evidence tests."""
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools.personal_cio.brief import build_brief, render_markdown
from tools.personal_cio.brief_demo import NOON, bundle, evidence, from_bundle, rows
from tools.personal_cio.ledger import Ledger
from tools.personal_cio.models import LedgerError
from tools.personal_cio.render_html import render_html
from tools.personal_cio.risk_demo import END, GROUP, START
from tools.personal_cio.stress import stress_test


class FreshnessTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "sim.sqlite"
        with Ledger(path) as db:
            db.append(rows())
        self.reader = Ledger(path, readonly=True)
        self.addCleanup(self.reader.close)

    @staticmethod
    def one_quote(day=END, case="green"):
        data = bundle(case)
        field = "market" if day == END else "opening_market"
        # Omit earlier marks, keeping the exact price that balances the statement.
        tick = next(r for r in data[field] if r["symbol"] == "E" and r["quote_time"][11:16] == "15:00")
        data[field] = [r for r in data[field] if r["symbol"] != "E"] + [tick]
        return data, tick

    def test_late_delivery_of_an_old_tick_cannot_replace_a_later_close(self):
        data, close = self.one_quote()
        close["observed_at"] = END+"T16:00:00+08:00"
        old = dict(close, observed_at=END+"T18:00:00+08:00", quote_time=NOON, price="10.0")
        baseline = from_bundle(self.reader, data)
        self.assertEqual(baseline.status, "GREEN")
        for order in ([old, *data["market"]], [*data["market"], old]):
            self.assertEqual(from_bundle(self.reader, dict(data, market=order)), baseline)

    def test_same_tick_revision_is_visible_only_at_or_after_receipt(self):
        data, close = self.one_quote()
        baseline = from_bundle(self.reader, data)
        late = dict(close, observed_at=END+"T21:00:00.000001+08:00", price="10.0")
        data["market"].append(late)
        self.assertEqual(from_bundle(self.reader, data), baseline)
        data["closing"]["cutoff_at"] = late["observed_at"]
        revised = from_bundle(self.reader, data)
        self.assertEqual(revised.status, "GREY")
        self.assertIn("账未对平", "".join(revised.unknown_scope))

    def test_opening_and_closing_both_need_a_close_even_when_amount_matches(self):
        for day, issue in ((START, "期初"), (END, "期末")):
            for session in ("post_close", "pre_open"):
                with self.subTest(day=day, session=session):
                    data, tick = self.one_quote(day)
                    tick["quote_time"] = day+"T06:59:59.999999Z"
                    report = from_bundle(self.reader, data, session=session)
                    self.assertEqual(report.status, "GREY")
                    self.assertIn(issue+"缺收盘报价", "".join(report.unknown_scope))
                    self.assertNotIn("账未对平", "".join(report.unknown_scope))
                    tick["quote_time"] = day+"T07:00:00Z"
                    self.assertEqual(from_bundle(self.reader, data, session=session).status, "GREEN")

    def test_independent_review_is_retained_with_missing_opening(self):
        data, tick = self.one_quote(START, "red")
        tick["quote_time"] = START+"T09:31:00+08:00"
        report = from_bundle(self.reader, data)
        self.assertEqual(report.status, "RED")
        self.assertIn("期初缺收盘报价", "".join(report.unknown_scope))

    def test_new_cutoff_and_new_capture_do_not_renew_an_old_close(self):
        data, tick = self.one_quote()
        new = "2027-01-12T20:00:00+08:00"
        data["closing"]["cutoff_at"] = tick["observed_at"] = new
        for m in data["market"]:
            if m["valuation_tag"] == "OFFICIAL_NAV":
                m["observed_at"] = new
        report = from_bundle(self.reader, data)
        self.assertEqual(report.status, "GREY")
        self.assertEqual(report.valid_until, "2027-01-08T15:00:00+08:00")
        self.assertIn("快照已过期", "".join(report.unknown_scope))
        self.assertNotIn("hidden>快照已过期", render_html(report))

    def test_intraday_expiry_counts_from_quote_even_on_delayed_receipt(self):
        data = bundle(session="intraday")
        snap, attr, risk = evidence(self.reader, data)
        def result(cutoff, **limits):
            return build_brief(snap, attr, risk, session="intraday", cutoff_at=END+cutoff+"+08:00", **limits)
        good = result("T14:30:00")
        self.assertNotIn("快照已过期", "".join(good.unknown_scope))
        self.assertEqual(good.valid_until, END+"T14:30:00+08:00")
        self.assertIn("有效至 "+END+" 14:30:00", render_markdown(good))
        self.assertIn("快照已过期", "".join(result("T14:30:00.000001").unknown_scope))
        self.assertIn("快照已过期", "".join(result("T14:20:01", max_intraday_minutes=5).unknown_scope))
        at_close = result("T15:00:00", max_intraday_minutes=60)
        self.assertIn("快照已过期", "".join(at_close.unknown_scope))
        for bad in (True, 0, 1441, "15"):
            with self.assertRaises(LedgerError):
                result("T14:20:00", max_intraday_minutes=bad)

    def test_reject_modified_results_even_if_snapshot_matches(self):
        snap, attr, risk = evidence(self.reader, bundle())
        scenario = stress_test(risk, GROUP)
        for other in (replace(attr, coverage=Decimal(1)/7), replace(attr, blocked_by=("phantom",)),
                      replace(attr, opening_verified=False), replace(attr, top_three=())):
            with self.assertRaisesRegex(LedgerError, "integrity"):
                build_brief(snap, other, risk)
        for other in (replace(scenario, total_loss=Decimal(0)), replace(scenario, complete=False),
                      replace(scenario, impacts=()), replace(scenario, scenario_return=Decimal(1))):
            with self.assertRaisesRegex(LedgerError, "integrity"):
                build_brief(snap, attr, risk, scenario=other)

    def test_distinct_assumptions_bind_even_if_rendered_metrics_agree(self):
        snap, attr, risk = evidence(self.reader, bundle())
        x, y = [build_brief(snap, attr, risk, scenario=stress_test(risk, dict(GROUP, name=name)))
                for name in ("scope-a", "scope-b")]
        self.assertEqual(render_markdown(x), render_markdown(y))
        self.assertNotEqual(x.evidence_hash, y.evidence_hash)
        self.assertNotEqual(x.report_hash, y.report_hash)
