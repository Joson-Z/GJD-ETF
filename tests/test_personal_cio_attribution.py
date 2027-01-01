"""Synthetic cash-flow, lot and timing counterexamples for B3."""
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal as D, localcontext
from pathlib import Path

from tools.personal_cio import Ledger, attribute, build_valuation, return_curve
from tools.personal_cio.models import dumps
from tools.personal_cio.risk_demo import START, END, case, market, seed, stamp

DAY3, DAY4 = "2027-01-08", "2027-01-11"


def event(kind, uid, day=END, **fields):
    return dict(event_id=uid, kind=kind, day=day, **fields)


def quoted(day, **prices):
    return [dict(symbol=name, valuation_tag="LIVE_QUOTE", price=price, source="synthetic",
                 observed_at=stamp(day), quote_time=stamp(day), value_day=day)
            for name, price in prices.items()]


def nav(day, symbol, price, **other):
    return dict(symbol=symbol, valuation_tag="OFFICIAL_NAV", price=price, nav_day=day, value_day=day,
                observed_at=stamp(day), source="synthetic", **other)


def cash(amount=1000):
    return event("deposit", "cash", START, account="d", amount=amount)


def buy(uid="lot", symbol="E", amount=100, shares=10, asset="etf", day=START, **kw):
    return event("buy", uid, day, account="d", symbol=symbol, amount=amount, shares=shares,
                 asset_type=asset, **kw)


def index_by_symbol(report):
    return {c.symbol: c for c in report.contributions}


class AttributionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "b3.sqlite"
        with Ledger(self.path):
            pass
        self.db = Ledger(self.path, readonly=True)
        self.addCleanup(self.db.close)

    def append(self, *rows):
        with Ledger(self.path) as writer:
            writer.append(rows)

    def mark(self, day, marks=None, **options):
        return build_valuation(self.db, day, stamp(day), marks or [], **options)

    def test_frozen_transfer_and_external_cash_do_not_earn(self):
        frozen, curve, policy = case(freeze=True)
        self.assertEqual((policy.available_cash, frozen.closing, curve.drawdown), (3000, 10000, 0))
        self.assertIsNone(frozen.coverage)
        self.assertFalse(frozen.top_three)
        for amount in (-500, 500):
            r, point, _ = case(flow=amount)
            self.assertEqual((r.closing, r.external_net_flow), (10000+amount, amount))
            self.assertEqual((r.investment_pnl, r.period_return, point.high, point.drawdown), (0, 0, 1, 0))
        self.append(cash(), event("open_account", "open", account="second"),
                    event("transfer", "move", account="d", to_account="second", amount=100))
        x = attribute(self.db, self.mark(START), self.mark(END))
        self.assertEqual((x.external_net_flow, x.period_return), (0, 0))

    def test_reference_bridge_closes_but_cannot_certify_account(self):
        r, point, _ = case(moving=True, flow=500)
        self.assertEqual((r.opening, r.closing, r.investment_pnl), (10000, 10575, 75))
        self.assertEqual((r.confirmed, r.estimated, r.unallocated), (50, 25, 0))
        self.assertEqual((r.accounting_status, r.externally_verified), ("incomplete", False))
        self.assertTrue(r.reference_only and point.reference_only)
        self.assertEqual((point.index, r.period_return), (D("1.0075"), D("0.0075")))
        self.assertEqual(r.top_three, ("E", "A", "B"))
        q = index_by_symbol(r)["Q"]
        self.assertEqual((q.layer, q.nav_to, q.currency, q.lag_days),
                         ("lagged_unchanged", "2027-01-05", "USD", 2))
        self.assertIsNone(q.daily_pnl)

    def test_qdii_no_daily_zero_and_same_nav_day_revision(self):
        self.append(*seed())
        a = self.mark(START, market(START))
        for day, layer in [("2027-01-05", "lagged_revision"), (START, "lagged_interval")]:
            rows = market(END)
            rows[0] = dict(rows[0], value_day=day, nav_day=day, observed_at=stamp(END), price="1.1")
            r = attribute(self.db, a, self.mark(END, rows))
            q = index_by_symbol(r)["Q"]
            self.assertEqual((q.layer, q.nav_from, q.nav_to), (layer, "2027-01-05", day))
            self.assertIsNone(q.daily_pnl)
            self.assertEqual((r.confirmed, r.investment_pnl, r.lagged_bridge), (0, 100, 100))
            self.assertIsNone(r.coverage)
        rows[0] = dict(rows[0], value_day="2027-01-04", nav_day="2027-01-04")
        blocked = attribute(self.db, a, self.mark(END, rows))
        self.assertEqual(blocked.unknown_symbols, ("Q",))
        self.assertIsNone(blocked.investment_pnl)

    def test_same_day_revision_is_memo_only(self):
        self.append(*seed())
        a = self.mark(START, market(START))
        intraday = market(END, moving=True)
        partial = build_valuation(self.db, END, END+"T16:00:00+08:00",
                                  [dict(row, observed_at=END+"T15:01:00+08:00")
                                   if row["symbol"] == "E" else row for row in intraday])
        closed = self.mark(END, intraday+[nav(END, "A", "1.02"), nav(END, "B", "1.02")])
        r = attribute(self.db, a, closed, earlier_mark=partial)
        self.assertEqual(sum(x.difference for x in r.revisions), 25)
        self.assertEqual((r.confirmed, r.estimated, r.investment_pnl), (100, 0, 100))
        self.assertEqual(r.revision_from_hash, partial.snapshot_hash)
        with self.assertRaises(ValueError):
            attribute(self.db, partial, closed)
        next_mark = self.mark(DAY3, market(DAY3))
        self.assertEqual(attribute(self.db, partial, next_mark).estimated, -25)

    def test_realization_after_multiple_lots_and_full_exit(self):
        self.append(cash(), buy(), buy("lot2", amount=120),
                    event("sell", "sale", account="d", symbol="E", amount=260, shares=20, fee=2),
                    event("dividend", "d", account="d", symbol="E", amount=5, record_date=START),
                    event("money_market_yield", "interest", account="d", amount="0.01"),
                    event("statement", "s", equity="1043.01"))
        r = attribute(self.db, self.mark(START, quoted(START, E=12)), self.mark(END))
        e, = r.contributions
        self.assertEqual((e.gross_realized, e.unrealized_change, e.fees, e.distributions), (40, -20, 2, 5))
        self.assertEqual((e.bridge_pnl, r.cash_interest, r.investment_pnl), (23, D("0.01"), D("23.01")))
        self.assertEqual((r.unallocated, r.accounting_status, r.externally_verified), (0, "verified", True))

    def test_first_purchase_and_full_intraday_sale(self):
        self.append(cash(), buy(day=END, fee=1),
                    event("sell", "exit", account="d", symbol="E", amount=115, shares=10, fee=2))
        r = attribute(self.db, self.mark(START), self.mark(END))
        self.assertEqual((r.confirmed, r.investment_pnl, r.contributions[0].fees), (12, 12, 3))

    def test_switch_reinvest_and_confirm_fees_once(self):
        self.append(cash(), buy("a", "A", 100, 100, "otc_fund"),
                    event("subscribe", "apply", START, account="d", symbol="C", asset_type="otc_fund", amount=50),
                    event("confirm", "ok", ref="apply", amount=49, shares=49, fee=1),
                    event("dividend", "dist", account="d", symbol="A", amount=11),
                    event("reinvest", "add", ref="dist", shares=10, fee=1),
                    event("switch", "sw", account="d", symbol="A", shares=100, amount=110,
                          to_symbol="B", to_asset_type="otc_fund", to_shares=108, fee=2))
        a = self.mark(START, [nav(START, "A", 1)])
        b = self.mark(END, [nav(END, s, 1) for s in "ABC"])
        r = attribute(self.db, a, b)
        rows = index_by_symbol(r)
        self.assertEqual((rows["A"].bridge_pnl, rows["B"].bridge_pnl, rows["C"].bridge_pnl), (18, 0, -1))
        self.assertEqual((r.investment_pnl, r.unallocated), (17, 0))

    def test_redemption_proceeds_in_transit_then_arrival(self):
        self.append(cash(), buy("a", "A", 100, 100, "otc_fund"),
                    event("redeem_apply", "hold", symbol="A", account="d", shares=100),
                    event("redeem_confirm", "out", ref="hold", amount=111, fee=1),
                    event("redeem_settle", "paid", DAY3, ref="out"))
        a, b = self.mark(START, [nav(START, "A", 1)]), self.mark(END)
        self.assertEqual(attribute(self.db, a, b).confirmed, 10)
        self.assertEqual(attribute(self.db, b, self.mark(DAY3)).investment_pnl, 0)

    def test_checkpoint_resets_unrealized_and_breaks_curve(self):
        self.append(cash(), buy(), event("split", "split", symbol="E", ratio=2),
                    event("checkpoint", "anchor", balances={"d": 950}, prices={"E": 5},
                          positions=[dict(lot_id="replacement", account="d", symbol="E", asset_type="etf",
                                          share_class="default", shares=25, cost_basis=100, fee=0,
                                          confirmed_date=END)], equity=1075, reason="synthetic"))
        a, b = self.mark(START, quoted(START, E=10)), self.mark(END, quoted(END, E=5))
        r = attribute(self.db, a, b)
        self.assertEqual((r.sealed_difference, r.contributions[0].anchor_reset, r.investment_pnl), (75, 25, 0))
        self.assertIsNone(r.period_return)
        self.assertIn("checkpoint_rebase", r.blocked_by)
        self.assertIsNone(return_curve(self.db, [a, b])[-1].index)

    def test_top_three_by_magnitude_remainder_and_precision(self):
        self.append(cash(), *(buy(x, x) for x in "ABCD"))
        a = self.mark(START, quoted(START, A=10, B=10, C=10, D=10))
        b = self.mark(END, quoted(END, D=11, C=12, B=8, A=5))
        regular = attribute(self.db, a, b)
        with localcontext() as ctx:
            ctx.prec = 2
            self.assertEqual(dumps(regular), dumps(attribute(self.db, a, b)))
        self.assertEqual((regular.top_three, regular.remaining_pnl, regular.coverage), (("A", "B", "C"), 10, D(".9")))
        self.assertEqual(regular.investment_pnl, -40)

    def test_curve_high_water_flow_timing_and_missing_gap(self):
        self.append(cash(100), buy(), event("deposit", "in", account="d", amount=10))
        marks = [self.mark(day, quoted(day, E=p)) for day, p in zip((START, END, DAY3, DAY4), (10, 12, 9, 15))]
        blocked = return_curve(self.db, marks)
        self.assertEqual(blocked[1].blocked_by, ("unknown_flow_timing",))
        self.assertIsNone(blocked[-1].index)
        points = return_curve(self.db, marks, flows_at_close=True)
        self.assertEqual(points[1].index, D("1.2"))
        self.assertEqual(points[2].high, D("1.2"))
        self.assertAlmostEqual(points[2].drawdown, -D(30)/130)
        self.assertEqual(points[-1].drawdown, 0)
        self.assertEqual(points[-1].worst_drawdown, points[2].drawdown)
        self.assertIsNone(attribute(self.db, marks[0], marks[-1], flows_at_close=True).period_return)
        marks[1] = self.mark(END)
        points = return_curve(self.db, marks, flows_at_close=True)
        self.assertTrue(all(x.index is None for x in points[1:]))
        self.assertIsNotNone(return_curve(self.db, marks[2:])[-1].index)

    def test_restated_opening_integrity_and_read_only(self):
        self.append(cash(), buy())
        a = self.mark(START, quoted(START, E=10))
        self.append(event("amend", "rev", ref="lot", changes={"fee": 1}))
        b = self.mark(END, quoted(END, E=11))
        r = attribute(self.db, a, b)
        self.assertIn("restated_opening", r.blocked_by)
        self.assertIsNone(r.period_return)
        rebased = build_valuation(self.db, START, stamp(END), quoted(START, E=10), corrected_through=END)
        self.assertEqual(attribute(self.db, rebased, b).investment_pnl, 10)
        with self.assertRaises(ValueError):
            attribute(self.db, a, replace(b, total_net_assets=D(123)))
        with Ledger(self.path) as writer, self.assertRaises(ValueError):
            attribute(writer, a, b)
        self.append(event("deposit", "late", account="d", amount=3))
        with self.assertRaises(ValueError):
            attribute(self.db, a, b)

    def test_nonpositive_base_and_ambiguous_offsetting_flows(self):
        self.append(cash(), event("deposit", "extra", account="d", amount=2),
                    event("withdraw", "out", account="d", amount=2))
        a, b = self.mark(START), self.mark(END)
        self.assertIsNone(attribute(self.db, a, b).period_return)
        self.assertIsNone(attribute(self.db, self.mark("2027-01-05"), a, flows_at_close=True).period_return)

    def test_prior_statement_gap_survives_a_correct_close(self):
        self.append(cash(), event("statement", "first", START, equity=1002),
                    event("statement", "last", equity=1000))
        r = attribute(self.db, self.mark(START), self.mark(END))
        self.assertIn("statement_mismatch", r.blocked_by)
        self.assertEqual(r.accounting_status, "unexplained_diff")
        self.assertFalse(r.externally_verified)
        self.assertIsNone(r.period_return)

    def test_weekend_does_not_refresh_lagged_overseas_nav(self):
        self.append(*seed())
        opening = self.mark(DAY3, market(DAY3))
        closing = self.mark(DAY4, market(DAY4))
        r = attribute(self.db, opening, closing)
        self.assertEqual((r.unknown_symbols, r.confirmed), (("Q",), 0))
        self.assertIsNone(r.period_return)
        self.assertEqual(closing.stale_symbols, ("Q",))
        self.assertIsNone(index_by_symbol(r)["Q"].daily_pnl)
