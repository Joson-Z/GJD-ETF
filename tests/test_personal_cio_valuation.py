"""Synthetic B2 fixtures only. No production dependencies or account discovery."""
import ast
import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import FrozenInstanceError, asdict, replace
from decimal import Decimal as D, localcontext
from pathlib import Path

from tools.personal_cio import (Ledger, build_valuation, diff_valuations, reconcile_valuations,
                                verified_prices)
from tools.personal_cio.cli import main
from tools.personal_cio.market_feed import load_observations
from tools.personal_cio.models import dumps
from tools.personal_cio.valuation_demo import DAY, NIGHT, NOON, PRIOR, journal_rows, market_rows, run

NEXT = "2027-01-08"
AFTER = NEXT + "T10:00:00+08:00"


def event(uid, kind, day=DAY, **fields):
    return dict(event_id=uid, kind=kind, day=day, **fields)


def nav(day=DAY, price="2.2", **fields):
    data = dict(symbol="A", valuation_tag="OFFICIAL_NAV", nav_day=day, value_day=day,
                price=price, observed_at=day+"T20:00:00+08:00", source="nav")
    return dict(data, **fields)


def position(snapshot, symbol):
    return next(p for p in snapshot.positions if p.symbol == symbol)


def revisions(a, b):
    return {v.symbol: v for v in diff_valuations(a, b)}


class JournalCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "journal.sqlite"
        self.write(*self.seed())
        self.reader = Ledger(self.path, readonly=True)
        self.addCleanup(self.reader.close)

    def write(self, *rows):
        with Ledger(self.path) as ledger:
            ledger.append(rows)

    def value(self, data, cutoff=NIGHT, day=DAY, **options):
        return build_valuation(self.reader, day, cutoff, data, **options)


class TestValuation(JournalCase):
    seed = staticmethod(journal_rows)

    def test_cutoff_digest_order_and_decimal_context(self):
        data = market_rows()
        noon = self.value(data, NOON)
        raw = dumps(noon)
        payload = asdict(noon)
        digest = payload.pop("snapshot_hash")
        self.assertEqual(hashlib.sha256(dumps(payload).encode()).hexdigest(), digest)
        with localcontext() as context:
            context.prec = 2
            self.assertEqual(dumps(self.value(list(reversed(data)) + data, DAY+"T06:00:00Z")), raw)
        self.assertEqual(noon, self.value([r for r in data if r["observed_at"] != NIGHT], NOON))
        night = self.value(data)
        self.assertNotEqual(noon.snapshot_hash, night.snapshot_hash)
        self.assertEqual(dumps(self.value(data, NOON)), raw)
        with self.assertRaises(FrozenInstanceError):
            noon.positions[0].shares = 0
        with self.assertRaises(FrozenInstanceError):
            night.total_market_value = 0
        self.assertEqual(run(), (noon, night, diff_valuations(noon, night)))

    def test_noon_to_night_exact_substitution_and_two_lots(self):
        a, b = self.value(market_rows(), NOON), self.value(market_rows())
        self.assertEqual((a.confirmed_market_value, a.estimated_market_value, a.lagged_market_value),
                         (101, D("142.8"), 45))
        self.assertEqual((b.confirmed_market_value, b.estimated_market_value, b.lagged_market_value),
                         (D("243.5"), 0, 45))
        self.assertEqual((a.total_net_assets, b.total_net_assets), (D("1003.8"), D("1003.5")))
        self.assertEqual(verified_prices(a), {"E": D("10.1")})
        self.assertEqual(verified_prices(b), {"E": D("10.1"), "A": D("2.03"), "B": D("1.025")})
        delta = revisions(a, b)
        self.assertEqual(len(delta), 4)
        self.assertEqual(delta["A"].shares, 50)
        self.assertEqual((delta["A"].old_tag, delta["A"].new_tag), ("PROXY_EST", "OFFICIAL_NAV"))
        self.assertEqual((delta["A"].difference, delta["B"].difference), (D("-0.5"), D("0.2")))
        self.assertEqual(sum(d.difference for d in delta.values()), b.total_net_assets-a.total_net_assets)
        self.assertEqual([d.symbol for d in delta.values() if d.estimated_to_confirmed], ["A", "B"])
        for lot in b.positions:
            self.assertEqual(lot.market_value, lot.shares * lot.unit_price)
            self.assertEqual(lot.unrealized_pnl, lot.market_value - lot.cost_basis)

    def test_reordered_mixed_signed_zero_cannot_change_hash(self):
        rows = market_rows()
        rows[2] = dict(rows[2], price=2, proxy_return=D("-0"))
        rows.append(dict(rows[2], proxy_return=0))
        rows.append(dict(rows[2], proxy_return="-0.00"))
        self.assertEqual(dumps(self.value(rows, NOON)), dumps(self.value(rows[::-1], NOON)))

    def test_lagged_qdii_is_complete_for_display_but_not_verified_for_accounting(self):
        earlier = self.value([], PRIOR+"T21:00:00+08:00", PRIOR)
        self.assertFalse(earlier.valuation_complete)
        data = market_rows()
        current = self.value(data)
        self.assertTrue(current.valuation_complete)
        opening = [
            dict(data[0], value_day=PRIOR, observed_at=PRIOR+"T15:00:00+08:00",
                 quote_time=PRIOR+"T14:59:59+08:00"),
            nav(PRIOR, "2"), nav(PRIOR, "1", symbol="B"),
            dict(data[1], observed_at=PRIOR+"T09:00:00+08:00"),
        ]
        previous = self.value(opening, PRIOR+"T21:00:00+08:00", PRIOR)
        self.assertTrue(previous.valuation_complete)
        daily = reconcile_valuations(self.reader, previous, current)
        self.assertEqual(daily.missing_valuation_symbols, ("Q",))
        self.assertFalse(daily.balanced)

    def test_proxy_does_not_create_positions_or_lose_exposure_on_confirmation(self):
        for cutoff in (NOON, NIGHT):
            snap = self.value(market_rows(), cutoff)
            self.assertEqual([p.symbol for p in snap.positions], ["A", "A", "B", "E", "Q"])
            self.assertEqual([p.proxy_symbol for p in snap.positions], ["E", "E", "E", None, None])
            self.assertEqual((snap.positions[0].base_nav_day, snap.positions[0].proxy_return),
                             (PRIOR, D("0.02")))
            self.assertEqual(position(snap, "E").market_value, 101)
            self.assertEqual(sum(p.market_value for p in snap.positions), snap.total_market_value)
        marks = [dict(r, proxy_symbol="UNHELD") if "proxy_symbol" in r else r for r in market_rows()]
        self.assertEqual(self.value(marks, NOON).total_market_value, D("288.8"))

    def test_pending_subscription_and_locked_shares_never_double_counted(self):
        snap = self.value(market_rows() + [nav(symbol="W", price="0.02")])
        pending, = snap.pending_subscriptions
        self.assertEqual((pending.status, pending.amount, snap.cash.frozen_cash), ("PENDING_SHARES", 60, 60))
        self.assertNotIn("W", {s.symbol for s in snap.symbols})
        self.assertEqual(snap.cash.available_cash, 655)
        self.assertEqual(snap.confirmed_net_assets, D("898.5"))
        self.assertEqual(snap.pending_redemptions[0].allocations[0].shares, 5)
        self.assertEqual((snap.positions[0].locked_shares, snap.positions[0].shares), (5, 30))
        self.assertEqual(snap.total_net_assets, snap.total_market_value+655+60)

    def test_transit_and_receivable_separate_from_available(self):
        self.write(event("out", "redeem_confirm", ref="lock", amount=11, fee=1),
                   event("dist", "dividend", account="demo", symbol="B", amount=2))
        snap = self.value(market_rows())
        self.assertFalse(snap.pending_redemptions)
        self.assertEqual([item.status for item in snap.unsettled], ["IN_TRANSIT", "RECEIVABLE"])
        self.assertEqual((snap.cash.in_transit_cash, snap.cash.receivable_cash), (10, 2))
        self.assertEqual(snap.total_net_assets, snap.total_market_value+655+60+10+2)

    def test_missing_retains_cost_and_reports_gap_to_revision(self):
        partial = self.value(market_rows()[1:], NOON)
        lot = position(partial, "E")
        self.assertEqual((lot.shares, lot.cost_basis, lot.locked_shares), (10, 100, 0))
        self.assertIsNone(lot.unit_price)
        self.assertIsNone(lot.market_value)
        self.assertIsNone(lot.unrealized_pnl)
        self.assertTrue(lot.missing_reason)
        self.assertEqual(partial.missing_symbols, ("E",))
        self.assertFalse(partial.valuation_complete)
        self.assertEqual(partial.valuation_status, "incomplete_missing")
        self.assertIsNone(partial.total_market_value)
        self.assertIsNone(partial.total_net_assets)
        delta = revisions(partial, self.value(market_rows()))["E"]
        self.assertEqual((delta.old_status, delta.new_status, delta.difference), ("MISSING", "OK", None))

    def test_qdii_cross_zone_and_calendar_window(self):
        data = market_rows()
        snap = self.value(data)
        q = position(snap, "Q")
        self.assertEqual((q.nav_day, q.currency, q.lag_days), ("2027-01-05", "USD", 2))
        self.assertEqual(q.observed_at, DAY+"T09:00:00+08:00")
        self.assertEqual(snap.valuation_status, "complete_with_estimates")
        self.assertNotIn("Q", verified_prices(snap))
        self.assertEqual(self.value(data, max_qdii_lag_days=1).stale_symbols, ("Q",))
        for year_day, lag in (("06", 1), ("02", 5), ("01", 6)):
            day = "2027-01-" + year_day
            data[1] = dict(data[1], value_day=day, nav_day=day, currency="HKD")
            result = self.value(data)
            self.assertEqual(position(result, "Q").lag_days, lag)
            self.assertEqual(result.valuation_complete, lag <= 5)
            self.assertEqual(result.lagged_market_value, 45 if lag <= 5 else 0)
        self.assertIsNone(result.total_net_assets)
        for window in (-1, True, 1.0):
            with self.assertRaises(ValueError):
                self.value(data, max_qdii_lag_days=window)

    def test_stale_quote_proxy_and_nav_are_not_carried_forward(self):
        data = market_rows()
        for i in (0, 2, 5):
            row = dict(data[i], value_day=PRIOR)
            if i == 0:
                row["quote_time"] = PRIOR+"T15:00:00+08:00"
            elif i == 2:
                row["base_nav_day"] = "2027-01-05"
            else:
                row["nav_day"] = PRIOR
            data[i] = row
        snap = self.value([data[i] for i in (0, 1, 2, 5)])
        self.assertEqual(snap.stale_symbols, ("A", "B", "E"))
        self.assertEqual(snap.valuation_status, "incomplete_stale")
        for symbol in snap.stale_symbols:
            p = position(snap, symbol)
            self.assertEqual(p.status, "STALE")
            self.assertTrue(p.is_stale)
            self.assertIsNotNone(p.unit_price)
            self.assertIsNone(p.market_value)
        self.assertIsNone(snap.total_net_assets)
        self.assertEqual((snap.confirmed_market_value, snap.estimated_market_value), (0, 0))

    def test_wrong_tag_cannot_greenlight_an_asset(self):
        rows = [nav(symbol="E"), nav(symbol="Q"), dict(market_rows()[0], symbol="A")]
        self.assertEqual(self.value(rows).missing_symbols, ("A", "B", "E", "Q"))

    def test_latest_visible_conflict_detection_and_priority(self):
        data = market_rows()
        later = dict(data[0], price="11", observed_at=DAY+"T07:00:00Z")
        same = dict(later, observed_at=DAY+"T15:00:00+08:00")
        self.assertEqual(position(self.value([later, same]+data), "E").unit_price, 11)
        conflict = dict(same, price="12")
        self.assertEqual(self.value(data+[later, conflict], NOON), self.value(data, NOON))
        with self.assertRaises(ValueError):
            self.value(data+[later, conflict])
        late_proxy = dict(data[2], observed_at=DAY+"T21:01:00+08:00")
        self.assertEqual(position(self.value(data+[late_proxy], AFTER), "A").unit_price, D("2.03"))
        self.assertEqual(self.value(data+[nav(NEXT, observed_at=AFTER)], AFTER), self.value(data, AFTER))

    def test_cutoff_metadata_and_invalid_prices(self):
        data = market_rows()
        for cutoff in (DAY, DAY+"T14:00:00", DAY+"T14:00:00+00:60", PRIOR+"T23:59:00+08:00"):
            with self.assertRaises(ValueError):
                self.value(data, cutoff)
        for bad in (0, -1, D("NaN"), D("Infinity"), 1.25, True, "1.0000000000001", "1e3"):
            with self.assertRaises(ValueError):
                self.value([dict(data[0], price=bad)])
        for i, change in (
                (0, dict(quote_time=NIGHT)), (0, dict(observed_at=DAY)), (0, dict(source="")),
                (0, dict(quote_time=PRIOR+"T09:00:00Z")), (1, dict(currency="US")),
                (1, dict(price_currency="USD")), (1, dict(nav_day=DAY)),
                (2, dict(base_nav_day=DAY)), (2, dict(proxy_return=0.02)), (2, dict(proxy_symbol="A")),
                (2, dict(price="2.040051")), (2, dict(proxy_return="-1")), (2, dict(coverage_note="")),
                (3, dict(corporate_action_flag=1)), (3, dict(reported_daily_return=0.5)),
                (3, dict(nav_day=PRIOR)), (3, dict(valuation_tag="CUSTOM"))):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.value([dict(data[i], **change)])
        valid = dict(data[2], price="1.96005", proxy_return="-0.02")
        self.assertEqual(position(self.value(valid), "A").proxy_return, D("-0.02"))
        for row in data:
            for field in row.keys() - {"price_currency"}:
                with self.subTest(field=field), self.assertRaises(ValueError):
                    self.value([{k: v for k, v in row.items() if k != field}])

    def test_read_only_journal_and_comparison_guards(self):
        data = market_rows()
        with Ledger(self.path) as writable, self.assertRaises(ValueError):
            build_valuation(writable, DAY, NOON, data)
        first, second = self.value(data, NOON), self.value(data)
        with self.assertRaises(ValueError):
            diff_valuations(second, first)
        with self.assertRaises(ValueError):
            diff_valuations(first, self.value(data, AFTER, NEXT))
        with self.assertRaises(ValueError):
            diff_valuations(first, replace(second, total_net_assets=D(0)))
        self.write(event("flow", "deposit", account="demo", amount=1))
        with self.assertRaises(ValueError):
            diff_valuations(first, self.value(data))


class TestVerification(JournalCase):
    def seed(self):
        return [event("in", "deposit", PRIOR, account="demo", amount=100),
                event("lot", "buy", PRIOR, account="demo", symbol="A",
                      asset_type="otc_fund", shares=5, amount=10)]

    def previous(self, **changes):
        return self.value(nav(PRIOR, "2", **changes), PRIOR+"T21:00:00+08:00", PRIOR)

    def test_official_review_does_not_fall_back_to_proxy(self):
        rows = [market_rows()[2], nav(corporate_action_flag=True)]
        before, now = self.value(rows, NOON), self.value(rows)
        self.assertEqual(now.review_required_symbols, ("A",))
        self.assertEqual(now.valuation_status, "review_required")
        self.assertEqual(now.confirmed_market_value, 0)
        self.assertEqual(now.estimated_market_value, 0)
        self.assertFalse(now.valuation_complete)
        self.assertIsNone(now.total_net_assets)
        self.assertEqual(position(now, "A").review_reason, "corporate_action")
        change = revisions(before, now)["A"]
        self.assertEqual(change.new_tag, "OFFICIAL_NAV")
        self.assertEqual((change.old_status, change.new_status), ("OK", "REVIEW_REQUIRED"))
        self.assertFalse(change.estimated_to_confirmed)
        self.assertIsNone(change.difference)

    def test_return_comparison_threshold_and_late_prior_nav(self):
        reported = nav(reported_daily_return="0.0995")
        baseline = nav(PRIOR, "2")
        good = self.value([reported, baseline])
        self.assertEqual(good.valuation_status, "complete_official")
        self.assertEqual(position(good, "A").previous_nav.price, 2)
        bad = self.value([dict(reported, reported_daily_return="0.0994999"), baseline])
        self.assertEqual(position(bad, "A").review_reason, "reported_return_mismatch")
        self.assertFalse(bad.valuation_complete)
        self.assertEqual(self.value([reported, baseline], return_tolerance="0").valuation_status,
                         "review_required")
        delayed = [reported, dict(baseline, observed_at=AFTER)]
        self.assertEqual(position(self.value(delayed), "A").review_reason, "missing_comparison_nav")
        self.assertTrue(self.value(delayed, AFTER).valuation_complete)
        earlier = dict(baseline, observed_at=PRIOR+"T19:00:00+08:00", price="1.99")
        self.assertEqual(self.value([reported, earlier, baseline]), good)
        negative = nav(price="1.98", reported_daily_return="-0.01")
        self.assertTrue(self.value([negative, baseline]).valuation_complete)

    def test_one_batch_can_contain_multiple_nav_days_but_not_conflicting_prices(self):
        current = nav(observed_at=NIGHT, reported_daily_return="0.1")
        prior = nav(PRIOR, "2", observed_at=DAY+"T13:00:00Z")
        rows = [current, prior, dict(prior, observed_at=NIGHT)]
        snap = self.value(rows)
        self.assertEqual(snap.valuation_status, "complete_official")
        self.assertEqual(position(snap, "A").previous_nav.value_day, PRIOR)
        self.assertEqual(self.value(rows[::-1]), snap)
        self.assertEqual(self.value(rows, NOON).missing_symbols, ("A",))
        with self.assertRaisesRegex(ValueError, "conflicting observations"):
            self.value(rows+[dict(prior, price="1.99")])

    def test_comparison_nav_gap_uses_value_days_and_blocks_accounting(self):
        current = nav(reported_daily_return="0.1")
        at_limit = nav("2026-12-26", "2", observed_at=NOON)
        too_old = nav("2026-12-25", "2", observed_at=NOON)
        good = self.value([current, at_limit])
        self.assertEqual(good.max_nav_gap_days, 12)
        self.assertTrue(good.valuation_complete)
        rows = [current, too_old]
        rejected = self.value(rows)
        self.assertEqual(position(rejected, "A").review_reason, "missing_comparison_nav")
        self.assertIsNone(position(rejected, "A").previous_nav)
        self.assertIsNone(rejected.total_net_assets)
        self.assertFalse(reconcile_valuations(self.reader, self.previous(), rejected).balanced)
        self.assertTrue(self.value(rows, max_nav_gap_days=13).valuation_complete)
        for gap in (0, -1, True, 12.0):
            with self.assertRaises(ValueError):
                self.value(rows, max_nav_gap_days=gap)
        self.write(event("dist", "dividend", symbol="A", account="demo", amount=1))
        self.assertEqual(self.value(rows).review_required_symbols, ("A",))

    def test_split_and_dividend_must_match_day_symbol_and_account(self):
        self.write(event("other", "deposit", PRIOR, account="second", amount=10),
                   event("more", "buy", PRIOR, account="second", symbol="A", asset_type="otc_fund",
                         shares=1, amount=2),
                   event("old", "dividend", PRIOR, account="demo", symbol="A", amount=1),
                   event("dist", "dividend", account="second", symbol="A", amount=1))
        flagged = nav(corporate_action_flag=True)
        missing = self.value(flagged)
        self.assertEqual(missing.review_required_symbols, ("A",))
        self.assertTrue(all(p.review_required for p in missing.positions))
        self.write(event("new", "dividend", account="demo", symbol="A", amount=1))
        self.assertTrue(self.value(flagged).valuation_complete)

    def test_split_visible_only_at_correction_horizon(self):
        rows = [nav(PRIOR, "2"), nav(price="1", reported_daily_return="0")]
        initial = self.value(rows)
        self.assertEqual(initial.valuation_status, "review_required")
        self.write(event("split", "split", symbol="A", ratio=2, recorded_on=NEXT))
        self.assertEqual(self.value(rows), initial)
        self.assertFalse(self.value(rows, AFTER).valuation_complete)
        updated = self.value(rows, AFTER, corrected_through=NEXT)
        self.assertEqual((updated.symbols[0].shares, updated.total_net_assets), (10, 100))
        self.assertTrue(reconcile_valuations(self.reader, self.previous(), updated).balanced)
        with self.assertRaises(ValueError):
            self.value(rows, corrected_through=NEXT)
        with self.assertRaises(ValueError):
            diff_valuations(initial, updated)

    def test_bridge_verified_then_unexplained_and_journal_mismatch(self):
        a, b = self.previous(), self.value(nav())
        valid = reconcile_valuations(self.reader, a, b, reported_close=101)
        self.assertTrue(valid.balanced and valid.externally_verified)
        self.assertEqual((valid.opening, valid.closing, valid.unrealized_change), (100, 101, 1))
        gap = reconcile_valuations(self.reader, a, b, reported_close=102)
        self.assertEqual((gap.status, gap.unexplained_diff), ("unexplained_diff", 1))
        with self.assertRaises(ValueError):
            reconcile_valuations(self.reader, b, a)
        with self.assertRaises(ValueError):
            reconcile_valuations(self.reader, a, replace(b, valuation_complete=False))
        self.write(event("late", "deposit", account="demo", amount=3))
        with self.assertRaises(ValueError):
            reconcile_valuations(self.reader, a, b)

    def test_incomplete_either_endpoint_cannot_reconcile_green(self):
        ok = self.value(nav())
        previous = self.previous()
        stale = self.value(nav(PRIOR, "2"))
        absent = self.value([])
        review = self.value(nav(corporate_action_flag=True))
        proxy = self.value(market_rows()[2])
        for bad in (absent, stale, review, proxy):
            with self.subTest(bad=bad.valuation_status):
                result = reconcile_valuations(self.reader, previous, bad, reported_close=101)
                self.assertEqual(result.status, "incomplete")
                self.assertFalse(result.balanced or result.externally_verified)
                self.assertIsNone(result.closing)
                self.assertEqual(result.missing_valuation_symbols, ("A",))
        earlier = PRIOR+"T21:00:00+08:00"
        for bad in (self.value([], earlier, PRIOR),
                    self.value(nav("2027-01-05"), earlier, PRIOR),
                    self.previous(corporate_action_flag=True)):
            result = reconcile_valuations(self.reader, bad, ok)
            self.assertFalse(result.balanced or result.externally_verified)
            self.assertEqual(result.status, "incomplete")
            self.assertIsNone(result.opening)

    def test_bridge_over_multiple_days_with_pending_cash_and_yield(self):
        start = self.previous()
        self.write(event("sub", "subscribe", symbol="Z", account="demo", amount=8, asset_type="qdii"),
                   event("yield", "money_market_yield", account="demo", amount="0.01"))
        end = self.value(nav(NEXT, "2.2"), NEXT+"T21:00:00+08:00", NEXT)
        result = reconcile_valuations(self.reader, start, end, reported_close="101.01")
        self.assertTrue(result.externally_verified)
        self.assertEqual((end.cash.frozen_cash, result.income, result.unrealized_change), (8, D("0.01"), 1))

    def test_exchange_money_fund_mark_is_independent_of_cash_interest(self):
        self.write(event("mm", "buy", account="demo", asset_type="money_fund",
                         symbol="M", shares=2, amount=20),
                   event("income", "money_market_yield", account="demo", amount="0.001"))
        snap = self.value([nav(), dict(market_rows()[0], symbol="M")])
        self.assertEqual(position(snap, "M").unrealized_pnl, D("0.2"))
        self.assertEqual(snap.cash.available_cash, D("70.001"))
        self.assertEqual(snap.total_net_assets, D("101.201"))


class TestOfflineBoundary(JournalCase):
    seed = staticmethod(journal_rows)

    def call(self, args, expected=0):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(main(args), expected)
        if expected == 2:
            self.assertEqual(out.getvalue(), "")
            self.assertTrue(err.getvalue())
            self.assertNotIn("PRIVATE_MARKER", err.getvalue())
            self.assertNotIn(str(self.path), err.getvalue())
            return None
        self.assertEqual(err.getvalue(), "")
        return json.loads(out.getvalue())

    def args(self, filename):
        return ["valuation", "--db", str(self.path), "--market", str(filename),
                "--as-of", DAY, "--cutoff-at", NIGHT]

    def test_json_jsonl_and_cli_no_writes(self):
        original = self.path.read_bytes()
        rows = market_rows()
        expected = self.value(rows)
        grouped = {}
        for row in rows:
            grouped.setdefault(row["symbol"], []).append(row)
        self.assertEqual(expected, self.value(grouped))
        for ext, content in ((".json", dumps({"observations": rows})), (".json", dumps(rows)),
                             (".jsonl", "\n".join(map(dumps, rows)) + "\n\n")):
            path = self.path.with_suffix(ext)
            path.write_text(content, encoding="utf-8-sig")
            self.assertEqual(expected, self.value(path))
            self.assertEqual(self.call(self.args(path)), json.loads(dumps(expected)))
            custom = self.call(self.args(path)+["--max-nav-gap-days", "15"])
            self.assertEqual(custom["max_nav_gap_days"], 15)
            self.assertNotEqual(custom["snapshot_hash"], expected.snapshot_hash)
            degraded = self.call(self.args(path)+["--max-qdii-lag-days", "1"], 1)
            self.assertEqual(degraded["stale_symbols"], ["Q"])
            self.assertIsNone(degraded["total_net_assets"])
        self.assertEqual(original, self.path.read_bytes())
        self.assertEqual(self.call(["demo-valuation"])["later"]["snapshot_hash"], expected.snapshot_hash)

    def test_invalid_files_and_argument_errors_do_not_echo_input(self):
        path = self.path.with_name("PRIVATE_MARKER.json")
        args = self.args(path)
        self.call(args, 2)
        for content in ('{"symbol":"PRIVATE_MARKER",', '{"name":"PRIVATE_MARKER","name":"x"}',
                        dumps([dict(market_rows()[0], price="PRIVATE_MARKER")]),
                        dumps([dict(market_rows()[0], token="PRIVATE_MARKER")])):
            path.write_text(content, encoding="utf-8")
            self.call(args, 2)
        self.call(["PRIVATE_MARKER"], 2)
        self.call(args+["--invalid", "PRIVATE_MARKER"], 2)
        self.call(args+["--max-qdii-lag-days", "PRIVATE_MARKER"], 2)
        self.call(["valuation", "--db", str(path)], 2)
        missing = self.path.with_name("absent.sqlite")
        self.call(args+["--db", str(missing)], 2)
        self.assertFalse(missing.exists())

    def test_market_path_and_offline_package_boundaries(self):
        root = Path(__file__).resolve().parents[1]
        with self.assertRaises(ValueError):
            load_observations("//invalid/share/feed.json", DAY, NIGHT)
        with self.assertRaises(ValueError):
            load_observations(root/"data"/"_scratch"/"never-read.json", DAY, NIGHT)
        folder = root/"tools"/"personal_cio"
        modules = {p.stem for p in folder.glob("*.py")}
        self.assertTrue({"valuation", "valuation_demo", "market_feed"} <= modules)
        for path in folder.glob("*.py"):
            source = path.read_text(encoding="utf-8")
            self.assertLess(len(source.splitlines()), 800, path.name)
            self.assertLess(path.stat().st_size, 30000, path.name)
            # The existing B1 AST test checks every absolute import. Additionally
            # prohibit escape through parent packages and dynamic code loading.
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, ast.ImportFrom) and node.level:
                    self.assertEqual(node.level, 1)
                    self.assertIn(node.module, modules)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                    self.assertNotIn(node.func.id, {"__import__", "eval", "exec"})

    def test_numeric_json_parses_decimal_exactly(self):
        path = self.path.with_suffix(".json")
        content = dumps(market_rows()[0]).replace('"10.1"', '10.100000000001')
        path.write_text(content, encoding="utf-8")
        self.assertEqual(position(self.value(path), "E").unit_price, D("10.100000000001"))
        path.write_text(content.replace('10.100000000001', 'NaN'), encoding="utf-8")
        with self.assertRaises(ValueError):
            self.value(path)
