"""B1 synthetic only: no dependencies on production configuration or private files."""
import ast
import csv
import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import FrozenInstanceError
from decimal import Decimal as D, localcontext
from pathlib import Path

from tools.personal_cio import Ledger
from tools.personal_cio.cli import main
from tools.personal_cio.demo import DAYS, STATEMENTS, prices, run, synthetic
from tools.personal_cio.models import dumps


def ev(uid, kind, i=0, **fields):
    return dict(event_id=uid, day=DAYS[i], kind=kind, **fields)


def credit(value="100"):
    return ev("in", "deposit", account="a", amount=value)


def buy(uid="lot", i=0, qty="3", amount="10", **options):
    return ev(uid, "buy", i, account="a", symbol="X", asset_type="etf",
              shares=qty, amount=amount, **options)


def reserve(uid, qty, i=1, **kw):
    return ev(uid, "redeem_apply", i, account="a", symbol="X", shares=qty, **kw)


class TestLedger(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "b1.sqlite"
        self.db = Ledger(self.path)
        self.addCleanup(self.db.close)

    def snap(self, i=0, **kw):
        return self.db.snapshot(DAYS[i], {"X": "4"}, **kw)

    def reject(self, *events):
        prior = self.db.history()
        with self.assertRaises(ValueError):
            self.db.append(events)
        self.assertEqual(self.db.history(), prior)

    def test_sixteen_closes_and_identity(self):
        rows = run()
        self.assertEqual(len(rows), 16)
        for i, row in enumerate(rows):
            with self.subTest(day=row.day):
                self.assertEqual(row.reported_close, D(STATEMENTS[i]))
                self.assertEqual(row.balanced, i != 11)
                self.assertEqual(row.unexplained_diff, 7 if i == 11 else 0)
                self.assertEqual(row.sealed_historical_diff, 7 if i == 12 else 0)
                self.assertEqual(row.reported_close-row.opening-row.external_net_flow,
                                 row.realized+row.unrealized_change+row.income-row.fees
                                 +row.rounding_diff+row.unexplained_diff+row.sealed_historical_diff)
                self.assertEqual(row.external_net_flow, {0: 10000, 13: -100}.get(i, 0))
                if i:
                    self.assertEqual(row.opening, rows[i-1].closing)
        self.assertEqual(rows[0].snapshot.accounts, (("broker", D(4000)), ("main", D(6000))))
        self.assertEqual(rows[8].realized, 30)
        self.assertEqual(rows[10].fees, 1)
        self.assertEqual(rows[12].income, D("0.01"))
        self.assertEqual(rows[14].unrealized_change, 0)
        self.assertEqual(rows[15].snapshot.cash.external_net_flow, 9900)
        self.assertEqual(rows[15].closing, D("10054.30"))

    def test_pending_partial_and_refund(self):
        self.db.append(synthetic())
        first = self.db.snapshot(DAYS[1], prices(1))
        self.assertEqual(first.pending_subscriptions[0].status, "PENDING_SHARES")
        self.assertEqual(first.cash.frozen_cash, 1500)
        self.assertEqual(first.cash.available_cash, 7499)
        self.assertEqual([lot.symbol for lot in first.lots], ["E"])
        second = self.db.snapshot(DAYS[2], prices(2))
        self.assertFalse(second.pending_subscriptions)
        self.assertEqual(second.cash.available_cash, 7797)
        self.assertEqual(second.cash.frozen_cash, 0)
        self.assertEqual(second.lots[1].shares, 600)
        self.assertEqual(second.lots[1].fee, 2)
        self.assertEqual(second.lots[1].cost_basis, 1200)
        self.assertEqual(second.lots[1].share_class, "C")

    def test_dividend_reinvestment_and_switch(self):
        self.db.append(synthetic())
        self.assertEqual(self.snap(2).cash.receivable_cash, 10)
        self.assertEqual(self.snap(3).cash.receivable_cash, 12)
        self.assertEqual(self.snap(4).cash.receivable_cash, 0)
        a = self.snap(4).lots[-1]
        self.assertEqual((a.confirmed_date, a.source_event_id, a.shares, a.cost_basis),
                         (DAYS[4], "auto", 6, 12))
        s = self.snap(5)
        self.assertEqual((s.lots[-1].symbol, s.lots[-1].cost_basis, s.lots[-1].fee), ("B", 199, 1))
        self.assertEqual(s.disposals[0].allocations[0].lot_id, "initial")
        self.assertEqual(s.disposals[0].allocations[0].shares, 100)
        self.assertEqual(s.disposals[0].event_id, s.lots[-1].source_event_id)
        self.assertEqual(s.fees, 4)
        self.assertEqual(s.income, 22)
        self.assertEqual(s.cash.external_net_flow, 10000)

    def test_duplicate_or_wrong_claim_settlement(self):
        self.db.append([credit(), buy(), ev("due", "dividend", account="a", symbol="X", amount=1)])
        self.reject(ev("pay", "redeem_settle", ref="due"))
        self.db.append([ev("pay", "dividend_pay", ref="due")])
        self.reject(ev("again", "dividend_pay", ref="due"))
        self.reject(ev("auto", "reinvest", shares=1, ref="due"))

    def test_fifo_and_concurrent_reservations(self):
        self.db.append([credit(), buy(), buy("next", 1, "5", "50"),
                        reserve("r1", "1"), reserve("r2", "3")])
        state = self.snap(1)
        self.assertEqual([x.locked_shares for x in state.lots], [3, 1])
        self.reject(reserve("over", "5"))
        self.reject(ev("anchor", "checkpoint", 2, balances={"a": "40"}, positions=[],
                       equity=40, prices={"X": 4}, reason="manual"))
        self.db.append([ev("confirm2", "redeem_confirm", 2, ref="r2", amount=20),
                        ev("c1", "cancel", 2, ref="r1")])
        sales = self.snap(2).disposals[0].allocations
        self.assertEqual([(a.lot_id, a.shares) for a in sales], [("lot", 2), ("next", 1)])
        self.assertEqual(self.snap(2).lots[0].locked_shares, 0)
        self.db.append([reserve("r3", 5, 3), ev("c3", "redeem_confirm", 3, ref="r3", amount=40)])
        self.assertEqual(self.snap(3).lots, ())
        self.assertEqual(self.snap(3).realized, 0)

    def test_explicit_lot_and_idempotent_release(self):
        self.db.append([credit(), buy(), buy("second"), reserve("r", 1, lot_id="second")])
        self.assertEqual([lot.locked_shares for lot in self.snap(1).lots], [0, 1])
        self.db.append([ev("free", "cancel", 2, ref="r")])
        self.reject(ev("again", "cancel", 2, ref="r"))
        self.reject(ev("late", "redeem_confirm", 2, ref="r", amount=1))

    def test_transit_not_available(self):
        self.db.append([credit("10"), buy(), reserve("redeem", "2"),
                        ev("ok", "redeem_confirm", 2, ref="redeem", amount="12", fee="1")])
        cash = self.snap(2).cash
        self.assertEqual((cash.available_cash, cash.in_transit_cash), (0, 11))
        self.reject(ev("debit", "withdraw", 3, account="a", amount=1))
        self.reject(ev("wrong", "redeem_settle", 3, ref="redeem"))
        self.reject(ev("again", "redeem_confirm", 3, ref="redeem", amount="12"))
        self.db.append([ev("paid", "redeem_settle", 4, ref="ok")])
        self.assertEqual(self.snap(4).cash.available_cash, 11)
        self.reject(ev("paid2", "redeem_settle", 4, ref="ok"))

    def test_missing_price_preserves_all_and_blocks_bridge(self):
        self.db.append(synthetic())
        s = self.db.snapshot(DAYS[9], {"M": "1", "A": "2.2", "E": None})
        self.assertEqual(s.lots, self.db.snapshot(DAYS[9], prices(9)).lots)
        self.assertEqual(s.missing_valuation_symbols, ("B", "E"))
        self.assertEqual(s.pending_subscriptions[0].amount, 400)
        self.assertEqual(s.cash.in_transit_cash, 329)
        self.assertFalse(s.valuation_complete)
        self.assertIsNone(s.net_assets)
        for current, prior in [(prices(9), {}), ({}, prices(8))]:
            daily = self.db.reconcile(DAYS[9], current, prior, reported_close=100)
            self.assertFalse(daily.balanced)
            self.assertEqual(daily.status, "incomplete")
            self.assertIsNone(daily.difference)

    def test_overspend_and_missing_or_duplicate_application(self):
        self.db.append([credit()])
        self.reject(reserve("bad", 1))
        self.reject(ev("bad", "confirm", ref="none", amount=1, shares=1))
        self.reject(ev("bad", "redeem_confirm", ref="none", amount=1))
        self.db.append([ev("sub", "subscribe", account="a", symbol="X", asset_type="qdii", amount=90)])
        self.reject(buy(amount="11"))
        self.reject(ev("too", "confirm", ref="sub", shares=1, amount=90, fee=1))
        self.db.append([ev("ok", "confirm", ref="sub", shares="0.01", amount=60)])
        self.assertEqual(self.snap().cash.available_cash, 40)
        self.reject(ev("dup", "confirm", ref="sub", shares=1, amount=2))
        self.reject(ev("cancel", "cancel", ref="sub"))

    def test_invalid_inputs(self):
        self.db.append([credit()])
        for bad in [0, -1, "NaN", "Infinity", "0.0000000000001", True, 1.5, "1e3", None]:
            with self.subTest(value=bad):
                self.reject(buy(qty=bad))
        for day in ("2027-02-29", "20270102", "2027-1-01", "2027-01-01T10:05"):
            self.reject(dict(buy(), day=day))
        self.reject(dict(buy(), fee="-1"))
        self.reject(dict(buy(), misc="unexpected"))
        self.reject(dict(buy(), asset_type="unknown"))
        self.reject(dict(buy(), recorded_on="2026-01-01"))
        self.reject(ev("t", "transfer", account="a", to_account="outside", amount=10))
        self.reject(ev("t", "withdraw", account="unknown", amount=1))
        for price in ["0", -1, 1.1, "NaN"]:
            with self.assertRaises(ValueError):
                self.db.snapshot(DAYS[0], {"X": price})

    def test_rounding_boundaries_do_not_change_cash(self):
        self.db.append([credit()])
        for value, tol, rounding, unexplained in [
                ("100.02", "0.02", ".02", "0"), ("99.98", "0.02", "-.02", "0"),
                ("100.021", "0.02", "0", ".021"), ("100.001", "0", "0", ".001"),
                ("99.975", "0.01", "0", "-.025")]:
            r = self.db.reconcile(DAYS[0], {}, {}, reported_close=value, tolerance=tol)
            self.assertEqual(r.balanced, D(unexplained) == 0)
            self.assertEqual((r.rounding_diff, r.unexplained_diff), (D(rounding), D(unexplained)))
            self.assertEqual(r.closing, 100)
        with self.assertRaises(ValueError):
            self.db.reconcile(DAYS[0], {}, {}, tolerance="-0.01")
        row = self.db.reconcile(DAYS[0], {}, {})
        self.assertEqual(row.status, "internal_only")
        self.assertFalse(row.externally_verified)

    def test_historical_statement_replays_even_after_seal(self):
        self.db.append(synthetic())
        with Ledger(self.path, readonly=True) as reader:
            gap = reader.reconcile(DAYS[11], prices(11), prices(10))
            self.assertFalse(gap.externally_verified)
            self.assertEqual(gap.unexplained_diff, 7)
            with self.assertRaisesRegex(ValueError, "conflicting external"):
                reader.reconcile(DAYS[11], prices(11), prices(10), reported_close=gap.closing)
            anchor = reader.reconcile(DAYS[12], prices(12), prices(11))
            self.assertTrue(anchor.externally_verified)
            self.assertEqual(anchor.sealed_historical_diff, 7)

    def test_statement_conflict_and_explicit_revision(self):
        self.db.append([credit(), ev("s", "statement", equity=105)])
        self.reject(ev("s2", "statement", equity=100))
        self.reject(ev("m", "checkpoint", prices={}, equity=100, balances={"a": 100}, reason="wrong"))
        self.db.append([ev("fix", "amend", 2, ref="s", changes={"equity": 100})])
        self.assertFalse(self.db.reconcile(DAYS[0], {}, {}).balanced)
        self.assertTrue(self.db.reconcile(DAYS[0], {}, {}, corrected_through=DAYS[2]).externally_verified)

    def test_cli_rejects_conflict_without_echoing_input(self):
        self.db.append([credit()])
        f = self.path.with_suffix(".jsonl")
        f.write_text(dumps(dict(credit(), account="synthetic_sentinel")), encoding="utf8")
        err = io.StringIO()
        with redirect_stderr(err):
            self.assertEqual(main(["import", "--db", str(self.path), "--file", str(f)]), 2)
        self.assertIn("event_id conflict", err.getvalue())
        self.assertNotIn("synthetic_sentinel", err.getvalue())

    def test_subsequent_amendment_cannot_rewrite_sealed_day(self):
        self.db.append([credit(), buy(), ev("fix", "amend", 1, ref="lot", changes={"fee": 1})])
        self.db.checkpoint("c", DAYS[2], balances={"a": 89}, prices={"X": 4},
                           equity=101, reason="verified")
        self.reject(ev("fix2", "amend", 3, ref="fix", changes={"fee": 2}))

    def test_fractional_fifo_principal_conserved(self):
        self.db.append([credit(), buy(qty="1.000000000003", amount="0.003")])
        for i, n in enumerate(["0.333333333334", "0.333333333334", "0.333333333335"]):
            self.db.append([reserve("r"+str(i), n), ev("confirm"+str(i), "redeem_confirm", 1,
                            ref="r"+str(i), amount="0.001")])
        state = self.snap(1)
        self.assertFalse(state.lots)
        self.assertEqual(state.realized, 0)
        self.assertEqual(sum(d.allocations[0].cost_basis for d in state.disposals), D("0.003"))

    def test_small_yield_exact_across_contexts(self):
        with localcontext() as ctx:
            ctx.prec = 4
            self.db.append([credit()] + [ev("y"+str(i), "money_market_yield", account="a",
                                           amount="0.000001") for i in range(13)])
            self.assertEqual(self.snap().cash.available_cash, D("100.000013"))
            self.assertEqual(self.snap().income, D("0.000013"))

    def test_jsonl_csv_overlap_and_atomic_rejection(self):
        path = self.path.with_suffix(".jsonl")
        rows = synthetic()
        path.write_text("\n".join(map(dumps, rows)), encoding="utf8")
        self.assertEqual(self.db.import_file(path), len(rows))
        start = [self.db.snapshot(day, prices(i)) for i, day in enumerate(DAYS)]
        csv_path = self.path.with_suffix(".csv")
        with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=sorted(set().union(*(r.keys() for r in rows))))
            w.writeheader()
            for row in rows[3:]:
                w.writerow({k: dumps(v) if isinstance(v, dict) else v for k, v in row.items()})
        for _ in range(2):
            self.assertEqual(self.db.import_file(path), 0)
            self.assertEqual(self.db.import_file(csv_path), 0)
        self.assertEqual(self.db.append([dict(rows[0], amount="10000.00")]), 0)
        self.assertEqual(start, [self.db.snapshot(day, prices(i)) for i, day in enumerate(DAYS)])
        self.reject(ev("extra", "deposit", 15, account="main", amount=30), dict(rows[0], amount="1"))
        self.assertEqual(len(self.db.history()), len(rows))

    def test_invalid_file_rolls_back(self):
        path = self.path.with_suffix(".jsonl")
        path.write_text(dumps(credit())+'\n{"kind":"a","kind":"b"}', encoding="utf8")
        with self.assertRaises(ValueError):
            self.db.import_file(path)
        path = path.with_suffix(".csv")
        for header in ["event_id,kind,day,day", "day", "event_id,kind,day\nid,buy"]:
            path.write_text(header, encoding="utf8")
            with self.assertRaises(ValueError):
                self.db.import_file(path)
        self.assertEqual(self.db.history(), [])

    def test_t_plus_three_amend_and_chain(self):
        self.db.append([credit(), buy(fee=1)])
        before = self.snap(1)
        self.db.append([ev("fix", "amend", 3, ref="lot", changes={"fee": "2"})])
        self.assertEqual(self.snap(1), before)
        corrected = self.snap(1, corrected_through=DAYS[3])
        self.assertEqual(corrected.cash.available_cash, 88)
        self.assertEqual(corrected.lots[0].source_event_id, "lot")
        self.assertEqual(corrected.applied_ids, ("in", "lot", "fix"))
        self.assertEqual(self.db.reconcile(DAYS[3], {"X": 4}, {"X": 4}).fees, 1)
        self.reject(ev("stale", "amend", 4, ref="lot", changes={"fee": 3}))
        self.reject(ev("bad", "amend", 4, ref="fix", changes={"amount": 200}))
        self.db.append([ev("fix2", "amend", 4, ref="fix", changes={"fee": 3})])
        self.assertEqual(self.snap(4).fees, 3)
        self.assertEqual(self.snap(1, corrected_through=DAYS[3]), corrected)
        self.assertEqual(self.db.history()[1]["fee"], 1)
        self.reject(ev("late", "deposit", 1, account="a", amount=1))
        self.db.append([ev("late", "deposit", 1, account="a", amount=1, recorded_on=DAYS[5])])
        self.assertEqual(self.snap(1), before)
        self.assertEqual(self.snap(1, corrected_through=DAYS[5]).cash.available_cash, 88)

    def test_cancel_preserves_original_and_releases_once(self):
        self.db.append([credit(), ev("p", "subscribe", account="a", symbol="X",
                                     amount=55, asset_type="otc_fund")])
        prior = self.snap(1)
        self.db.append([ev("cancel", "cancel", 3, ref="p")])
        self.assertEqual(prior, self.snap(1))
        self.assertEqual(prior.cash.frozen_cash, 55)
        self.assertEqual(self.snap(3).cash.available_cash, 100)
        self.assertEqual(self.snap(3).pending_subscriptions, ())
        self.reject(ev("again", "cancel", 4, ref="p"))

    def test_checkpoint_freezes_without_erasing_gap(self):
        self.db.append([credit(), buy()])
        before = self.snap(1)
        self.assertFalse(self.db.reconcile(DAYS[1], {"X": 4}, {"X": 4}, reported_close=105).balanced)
        cp = ev("seal", "checkpoint", 3, prices={"X": 4}, equity="105",
                balances={"a": 93}, reason="matched bank statement")
        for wrong in [dict(prices={}), dict(balances={"a": 90}), dict(reason=""), dict(balances={})]:
            self.reject(dict(cp, **wrong))
        self.db.append([cp])
        self.assertEqual(self.snap(1), before)
        self.assertEqual(self.snap(1, corrected_through=DAYS[3]).net_assets, 102)
        self.assertEqual(self.snap(3).checkpoints[0].sealed_historical_diff, 3)
        self.assertEqual(self.snap(3).income, 0)
        self.reject(ev("late", "deposit", 3, amount=1, account="a"))
        self.reject(ev("late", "deposit", 1, amount=1, account="a", recorded_on=DAYS[4]))
        self.reject(ev("edit", "amend", 4, ref="lot", changes={"amount": "2"}))
        self.reject(ev("edit", "amend", 4, ref="seal", changes={"amount": "2"}))
        self.db.append([ev("y", "money_market_yield", 4, amount="0.001", account="a")])
        current = self.db.reconcile(DAYS[4], {"X": 4}, {"X": 4}, reported_close="105.001")
        self.assertEqual((current.status, current.sealed_historical_diff), ("verified", 0))

    def test_checkpoint_position_reset_excludes_unrealized_jump(self):
        self.db.append([credit()])
        position = dict(lot_id="p", symbol="X", account="a", asset_type="etf", share_class="C",
                        confirmed_date=DAYS[0], shares="5", cost_basis="15", fee="0.01")
        self.db.checkpoint("seal", DAYS[1], balances={"a": "80"}, equity="100",
                           prices={"X": 4}, positions=[position], reason="opening lots")
        row = self.db.reconcile(DAYS[1], {"X": 4}, {}, reported_close=100)
        self.assertEqual(row.unrealized_change, 0)
        self.assertEqual(row.snapshot.checkpoints[0].unrealized_reset, 5)
        self.assertEqual(row.snapshot.lots[0].source_event_id, "seal")
        self.assertEqual(self.db.reconcile(DAYS[2], {"X": 5}, {"X": 4}).unrealized_change, 5)

    def test_checkpoint_preserves_all_pending_cash(self):
        self.db.append([r for r in synthetic() if r["day"] <= DAYS[9]])
        s = self.db.snapshot(DAYS[9], prices(9))
        self.db.checkpoint("m", DAYS[9], balances=dict(s.accounts), prices=prices(9),
                           equity=s.net_assets, reason="synthetic")
        after = self.db.snapshot(DAYS[9], prices(9))
        self.assertEqual((after.cash, after.pending_subscriptions, after.unsettled),
                         (s.cash, s.pending_subscriptions, s.unsettled))

    def test_readonly_reopen_and_append_only_guards(self):
        self.db.append([credit()])
        with Ledger(self.path, readonly=True) as reader:
            s = reader.snapshot(DAYS[0], {})
            with self.assertRaises(FrozenInstanceError):
                s.cash.available_cash = 0
            with self.assertRaises(ValueError):
                reader.append([buy()])
        with sqlite3.connect(self.path) as db:
            for command in ["UPDATE events SET body='bad'", "DELETE FROM events",
                            "INSERT OR REPLACE INTO events SELECT * FROM events"]:
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(command)
        db.close()
        absent = self.path.with_name("absent.sqlite")
        with self.assertRaises(sqlite3.OperationalError):
            Ledger(absent, readonly=True)
        self.assertFalse(absent.exists())

    def test_distribution_after_exit_requires_ownership_per_account(self):
        self.db.append([credit(), ev("other", "open_account", account="b"), buy(),
                        ev("exit", "sell", 2, account="a", symbol="X", shares=3, amount=12)])
        due = ev("d", "dividend", 2, account="a", symbol="X", amount=2, record_date=DAYS[1])
        self.reject(dict(due, account="b"))
        self.reject(dict(due, record_date=DAYS[2]))
        self.reject(dict(due, record_date=DAYS[3]))
        self.db.append([due, ev("pay", "dividend_pay", 3, ref="d")])
        self.assertEqual(self.snap(3).cash.available_cash, 104)
        self.assertFalse(self.snap(3).lots)

    def test_distribution_after_redemption_but_not_pending_application(self):
        self.db.append([credit(), ev("sub", "subscribe", account="a", symbol="Y",
                                     asset_type="otc_fund", amount=5)])
        due = ev("d", "dividend", 3, account="a", symbol="Y", amount=1)
        self.reject(due)
        self.db.append([ev("ok", "confirm", 1, ref="sub", amount=5, shares=5),
                        ev("lock", "redeem_apply", 2, account="a", symbol="Y", shares=5),
                        ev("out", "redeem_confirm", 2, ref="lock", amount=6)])
        self.reject(dict(due, record_date=DAYS[0]))
        self.db.append([due])
        self.assertEqual(self.snap(3).cash.receivable_cash, 1)

    def test_sell_fifo_and_amended_proceeds(self):
        sale = ev("out", "sell", 1, account="a", symbol="X", shares=4, amount=24, fee=1)
        self.db.append([credit(), buy(), buy("second", 1, 2, 8), sale])
        s = self.snap(1)
        self.assertEqual([p.lot_id for p in s.disposals[0].allocations], ["lot", "second"])
        self.assertEqual((s.cash.available_cash, s.realized, s.fees, s.lots[0].cost_basis),
                         (105, 10, 1, 4))
        self.assertFalse(s.pending_redemptions or s.unsettled)
        self.db.append([ev("fix", "amend", 2, ref="out", changes={"fee": "0.2"}),
                        ev("fix2", "amend", 3, ref="fix", changes={"amount": 18, "shares": 3})])
        self.assertEqual(self.snap(1), s)
        self.assertEqual(self.snap(2).cash.available_cash, D("105.8"))
        self.assertEqual((self.snap(3).realized, self.snap(3).lots[0].shares), (8, 2))

    def test_sell_lot_locks_and_restricted_types(self):
        self.db.append([credit(), buy(), buy("new", 1, 2, 8), reserve("lock", 2)])
        sale = ev("sell", "sell", 1, account="a", symbol="X", shares=2, amount=8)
        self.reject(dict(sale, lot_id="lot"))
        self.reject(dict(sale, shares=4))
        self.reject(dict(sale, fee=8))
        self.db.append([dict(sale, lot_id="new")])
        self.assertEqual(self.snap(1).lots[0].locked_shares, 2)
        for asset in ("otc_fund", "qdii", "money_fund"):
            rows = [dict(buy("add", 2), asset_type=asset, symbol="Y"),
                    dict(sale, event_id="exit", day=DAYS[2], symbol="Y")]
            if asset == "money_fund":
                self.db.append(rows)
                self.assertEqual(self.snap(2).lots[-1].shares, 1)
            else:
                self.reject(*rows)

    def test_weekend_and_holiday_bridge(self):
        self.db.append([credit(), buy(), ev("sat", "money_market_yield", 5, account="a", amount="0.01"),
                        ev("sun", "deposit", 6, account="a", amount=6),
                        ev("sell", "sell", 7, account="a", symbol="X", shares=3, amount=14, fee=1),
                        ev("d", "dividend", 8, account="a", symbol="X", amount=1),
                        ev("seal", "checkpoint", 9, balances={"a": 110}, prices={}, equity=111,
                           reason="synthetic")])
        for i in (7, 8):
            with self.assertRaises(ValueError):
                self.db.reconcile(DAYS[7], {}, {}, previous_day=DAYS[i])
        r = self.db.reconcile(DAYS[7], {}, {"X": 4}, previous_day=DAYS[4], reported_close="109.01")
        self.assertEqual((r.status, r.income, r.external_net_flow), ("verified", D("0.01"), 6))
        r = self.db.reconcile(DAYS[15], {}, {"X": 4}, previous_day=DAYS[3], reported_close=111)
        self.assertEqual((r.status, r.realized, r.unrealized_change, r.fees), ("verified", 4, -2, 1))
        self.assertEqual((r.income, r.sealed_historical_diff), (D("1.01"), D("0.99")))
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["reconcile", "--db", str(self.path), "--as-of", DAYS[7],
                                   "--previous-day", DAYS[4], "--prices", "{}",
                                   "--previous-prices", '{"X":4}']), 0)
        self.assertEqual(json.loads(out.getvalue())["external_net_flow"], "6")

    def test_offline_isolation(self):
        folder = Path(__file__).resolve().parents[1]/"tools"/"personal_cio"
        for path in folder.glob("*.py"):
            source = path.read_text(encoding="utf8")
            self.assertNotIn("data/"+"personal/", source.replace("\\", "/"))
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, ast.Import):
                    imports = [a.name.split(".")[0] for a in node.names]
                elif isinstance(node, ast.ImportFrom) and not node.level:
                    imports = [node.module.split(".")[0]]
                else:
                    continue
                self.assertTrue(set(imports) <= {"ast", "argparse", "csv", "datetime", "dataclasses",
                                "decimal", "hashlib", "json", "pathlib", "re", "sqlite3", "sys",
                                "tempfile", "__future__"}, path.name)
        with self.assertRaises(ValueError):
            self.db.import_file("//invalid/share/file.csv")

    def test_cli_round_trip(self):
        def call(*args, exit_code=0):
            out = io.StringIO()
            with redirect_stdout(out), redirect_stderr(io.StringIO()):
                status = main(list(args))
            self.assertEqual(status, exit_code)
            return json.loads(out.getvalue()) if status != 2 else None

        args = ["--db", str(self.path)]
        f = self.path.with_suffix(".jsonl")
        f.write_text(dumps(credit())+"\n"+dumps(buy()), encoding="utf8")
        self.assertEqual(call("import", *args, "--file", str(f)), {"inserted": 2})
        call("snapshot", *args, "--as-of", DAYS[0], "--prices", "{}", exit_code=1)
        args2 = [*args, "--as-of", DAYS[0], "--prices", '{"X":4}']
        self.assertEqual(call("snapshot", *args2)["net_assets"], "102")
        self.assertEqual(call("reconcile", *args2, "--previous-prices", "{}",
                              "--reported-close", "105", exit_code=1)["unexplained_diff"], "3")
        f.write_text(dumps(ev("anchor", "checkpoint", prices={"X": 4}, balances={"a": 93},
                              equity=105, reason="manual")), encoding="utf8")
        self.assertEqual(call("checkpoint", *args, "--file", str(f)), {"inserted": 1})
        self.assertEqual(call("snapshot", *args2)["net_assets"], "105")
        call("snapshot", *args2, "--corrected-through", "bad", exit_code=2)
        self.assertEqual(len(call("demo-synthetic")), 16)
