"""Verify the simulated ledger against prior equity and the submitted orders."""
from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from tools import strategy_validation as sv


class SimulatedLedgerFillsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        work = tempfile.TemporaryDirectory(dir=sv.ROOT / "data")
        cls.addClassCleanup(work.cleanup)
        ledger = Path(work.name) / "fixture.sqlite"
        built = sv.build_simulated_ledger(ledger, ledger.with_suffix(".json"), days=140)
        cls.days = built["sim_days"]
        with closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            cls.rows = db.execute("""
                SELECT t.*, p.orders_json, prev.equity AS prev_eq, prev.cash AS prev_cash,
                       prev.core_shares AS prev_qty, cur.cash AS cash, cur.core_shares AS qty
                FROM forward_settlements t JOIN forward_plans p ON p.plan_key=t.settle_key
                JOIN forward_states cur ON cur.state_key=t.settle_key
                JOIN forward_states prev
                  ON prev.state_key=? || ':' || t.signal_day || ':' || t.strategy_id
                                      || ':v' || t.rule_version || ':' || t.code
                WHERE instr(t.settle_key,?)=1
            """, (sv.TARGET_BATCH_ID, sv.TARGET_BATCH_ID + ":")).fetchall()

    def test_returns_use_prior_close(self):
        self.assertEqual(len(self.rows), len(self.days) * 25)
        for r in self.rows:
            self.assertEqual(r["day_return_pct"], round((r["end_equity"] / r["prev_eq"] - 1) * 100, 2),
                             r["settle_key"])

    def test_fill_prices_cash_fees_and_unfilled_examples(self):
        actions, unfilled = set(), set()
        for r in self.rows:
            order, = json.loads(r["orders_json"])
            fills = json.loads(r["fills_json"])
            self.assertEqual(len(fills), r["fill_count"])
            action = order["action"]
            cash, qty, fees = r["prev_cash"], r["prev_qty"], 0.0
            if not fills and not action.startswith("hold_"):
                unfilled.add((r["target_day"], r["strategy_id"], r["code"]))
            for fill in fills:
                actions.add(action)
                price, size = fill["price"], fill["shares"]
                self.assertEqual(size, order["shares"])
                self.assertEqual(fill["side"], action.split("_")[-1])
                self.assertLessEqual(r["bar_low"], price)
                self.assertGreaterEqual(r["bar_high"], price)
                if action == "limit_buy":
                    self.assertLessEqual(price, order["price"])
                elif action == "limit_sell":
                    self.assertGreaterEqual(price, order["price"])
                else:
                    self.assertEqual(price, r["bar_open"])
                fee = round(max(0.10, size * price * 0.0001), 2)
                self.assertEqual(fill["fee"], fee)
                fees += fee
                signed_size = size if fill["side"] == "buy" else -size
                cash -= signed_size * price + fee
                qty += signed_size
            self.assertEqual(r["day_fees"], round(fees, 2))
            self.assertAlmostEqual(r["cash"], cash, places=5)
            self.assertEqual(r["qty"], qty)
            self.assertAlmostEqual(r["end_equity"], cash + qty * r["bar_close"], places=5)
        self.assertEqual(actions, {"open_buy", "open_sell", "limit_buy", "limit_sell"})
        self.assertEqual(unfilled, {(self.days[7], "Q001_TREND_CAP_SHIELD", "562500"),
                                    (self.days[21], "Q004_LEFT_D_BATCH", "562500")})
