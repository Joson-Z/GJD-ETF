"""Offline checks for the historical reconstruction, independent of any real account."""
import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

from tools import paper_forward as pf
from tools import paper_forward_replay as replay


class HistoricalReplayTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.folder = Path(work.name)
        self.db = self.folder / "history.sqlite"
        self.base = date(2026, 12, 11)
        self.end = date(2026, 12, 25)
        self.warm, self.days = replay._window(self.end, self.base)
        codes = set(replay.CODES) | {c for group in replay.BROAD_BASE_GROUPS.values() for c in group}
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("CREATE TABLE daily(symbol,day,open,high,low,close,volume,PRIMARY KEY(symbol,day))")
            db.execute("CREATE TABLE units(code,day,shares,PRIMARY KEY(code,day))")
            db.execute("CREATE TABLE input_versions(id INTEGER PRIMARY KEY,kind,recorded_utc,body)")
            for i, day in enumerate(self.warm + self.days):
                for j, c in enumerate(sorted(codes)):
                    close = 1 + 0.001 * i * (1 + j % 4)
                    db.execute("INSERT INTO daily VALUES(?,?,?,?,?,?,?)",
                               (replay.classify_security(c).symbol, day, close-.005, close+.01,
                                close-.015, close, 1000000))
                    db.execute("INSERT INTO units VALUES(?,?,?)", (c, day, 10**8 + i * 1000))

    def test_replay_matches_actual_comparison_engine_and_does_not_touch_inputs(self):
        before = hashlib.sha256(self.db.read_bytes()).digest()
        out = replay.replay(self.db, self.end, self.base)
        self.assertEqual(list(self.folder.iterdir()), [self.db])
        self.assertEqual(out["checked_settlements"], 25 * len(self.days))
        self.assertEqual(out["forward_days"], 0)
        self.assertFalse(out["benchmarks"]["H00300"]["available"])
        for s in out["strategies"].values():
            self.assertEqual(s["equity_by_day"][str(self.base)], 50000.)
        ledger = self.folder / "simulation.sqlite"
        rules = self.folder / "rules.sqlite"
        pf.freeze_protocol_to_research_db(rules)
        pf.freeze_extension_rules_to_research_db(rules)

        def settings(day):
            return dict(now=datetime.fromisoformat(day + "T21:10:00+08:00"), history_db=self.db, fetch=False)

        pf.cmd_init_comparison_batch(ledger, rules, "offline", **settings(str(self.base)))
        with closing(sqlite3.connect(ledger)) as db:
            for i, day in enumerate(self.days):
                self.assertEqual(pf.run_all_batches(ledger, rules, **settings(day))[0].exit_code, 0)
                rows = db.execute("SELECT strategy_id,code,equity FROM forward_states WHERE as_of_day=?", (day,)).fetchall()
                self.assertEqual(len(rows), 25)
                for sid, code, equity in rows:
                    self.assertAlmostEqual(out["strategies"][sid]["daily"][i]["equity_per_code"][code], equity, places=4)
        self.assertEqual(hashlib.sha256(self.db.read_bytes()).digest(), before)

    def test_future_bars_and_late_policies_do_not_change_prefix(self):
        mid = date.fromisoformat(self.days[4])
        prior = replay.replay(self.db, mid, self.base)
        with closing(sqlite3.connect(self.db)) as db, db:
            body = json.dumps(["url", self.days[1], "增持ETF", "huijin"])
            db.execute("INSERT INTO input_versions VALUES(1,'articles',?,?)", (str(mid)+"T07:01:00+00:00", body))
            db.execute("UPDATE daily SET open=close, high=close*1.04, low=close*.93 WHERE day>?", (str(mid),))
        full = replay.replay(self.db, self.end, self.base)
        self.assertEqual(prior["signals_with_policy"], 0)
        self.assertGreater(full["signals_with_policy"], 0)
        for key, row in full["strategies"].items():
            self.assertEqual(prior["strategies"][key]["daily"], row["daily"][:5])
            self.assertTrue(all(f["day"] > f["signal_day"] for f in row["fills"]))
        with closing(sqlite3.connect(self.db)) as db:
            sessions = self.warm + self.days
            bars, _ = replay._load(db, sessions)
            contexts = list(replay._contexts(sessions, bars, replay._articles(db), {}))
            self.assertFalse(contexts[5].hard_policy_days)
            self.assertTrue(contexts[6].hard_policy_days)

    def test_reject_gaps_and_disallow_silent_backfill(self):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("DELETE FROM units WHERE code='510300' AND day=?", (self.warm[-2],))
        with self.assertRaisesRegex(ValueError, "滞后份额"):
            replay.replay(self.db, self.end, self.base)
        marked = replay.replay(self.db, self.end, self.base, allow_missing_shares=True)
        self.assertIn(self.warm[-2], marked["share_gaps"])
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("DELETE FROM daily WHERE symbol='sh588170' AND day=?", (self.days[2],))
        with self.assertRaisesRegex(ValueError, "拒绝跳日"):
            replay.replay(self.db, self.end, self.base, allow_missing_shares=True)

    def test_split_scales_existing_assets_and_only_prior_price_history(self):
        bars = [pf.OhlcvBar("588170", day, v, v, v, v, 1., shares=qty)
                for day, v, qty in [("2026-07-02", 3., 100), ("2026-07-03", 3., 300), ("2026-07-06", 1., 300)]]
        signal = bars[1].timestamp
        adj = replay._rescale(bars, signal, 3)
        self.assertEqual([(b.close, b.shares) for b in adj], [(1., 300)] * 3)
        self.assertEqual(bars[0].close, 3.)
        st = replay._initial(pf.ALL_REGISTERED_RULES[0], "588170", bars[:2])
        st = replace(st, core_shares=200, core_peak=4.5, core_cost_yuan=613,
                     tactical_tranches=({"shares": 100, "buy_price": 3., "buy_fee": .1},),
                     extra_meta_json=json.dumps({"q004": {"ref_high_locked": 3.9}}))
        post = replay._convert(st, 3)
        self.assertEqual(post.equity_at(1.), st.equity_at(3.))
        self.assertEqual(post.core_cost_yuan, st.core_cost_yuan)
        self.assertEqual(post.tactical_tranches[0]["buy_price"], 1.)
        self.assertAlmostEqual(post.extra_meta_dict()["q004"]["ref_high_locked"], 1.3)

    def test_ex_date_dividend_uses_record_day_qty_without_reinvestment(self):
        prices = {"2026-01-16": 50000., "2026-01-19": 49877., "2026-01-27": 49900.}
        qty = {"2026-01-16": {"510300": 1000}, "2026-01-19": {"510300": 0}}
        result = replay._with_dividends(prices, qty)
        self.assertEqual(result["dividends"], 123.)
        self.assertEqual(result["equity_by_day"]["2026-01-19"], 50000.)
        self.assertEqual(prices["2026-01-19"], 49877.)
        self.assertAlmostEqual(result["return_pct"], .046)
        self.assertEqual(result["max_drawdown_pct"], 0)
        self.assertEqual(replay._with_dividends(prices, {})["dividends"], 0)
