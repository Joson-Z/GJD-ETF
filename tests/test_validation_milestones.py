"""Synthetic-only checkpoint tests and reproducible local demo (no cloud data)."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from test_paper_forward_leaderboard import _seed_synthetic_batch
from tools import paper_forward as pf, paper_forward_benchmark as benchmark
from tools import validation_milestones as vm

DAYS = vm.open_sessions_between(vm.BASE, "2027-08-01")[:140]


def fixture(root, count):
    ledger, cache = root / "synthetic.sqlite", root / "simulated-H00300.json"
    if ledger.exists() or cache.exists():
        raise FileExistsError("演示仅使用临时空目录")
    with closing(sqlite3.connect(ledger)) as db, db:
        # Only this disposable fixture permits mutation for broken-key/future perturbation tests.
        with patch.object(pf, "protect"):
            _seed_synthetic_batch(db, vm.BATCH, vm.BASE, DAYS[:count], list(pf.ALL_REGISTERED_RULES),
                                  pf.DEFAULT_CODES, lambda *_: (10_000, 10_000, 1))
        db.create_function("digest", 6, pf._recompute_plan_digest)
        db.execute("UPDATE forward_plans SET plan_digest=digest(signal_day,target_day,strategy_id,code,"
                   "signal_close,orders_json)")
    values = {d: 100 + i for i, d in enumerate([vm.BASE, *DAYS[:count]])}
    cache.write_text(json.dumps(dict(code="H00300", name=benchmark.NAME, source=benchmark.URL, closes=values)))
    return ledger, cache


class MilestoneTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ledger, self.cache = fixture(self.root, 61)
        self.out = self.root / "demo" / vm.BATCH

    def run_to(self, n):
        return vm.generate(self.ledger, self.cache, DAYS[n-1] if n else vm.BASE, self.root, demo=True)

    def test_schedule_and_baseline(self):
        self.assertEqual(self.run_to(0)["reports"], [])
        self.assertEqual(self.run_to(19)["reports"], [])
        self.assertEqual(vm.progress(23)["days_to_review"], 37)
        self.assertEqual(vm.progress(23)["days_to_report"], 17)
        self.assertEqual(vm.progress(60)["next_review_day"], 120)
        self.assertTrue(vm.progress(119)["observation_only"])
        self.assertFalse(vm.progress(120)["observation_only"])

    def test_catch_up_cutoff_and_retry(self):
        before = hashlib.sha256(self.ledger.read_bytes()).digest()
        first = self.run_to(20)["reports"][0]
        late = self.run_to(61)
        self.assertEqual([r["node"] for r in late["reports"]], [20, 40, 60])
        self.assertEqual(late["reports"][0], first)
        self.assertEqual(late["days_to_report"], 19)
        report = json.loads((self.out / late["reports"][1]["file"]).read_text(encoding="utf8"))
        self.assertEqual(report["period"]["base_day"], DAYS[19])
        self.assertEqual(report["period"]["rows"][0]["excess_pct"], -16.67)
        self.assertEqual(report["cumulative"]["rows"][0]["excess_pct"], -40)
        self.assertEqual(report["period"]["rows"][0]["trade_count"], 0)
        self.assertEqual(report["period"]["rows"][0]["max_drawdown_pct"], 0)
        with patch.object(vm, "atomic_write_text", side_effect=AssertionError("duplicate write")):
            self.assertEqual(late, self.run_to(61))
        self.assertEqual(hashlib.sha256(self.ledger.read_bytes()).digest(), before)
        data = json.loads(self.cache.read_text())
        data["closes"][DAYS[20]] = 222
        self.cache.write_text(json.dumps(data))
        revised = self.run_to(61)
        self.assertEqual(first, revised["reports"][0])
        self.assertNotEqual(late["reports"][1], revised["reports"][1])
        self.assertTrue((self.out / late["reports"][1]["file"]).exists())

    def test_missing_benchmark_and_repair(self):
        self.assertEqual(self.run_to(40)["pending_nodes"], [])
        original = self.cache.read_bytes()
        data = json.loads(original)
        del data["closes"][DAYS[23]]
        self.cache.write_text(json.dumps(data))
        blocked = self.run_to(61)
        self.assertEqual(blocked["common_days"], 61)
        self.assertEqual(blocked["pending_nodes"], [40, 60])
        self.assertEqual(blocked["first_missing_benchmark"], DAYS[23])
        self.cache.write_bytes(original)
        self.assertEqual(self.run_to(61)["pending_nodes"], [])

    def test_invalid_future_plan_then_gap(self):
        first = self.run_to(20)["reports"]
        with closing(sqlite3.connect(self.ledger)) as db, db:
            db.execute("UPDATE forward_plans SET rule_version=99 WHERE target_day=?", (DAYS[20],))
        blocked = self.run_to(61)
        self.assertEqual(blocked["common_days"], 20)
        self.assertTrue(blocked["blocked"])
        self.assertEqual(blocked["reports"], first)
        with closing(sqlite3.connect(self.ledger)) as db, db:
            db.execute("DELETE FROM forward_settlements WHERE target_day=? AND code='588170'", (DAYS[15],))
        self.assertEqual(self.run_to(61)["common_days"], 15)


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["--demo"]:
        with tempfile.TemporaryDirectory() as tmp:
            files = fixture(Path(tmp), 140)
            result = vm.generate(*files, DAYS[-1], Path("data/strategy-validation-local"), demo=True)
            print(vm._encode(result))
            if result["common_days"] != 140 or len(result["reports"]) != 7:
                raise SystemExit(1)
    else:
        unittest.main()
