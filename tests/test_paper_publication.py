"""Offline end-to-end checks for multi-batch status publication and independent inspection."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest import mock

from tools import paper_forward as pf


def _time(day: int, minute: int = 10) -> datetime:
    return datetime.fromisoformat(f"2026-12-{day:02d}T21:{minute:02d}:00+08:00")


class PublicationTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.ledger = root / "paper.sqlite"
        self.research = root / "research.sqlite"
        self.history = root / "history.sqlite"
        self.out = root / "state.json"
        self.site = root / "site.json"
        self.cmp_id = "cmp-test"
        protocol = pf.full_protocol_bundle()
        with closing(sqlite3.connect(self.research)) as db, db:
            db.execute("CREATE TABLE rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))")
            for sid, version, role, _ in pf.FROZEN_RULES:
                definition = {
                    "protocol_sha256": protocol["protocol_sha256"],
                    "source_sha256": protocol["definition"]["source_sha256"],
                    "role": role,
                }
                db.execute("INSERT INTO rules VALUES(?,?,?)", (sid, version, json.dumps(definition)))
        pf.freeze_extension_rules_to_research_db(self.research)
        days = pf.open_sessions_between("2026-09-01", "2026-12-28")
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("CREATE TABLE daily(symbol TEXT, day TEXT, close REAL)")
            db.executemany("INSERT INTO daily VALUES('H00300',?,?)", ((d, 1000 + i) for i, d in enumerate(days)))
        self.inputs = {
            "fetch": False, "history_db": self.history,
            "bars_override": {
                c: [pf.OhlcvBar(c, d, 1., 1.01, .99, 1., 2e6, 0., 5e9) for d in days]
                for c in pf.DEFAULT_CODES
            },
            "policy_ctx_override": pf.ASharePolicyContext(
                hard_policy_days=(), broad_sync_days=(), broad_computable_days=frozenset(days),
            ),
        }
        with redirect_stdout(io.StringIO()):
            pf.cmd_init(self.ledger, self.research, pf.DEFAULT_CODES, now=_time(24), **self.inputs)

    def _start_comparison(self) -> None:
        pf.cmd_init_comparison_batch(self.ledger, self.research, self.cmp_id, now=_time(24, 15), **self.inputs)

    def _run(self, day: int = 25) -> dict:
        pf.run_all_batches(self.ledger, self.research, now=_time(day), json_out=self.out, **self.inputs)
        return json.loads(self.out.read_text(encoding="utf-8"))

    def _inspect(self, **kwargs) -> pf.ReconciliationReport:
        return pf.cmd_watchdog(
            self.ledger, self.research, now=_time(25, 35), json_path=self.out,
            history_db=self.history, **kwargs,
        )

    def test_atomic_all_batches_export_and_reconcile_preserve_primary_card(self) -> None:
        self._start_comparison()
        with mock.patch.object(pf, "atomic_write_json", wraps=pf.atomic_write_json) as write:
            data = self._run()
        self.assertEqual(write.call_count, 1)
        self.assertEqual((data["state"], data["expected_count"], data["settled_count"]), ("complete", 40, 40))
        self.assertEqual(len(data["slots"]), 15)
        self.assertEqual(data["batch_reports"][data["primary_batch_id"]]["settled_count"], 15)
        self.assertEqual(data["batch_reports"][self.cmp_id]["settled_count"], 25)
        board = data["leaderboard"]
        self.assertEqual(board["batch_id"], self.cmp_id)
        self.assertEqual(board["latest_complete_day"], "2026-12-25")
        self.assertEqual(len(board["windows"]["since_start"]["rows"]), 5)
        self.assertFalse(board["frozen"])
        self.assertEqual(self._inspect().status, "complete")
        with mock.patch.object(pf, "build_market_snapshot") as fetch, redirect_stdout(io.StringIO()):
            rc = pf.main([
                "reconcile", "--ledger", str(self.ledger), "--research", str(self.research),
                "--history-db", str(self.history), "--now", _time(25, 30).isoformat(), "--json-out", str(self.out),
            ])
        self.assertEqual(rc, pf.EXIT_COMPLETE)
        fetch.assert_not_called()
        self.assertEqual(json.loads(self.out.read_text(encoding="utf-8"))["settled_count"], 40)

    def test_manual_reexport_cannot_turn_partial_or_stale_run_green(self) -> None:
        pf.run_daily_cycle(self.ledger, self.research, now=_time(25), do_plan=False, **self.inputs)
        partial = pf.export_status_json(self.ledger, self.research, pf.DEFAULT_CODES, now=_time(25))
        self.assertEqual((partial["state"], partial["next_plan_actual"]), ("waiting", 0))
        self._run()
        stale = pf.export_status_json(self.ledger, self.research, pf.DEFAULT_CODES, now=_time(28))
        self.assertEqual((stale["state"], stale["due_day"], stale["stale"]), ("waiting", "2026-12-28", True))

    def test_live_benchmark_is_separate_from_history_and_orders(self) -> None:
        self._start_comparison()
        first = self._run(24)
        self.assertEqual(len(first["leaderboard"]["participants"]), 5)
        self.assertEqual(first["batch_reports"][self.cmp_id]["next_plan_actual"], 25)
        self.assertEqual(first["leaderboard"]["common_days"], 0)
        cache = pf.benchmark.cache_path(self.ledger)
        history = self.history.read_bytes()
        with mock.patch.object(pf.benchmark, "fetch", return_value={"2026-12-24": 100., "2026-12-25": 99.}):
            pf.benchmark.refresh_for_ledger(self.ledger, "2026-12-25")
        data = self._run()
        actual = data["leaderboard"]["windows"]["since_start"]["benchmarks"]["csi300_tr"]
        self.assertEqual(actual["source"], pf.benchmark.SOURCE)
        self.assertAlmostEqual(actual["return_pct"], -1.)
        cache.write_text("broken", encoding="utf-8")
        blocked = self._run()
        self.assertTrue(blocked["leaderboard"]["frozen"])
        self.assertEqual(blocked["state"], "complete")
        self.assertEqual(blocked["settled_count"], 40)
        self.assertEqual(blocked["next_plan_actual"], 40)
        self.assertEqual(self.history.read_bytes(), history)

    def test_suspended_first_day_does_not_buy_the_proxy_or_charge_fees(self) -> None:
        day = "2026-12-25"
        self.inputs["suspended_by_day"] = {day: ["510300"]}
        self.inputs["bars_override"]["510300"] = [
            b for b in self.inputs["bars_override"]["510300"] if b.timestamp != day
        ]
        result = self._run()
        self.assertEqual(result["state"], "complete")
        proxy = result["leaderboard"]["windows"]["since_start"]["benchmarks"]["bh_510300"]
        self.assertTrue(proxy["available"])
        self.assertEqual((proxy["fees"], proxy["return_pct"]), (0, 0))

    def test_comparison_blocked_freezes_previous_board_and_does_not_poison_explicit_legacy(self) -> None:
        self._start_comparison()
        before = self._run()
        with closing(sqlite3.connect(self.ledger)) as db, db:
            pf._record_batch_event(db, self.cmp_id, "forward_break", "2026-12-28", "测试中断", {}, _time(28).isoformat())
        data = self._run(28)
        self.assertEqual((data["state"], data["integrity_state"], data["stale"]), ("blocked", "blocked", True))
        self.assertEqual(data["batch_reports"][self.cmp_id]["status"], "blocked")
        self.assertEqual(data["latest_complete_day"], "2026-12-25")
        self.assertEqual(data["slots"], before["slots"])
        self.assertEqual(data["last_complete_published_at"], before["published_at"])
        self.assertEqual(data["leaderboard"], data["leaderboards"][self.cmp_id])
        self.assertTrue(data["leaderboard"]["frozen"])
        for name, window in data["leaderboard"]["windows"].items():
            self.assertTrue(window["frozen"])
            self.assertEqual(window.get("rows"), before["leaderboard"]["windows"][name].get("rows"))
        report = pf.cmd_watchdog(self.ledger, self.research, now=_time(28, 35))
        self.assertEqual(report.status, "blocked")
        self.assertIn(self.cmp_id, report.issues[0]["message"])
        legacy = pf.export_status_json(
            self.ledger, self.research, pf.DEFAULT_CODES, batch_id=before["primary_batch_id"], now=_time(28),
        )
        self.assertEqual((legacy["state"], legacy["settled_count"]), ("complete", 15))
        self.assertEqual(pf.export_status_json(self.ledger, self.research, pf.DEFAULT_CODES, now=_time(28))["state"], "blocked")

    def test_watchdog_detects_unrun_second_batch_without_any_public_file_argument(self) -> None:
        self._start_comparison()
        pf.run_daily_cycle(self.ledger, self.research, now=_time(25), **self.inputs)
        report = pf.cmd_watchdog(self.ledger, self.research, now=_time(25, 35))
        self.assertEqual((report.status, report.expected_count, report.settled_count), ("waiting", 40, 15))
        self.assertEqual(len(report.missing_keys), 25)
        self.assertTrue(all(k.startswith(self.cmp_id) for k in report.missing_keys))

    def test_watchdog_checks_actual_public_file_and_confirms_repair_before_recovery(self) -> None:
        self._start_comparison()
        data = self._run()
        data["latest_complete_day"] = "2026-12-24"
        pf.atomic_write_json(self.site, data)
        report = self._inspect(published_json=self.site)
        self.assertEqual(report.status, "waiting")
        self.assertIn("published_json_stale", [i["code"] for i in report.issues])
        self.assertEqual(json.loads(self.site.read_text(encoding="utf-8")), data)
        staged = json.loads(self.out.read_text(encoding="utf-8"))
        self.assertTrue(staged["stale"])
        self.assertEqual(staged["latest_complete_day"], "2026-12-25")
        self.assertEqual(self._inspect(published_json=self.site).status, "waiting")
        self.site.write_bytes(self.out.read_bytes())
        self.assertEqual(self._inspect(published_json=self.site).status, "complete")
        repaired = json.loads(self.out.read_text(encoding="utf-8"))
        self.assertFalse(repaired["stale"])
        self.assertFalse(repaired["leaderboard"]["frozen"])
        self.site.write_bytes(self.out.read_bytes())
        with mock.patch.object(pf, "atomic_write_json") as write:
            self.assertEqual(self._inspect(published_json=self.site).status, "complete")
            write.assert_not_called()
        repaired["leaderboard"] = repaired["leaderboards"][repaired["primary_batch_id"]]
        pf.atomic_write_json(self.site, repaired)
        self.assertEqual(self._inspect(published_json=self.site).issues[0]["code"], "published_json_stale")

    def test_single_batch_corrupt_and_lagging_publication(self) -> None:
        data = self._run()
        self.assertEqual((data["expected_count"], data["settled_count"]), (15, 15))
        self.assertEqual(self._inspect().status, "complete")
        data["latest_complete_day"] = "2026-12-24"
        pf.atomic_write_json(self.out, data)
        self.assertEqual(self._inspect().issues[0]["code"], "published_json_stale")
        self.out.write_text("[]", encoding="utf-8")
        self.assertEqual(self._inspect().issues[0]["code"], "json_corrupt")

    def test_failed_shared_snapshot_is_not_retried_per_batch_or_required_for_rerun(self) -> None:
        self._start_comparison()
        with mock.patch.object(pf, "build_market_snapshot", side_effect=RuntimeError("offline")) as fetch:
            data = self._run()
            self.assertEqual(fetch.call_count, 1)
        self.assertEqual(data["state"], "waiting")
        self.assertTrue(data["leaderboard"]["frozen"])
        self.assertTrue(all(r["status"] == "waiting" for r in data["batch_reports"].values()))
        self.assertEqual(self._run()["state"], "complete")
        with mock.patch.object(pf, "build_market_snapshot", side_effect=RuntimeError("offline")) as fetch:
            self.assertEqual(self._run()["state"], "complete")
            self.assertLessEqual(fetch.call_count, 1)


if __name__ == "__main__":
    unittest.main()
