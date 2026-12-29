"""Offline unit tests for `tools/check_validation_bundle.py`.

Strictly offline, zero cloud/SSH/QQ/personal data access.
All mutable fixtures live inside isolated TemporaryDirectory instances.
The existing local backup `data/paper-forward-backups/2026-12-24` is only read strictly read-only
and verified byte-identical before and after execution.
"""
from __future__ import annotations

import hashlib
import io
import json
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

from tools import check_strategy_validation_ui as sv_ui
from tools import check_validation_bundle as cvb
from tools import strategy_validation as sv
from tools.paper_forward_integrity import ensure_shanghai, open_sessions_between

OLD_BACKUP_20261224 = Path(__file__).resolve().parents[1] / "data" / "paper-forward-backups" / "2026-12-24"
SESSIONS = open_sessions_between(cvb.TARGET_BASELINE_DAY, "2027-06-01")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _dir_digests(folder: Path) -> dict[str, str]:
    return {
        p.name: _sha256(p)
        for p in sorted(folder.iterdir())
        if p.is_file()
    }


class CheckValidationBundleTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="gc_swarm_a_")
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def _make_bundle(self, name: str, **kwargs) -> tuple[Path, dict]:
        bdir = self.root / name
        meta = cvb.build_synthetic_snapshot_bundle(bdir, **kwargs)
        return bdir, meta

    def test_checked_snapshot_pins_all_three_inputs_and_requires_receipt(self) -> None:
        snap, _ = self._make_bundle("source", days=20)
        report = cvb.check_validation_bundle(snap, self.root / "first")
        self.assertTrue(report["ok"], report["issues"])
        receipt = cvb.snapshot_receipt(snap, report)
        self.assertEqual(receipt["sha256"], _dir_digests(snap))
        self.assertEqual(receipt["mode"], "simulated")
        snap = snap.rename(self.root / (cvb.CHECKED_PREFIX + "trial"))

        def check_rejected():
            result = cvb.check_validation_bundle(snap, self.root / "rejected")
            self.assertEqual(result["status"], "input_rejected")
            self.assertIn("invalid_snapshot_receipt", {i["code"] for i in result["issues"]})

        check_rejected()
        path = snap / cvb.RECEIPT_FILENAME
        for invalid in ("{", "[]", json.dumps(dict(receipt, batch_id="other"))):
            path.write_text(invalid, encoding="utf-8")
            check_rejected()
        path.write_text(json.dumps(receipt), encoding="utf-8")
        for name in cvb.SNAPSHOT_FILES:
            with self.subTest(name=name):
                item = snap / name
                original = item.read_bytes()
                item.write_bytes(original + b" ")
                check_rejected()
                with self.assertRaisesRegex(ValueError, "输入已改变"):
                    cvb.snapshot_receipt(snap, report)
                item.write_bytes(original)
        before = _dir_digests(snap)
        self.assertTrue(cvb.check_validation_bundle(snap, self.root / "second")["ok"])
        self.assertEqual(before, _dir_digests(snap))

    def test_receipt_cannot_upgrade_simulated_or_incomplete_snapshot(self) -> None:
        snap, _ = self._make_bundle("source", days=5)
        report = cvb.check_validation_bundle(snap, self.root / "first")
        for bad in (dict(report, ok=False), dict(report, status="partial_missing_benchmark"),
                    dict(report, summary=dict(report["summary"], benchmark_available=False))):
            with self.assertRaises(ValueError):
                cvb.snapshot_receipt(snap, bad)
        doc = cvb.snapshot_receipt(snap, report)
        doc["mode"] = "readonly_local"
        (snap / cvb.RECEIPT_FILENAME).write_text(json.dumps(doc), encoding="utf-8")
        result = cvb.check_validation_bundle(snap, self.root / "second")
        self.assertFalse(result["ok"])
        self.assertEqual(result["mode"], "simulated")
        self.assertIn("invalid_snapshot_receipt", {i["code"] for i in result["issues"]})

    def test_rejects_wal_journal_shm_and_wal_header(self) -> None:
        snap, _ = self._make_bundle("wal_snap", days=1)
        out = self.root / "wal_out"

        # 1. Sidecar files (-wal, -journal, -shm) must be rejected
        for suffix in ("-wal", "-journal", "-shm"):
            sidecar = Path(str(snap / cvb.LEDGER_FILENAME) + suffix)
            sidecar.write_bytes(b"sidecar")
            try:
                res = cvb.check_validation_bundle(snap, out / suffix.lstrip("-"))
                self.assertFalse(res["ok"])
                self.assertEqual(res["status"], "input_rejected")
                self.assertTrue(any(i["code"] == "non_standalone_sqlite" for i in res["issues"]))
            finally:
                sidecar.unlink()

        # 2. WAL mode database (header bytes [18:20] == 2) without sidecars must also be rejected
        wal_db_dir = self.root / "wal_header_snap"
        shutil.copytree(snap, wal_db_dir)
        db_file = wal_db_dir / cvb.LEDGER_FILENAME
        with closing(sqlite3.connect(db_file)) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.commit()
        for suffix in ("-wal", "-shm"):
            sc = Path(str(db_file) + suffix)
            if sc.exists():
                sc.unlink()
        res_wal_hdr = cvb.check_validation_bundle(wal_db_dir, out / "wal_hdr")
        self.assertFalse(res_wal_hdr["ok"])
        self.assertTrue(any(i["code"] == "non_standalone_sqlite" for i in res_wal_hdr["issues"]))

    def test_rejects_cross_directory_splicing_and_out_inside_input(self) -> None:
        snap, _ = self._make_bundle("good_snap", days=1)

        # 1. Output directory equal to or inside snapshot directory must raise ValueError and write nothing
        before = _dir_digests(snap)
        with self.assertRaises(ValueError):
            cvb.check_validation_bundle(snap, snap)
        with self.assertRaises(ValueError):
            cvb.check_validation_bundle(snap, snap / "nested_out")
        self.assertEqual(_dir_digests(snap), before)
        self.assertFalse((snap / "nested_out").exists())

        # 2. Missing ledger in snapshot_dir must NOT splice ledger from sibling directory
        partial = self.root / "partial_snap"
        partial.mkdir()
        shutil.copy2(snap / cvb.SITE_JSON_FILENAME, partial / cvb.SITE_JSON_FILENAME)
        shutil.copy2(snap / cvb.BENCHMARK_FILENAME, partial / cvb.BENCHMARK_FILENAME)
        res_partial = cvb.check_validation_bundle(partial, self.root / "out_partial")
        self.assertFalse(res_partial["ok"])
        self.assertTrue(any(i["code"] == "missing_ledger" for i in res_partial["issues"]))

        # 3. Symlink/resolved path pointing outside snapshot_dir must be rejected
        outside = self.root / "outside_dir" / cvb.LEDGER_FILENAME
        outside.parent.mkdir()
        shutil.copy2(snap / cvb.LEDGER_FILENAME, outside)
        orig_resolve = Path.resolve

        def fake_resolve(path_obj: Path, strict: bool = False) -> Path:
            if path_obj.name == cvb.LEDGER_FILENAME and path_obj.parent == snap.resolve():
                return outside
            return orig_resolve(path_obj, strict=strict)

        with patch.object(Path, "resolve", fake_resolve):
            res_cross = cvb.check_validation_bundle(snap, self.root / "out_cross")
        self.assertFalse(res_cross["ok"])
        self.assertTrue(any(i["code"] == "cross_directory_input" for i in res_cross["issues"]))

    def test_rejects_mode_marker_conflict_and_simulated_as_real(self) -> None:
        snap, _ = self._make_bundle("mode_snap", days=1)
        # Passing requested_mode="readonly_local" on simulated bundle must fail
        res_forced = cvb.check_validation_bundle(snap, self.root / "out_forced_real", requested_mode="readonly_local")
        self.assertFalse(res_forced["ok"])
        self.assertTrue(any(i["code"] == "simulated_marked_as_real" for i in res_forced["issues"]))

        # Conflicting site JSON mode="readonly_local" vs simulated ledger must fail
        site_p = snap / cvb.SITE_JSON_FILENAME
        doc = json.loads(site_p.read_text(encoding="utf-8"))
        doc["mode"] = "readonly_local"
        site_p.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
        res_conflict = cvb.check_validation_bundle(snap, self.root / "out_conflict")
        self.assertFalse(res_conflict["ok"])
        self.assertTrue(any(i["code"] == "mode_marker_conflict" for i in res_conflict["issues"]))

    def test_schedule_days_1_19_20_40_60_61_and_zero_report_never_claims_recompute_passed(self) -> None:
        expected = [
            (1, 0, True, False, 0),
            (19, 0, False, False, 0),
            (20, 1, False, True, 70),
            (40, 2, False, True, 140),
            (60, 3, False, True, 210),
            (61, 3, False, True, 210),
        ]
        for days, exp_reports, exp_first_day, exp_recomp_pass, exp_cmp_count in expected:
            with self.subTest(days=days):
                snap, _ = self._make_bundle(f"snap_d{days}", days=days, waiting_retries_on_day=1, waiting_retry_count=3)
                out = self.root / f"out_d{days}"
                res = cvb.check_validation_bundle(snap, out)
                self.assertTrue(res["ok"], res.get("issues"))
                self.assertEqual(res["summary"]["verified_common_days"], days)
                self.assertEqual(res["summary"]["report_count"], exp_reports)
                self.assertEqual(res["first_day_check"]["executed"], exp_first_day)
                self.assertEqual(res["recompute"]["return_recompute_passed"], exp_recomp_pass)
                self.assertEqual(res["recompute"]["comparisons"], exp_cmp_count)
                self.assertEqual(res["real_snapshot_status"], cvb.REAL_SNAPSHOT_PENDING)

                # Three sources must all report consistent cutoff & sample_days
                for src_key in ("site_leaderboard", "validation_progress", "independent_recompute"):
                    self.assertEqual(res["three_sources"][src_key]["sample_days"], days)
                    self.assertEqual(res["three_sources"][src_key]["cutoff_day"], SESSIONS[days - 1])

                md = (out / "check.md").read_text(encoding="utf-8")
                if exp_reports == 0:
                    self.assertEqual(res["recompute"]["status"], "not_due_zero_reports")
                    self.assertNotIn("收益复算已通过", md)
                    self.assertIn("零期报告", md)
                else:
                    self.assertEqual(res["recompute"]["status"], "passed")
                    self.assertIn("收益复算已通过", md)

                if exp_first_day:
                    self.assertTrue(res["first_day_check"]["ok"])
                    # Verify field reference is present without hardcoding 8 fills on synthetic day 1
                    self.assertEqual(res["first_day_check"]["field_reference"]["new_batch_fills"], 8)

    def test_waiting_retries_on_same_day_counted_once(self) -> None:
        # Reproduce 13 waiting rows on Day 1 (matching 2026-12-28 cloud run) before complete
        snap, _ = self._make_bundle("wait_snap", days=1, waiting_retries_on_day=1, waiting_retry_count=13)
        out = self.root / "wait_out"
        res = cvb.check_validation_bundle(snap, out)
        self.assertTrue(res["ok"], res.get("issues"))
        self.assertEqual(res["summary"]["verified_common_days"], 1)
        wsum = res["ledger_audit"]["waiting_retry_summary"]
        self.assertEqual(wsum["waiting_rows_total"], 13)
        self.assertEqual(wsum["days_with_waiting_then_complete"], [cvb.TARGET_FIRST_DAY])
        self.assertTrue(wsum["waiting_days_counted_once"])
        self.assertTrue(res["first_day_check"]["executed"])
        self.assertTrue(res["first_day_check"]["ok"])

    def test_catch_up_repeat_idempotency_and_day21_mutation_isolation(self) -> None:
        # Build one canonical 61-day synthetic history so Day 20 and Day 61 share identical Days 1..20!
        snap61, _ = self._make_bundle("snap61", days=61)
        snap20 = self.root / "snap20"
        shutil.copytree(snap61, snap20)
        cvb.write_synthetic_site_json(
            snap20 / cvb.LEDGER_FILENAME,
            snap20 / cvb.BENCHMARK_FILENAME,
            snap20 / cvb.SITE_JSON_FILENAME,
            eff_due=SESSIONS[19],
            include_benchmark=True,
        )

        # Step 1: Run at Day 20
        out = self.root / "catchup_out"
        res20 = cvb.check_validation_bundle(snap20, out, as_of_day=SESSIONS[19])
        self.assertTrue(res20["ok"], res20.get("issues"))
        m020_path = out / "validation" / "reports" / "m020.json"
        m020_before = json.loads(m020_path.read_text(encoding="utf-8"))

        # Step 2: Catch up directly to Day 61 using the same output directory
        snap61_digests = _dir_digests(snap61)
        res61 = cvb.check_validation_bundle(snap61, out)
        self.assertTrue(res61["ok"], res61.get("issues"))
        self.assertEqual(res61["summary"]["report_count"], 3)
        self.assertIn(20, res61["validation_run"]["skipped_reports"])
        self.assertEqual(res61["validation_run"]["written_reports"], [40, 60])
        m020_after_61 = json.loads(m020_path.read_text(encoding="utf-8"))
        self.assertEqual(m020_before["source_sha256"], m020_after_61["source_sha256"])
        self.assertEqual(m020_before["report_digest"], m020_after_61["report_digest"])

        # Step 3: Repeat run must skip all 3 reports and leave all inputs byte-identical
        res_repeat = cvb.check_validation_bundle(snap61, out)
        self.assertTrue(res_repeat["ok"], res_repeat.get("issues"))
        self.assertEqual(res_repeat["validation_run"]["written_reports"], [])
        self.assertEqual(res_repeat["validation_run"]["skipped_reports"], [20, 40, 60])
        self.assertEqual(_dir_digests(snap61), snap61_digests)

        # Step 4: Mutate Day 21 H00300 close (after Period 1 cutoff) -> Period 1 MUST NOT be polluted!
        bench_p = snap61 / cvb.BENCHMARK_FILENAME
        bdoc = json.loads(bench_p.read_text(encoding="utf-8"))
        bdoc["closes"][SESSIONS[20]] = round(float(bdoc["closes"][SESSIONS[20]]) * 1.15, 2)
        bench_p.write_text(json.dumps(bdoc, ensure_ascii=False, indent=2), encoding="utf-8")
        cvb.write_synthetic_site_json(
            snap61 / cvb.LEDGER_FILENAME,
            bench_p,
            snap61 / cvb.SITE_JSON_FILENAME,
            eff_due=SESSIONS[60],
            include_benchmark=True,
        )
        out_mut21 = self.root / "out_mut21"
        res_mut21 = cvb.check_validation_bundle(snap61, out_mut21)
        self.assertTrue(res_mut21["ok"], res_mut21.get("issues"))
        m020_mut21 = json.loads((out_mut21 / "validation" / "reports" / "m020.json").read_text(encoding="utf-8"))
        self.assertEqual(m020_mut21["source_sha256"], m020_before["source_sha256"])
        self.assertEqual(m020_mut21["report_digest"], m020_before["report_digest"])
        self.assertEqual(m020_mut21["period_window"], m020_before["period_window"])
        self.assertEqual(m020_mut21["cumulative_window"], m020_before["cumulative_window"])

    def test_missing_h00300_preserves_verified_days_and_recovers_on_restore(self) -> None:
        # 1. Entire H00300 file missing on a 20-day bundle
        snap_nobench, _ = self._make_bundle("nobench_d20", days=20, include_benchmark=False)
        out = self.root / "nobench_out"
        res_missing = cvb.check_validation_bundle(snap_nobench, out)
        self.assertFalse(res_missing["ok"])
        self.assertEqual(res_missing["status"], "partial_missing_benchmark")
        self.assertEqual(res_missing["summary"]["verified_common_days"], 20)
        self.assertFalse(res_missing["summary"]["benchmark_available"])
        self.assertEqual(res_missing["recompute"]["status"], "pending_benchmark")
        self.assertFalse(res_missing["recompute"]["return_recompute_passed"])
        md = (out / "check.md").read_text(encoding="utf-8")
        self.assertNotIn("收益复算已通过", md)
        self.assertIn("保留已核实日数", md)

        # 2. Restore full bundle (with H00300) and re-run against the SAME out dir -> recovers & passes!
        snap_restored, _ = self._make_bundle("restored_d20", days=20, include_benchmark=True)
        res_recovered = cvb.check_validation_bundle(snap_restored, out)
        self.assertTrue(res_recovered["ok"], res_recovered.get("issues"))
        self.assertEqual(res_recovered["status"], "passed")
        self.assertEqual(res_recovered["summary"]["verified_common_days"], 20)
        self.assertEqual(res_recovered["summary"]["report_count"], 1)
        self.assertTrue(res_recovered["recompute"]["return_recompute_passed"])
        self.assertEqual(res_recovered["recompute"]["comparisons"], 70)

        # 3. Partial H00300 gap (delete Day 23 inside 61-day bundle) preserves 61 verified days
        snap61, _ = self._make_bundle("gap_bench_61", days=61, include_benchmark=True)
        bench_p = snap61 / cvb.BENCHMARK_FILENAME
        bdoc = json.loads(bench_p.read_text(encoding="utf-8"))
        del bdoc["closes"][SESSIONS[22]]
        bench_p.write_text(json.dumps(bdoc, ensure_ascii=False, indent=2), encoding="utf-8")
        res_gap_bench = cvb.check_validation_bundle(snap61, self.root / "out_gap_bench")
        self.assertFalse(res_gap_bench["ok"])
        self.assertEqual(res_gap_bench["summary"]["verified_common_days"], 61)
        self.assertFalse(res_gap_bench["summary"]["benchmark_available"])
        self.assertEqual(res_gap_bench["recompute"]["status"], "pending_benchmark")

    def test_historical_gap_preserves_common_days_before_gap(self) -> None:
        snap, _ = self._make_bundle("hist_gap", days=30)
        gap_day = SESSIONS[25]  # 26th day -> days 1..25 should be preserved!
        with closing(sqlite3.connect(snap / cvb.LEDGER_FILENAME)) as db, db:
            db.execute(
                "DELETE FROM forward_settlements WHERE instr(settle_key, ?)=1 AND target_day=? AND code='588170'",
                (f"{cvb.TARGET_BATCH_ID}:", gap_day),
            )
        res = cvb.check_validation_bundle(snap, self.root / "out_hist_gap")
        self.assertFalse(res["ok"])
        self.assertEqual(res["summary"]["verified_common_days"], 25)
        self.assertEqual(res["summary"]["last_trusted_day"], SESSIONS[24])
        self.assertTrue(res["ledger_audit"]["has_gap"])

    def test_due_windows_require_exactly_five_unique_well_formed_rows(self) -> None:
        for days in (20, 60):
            snap, _ = self._make_bundle(f"windows_{days}", days=days)
            site = snap / cvb.SITE_JSON_FILENAME
            original = site.read_text(encoding="utf-8")
            key = f"{days}d"
            cases = [
                ("missing", lambda w: w.pop(key), "site_window_missing"),
                ("duplicate", lambda w: w[key]["rows"].append(w[key]["rows"][0]),
                 "site_strategy_duplicate"),
            ]
            if days == 60:
                cases.extend([
                    ("missing_20", lambda w: w.pop("20d"), "site_window_missing"),
                    ("no_id", lambda w: w[key]["rows"][0].pop("strategy_id"), "site_strategy_row_invalid"),
                    ("not_object", lambda w: w[key]["rows"].append(None), "site_strategy_row_invalid"),
                    ("not_list", lambda w: w[key].update(rows=None), "site_strategy_row_invalid"),
                    ("too_few", lambda w: w[key]["rows"].pop(), "site_strategy_set_mismatch"),
                    ("bad_benchmarks", lambda w: w[key].update(benchmarks=["invalid"]),
                     "site_benchmark_invalid"),
                    ("bad_benchmark", lambda w: w[key]["benchmarks"].update(csi300_tr="invalid"),
                     "site_benchmark_invalid"),
                ])
            for case, mutate, expected in cases:
                with self.subTest(days=days, case=case):
                    doc = json.loads(original)
                    board = doc["leaderboards"][cvb.TARGET_BATCH_ID]
                    mutate(board["windows"])
                    doc["leaderboard"] = board
                    site.write_text(json.dumps(doc), encoding="utf-8")
                    result = cvb.check_validation_bundle(snap, self.root / f"{days}_{case}")
                    self.assertFalse(result["ok"])
                    self.assertIn(expected, [i["code"] for i in result["issues"]])

    def test_tampering_site_batch_cutoff_return_report_and_future_snapshot_all_fail(self) -> None:
        base_snap, _ = self._make_bundle("tamper_base", days=20)
        base_site_text = (base_snap / cvb.SITE_JSON_FILENAME).read_text(encoding="utf-8")

        # 1. Tamper site batch_id
        snap1 = self.root / "tamper_batch"
        shutil.copytree(base_snap, snap1)
        doc1 = json.loads(base_site_text)
        doc1["leaderboard"]["batch_id"] = "cmp-wrong-batch"
        (snap1 / cvb.SITE_JSON_FILENAME).write_text(json.dumps(doc1, ensure_ascii=False), encoding="utf-8")
        r1 = cvb.check_validation_bundle(snap1, self.root / "out_t1")
        self.assertFalse(r1["ok"])
        self.assertTrue(any(i["code"] == "site_batch_mismatch" for i in r1["issues"]))

        # 2. Tamper site cutoff day
        snap2 = self.root / "tamper_cutoff"
        shutil.copytree(base_snap, snap2)
        doc2 = json.loads(base_site_text)
        doc2["latest_complete_day"] = SESSIONS[18]
        (snap2 / cvb.SITE_JSON_FILENAME).write_text(json.dumps(doc2, ensure_ascii=False), encoding="utf-8")
        r2 = cvb.check_validation_bundle(snap2, self.root / "out_t2")
        self.assertFalse(r2["ok"])
        self.assertTrue(any(i["code"] == "site_cutoff_mismatch" for i in r2["issues"]))

        # 3. Tamper one period's return in site JSON (20d window)
        snap3 = self.root / "tamper_site_ret"
        shutil.copytree(base_snap, snap3)
        doc3 = json.loads(base_site_text)
        orig_ret = doc3["leaderboards"][cvb.TARGET_BATCH_ID]["windows"]["20d"]["rows"][0]["return_pct"]
        tampered_ret = round(float(orig_ret) + 9.99, 2)
        doc3["leaderboards"][cvb.TARGET_BATCH_ID]["windows"]["20d"]["rows"][0]["return_pct"] = tampered_ret
        doc3["leaderboard"] = doc3["leaderboards"][cvb.TARGET_BATCH_ID]
        (snap3 / cvb.SITE_JSON_FILENAME).write_text(json.dumps(doc3, ensure_ascii=False), encoding="utf-8")
        r3 = cvb.check_validation_bundle(snap3, self.root / "out_t3")
        self.assertFalse(r3["ok"])
        self.assertTrue(any(i["code"] == "site_metric_mismatch" for i in r3["issues"]))

        # 4. Tamper one period's return in generated m020.json -> re-run must detect tamper & fail!
        out4 = self.root / "out_t4"
        r4_ok = cvb.check_validation_bundle(base_snap, out4)
        self.assertTrue(r4_ok["ok"])
        m020_p = out4 / "validation" / "reports" / "m020.json"
        m020_doc = json.loads(m020_p.read_text(encoding="utf-8"))
        m020_doc["period_window"]["strategies"][0]["net_return_pct"] = 99.99
        m020_p.write_text(json.dumps(m020_doc, ensure_ascii=False, indent=2), encoding="utf-8")
        r4_bad = cvb.check_validation_bundle(base_snap, out4)
        self.assertFalse(r4_bad["ok"])
        self.assertTrue(any(i["code"] == "tampered_existing_report" for i in r4_bad["issues"]))
        self.assertFalse(r4_bad["recompute"]["return_recompute_passed"])

        # 5. Bind a future market snapshot (Day 5) to past settlement (Day 1) -> must fail!
        snap5 = self.root / "tamper_future_snap"
        shutil.copytree(base_snap, snap5)
        with closing(sqlite3.connect(snap5 / cvb.LEDGER_FILENAME)) as db, db:
            db.execute(
                "UPDATE forward_reconciliations SET snapshot_id=? WHERE batch_id=? AND due_day=? AND status='complete'",
                (f"sim-snap-{SESSIONS[4]}", cvb.TARGET_BATCH_ID, SESSIONS[0]),
            )
        r5 = cvb.check_validation_bundle(snap5, self.root / "out_t5")
        self.assertFalse(r5["ok"])
        self.assertTrue(any(i["code"] == "future_market_snapshot_bound" for i in r5["issues"]))

    def test_snapshot_freshness_uses_snapshot_clock_not_live_online(self) -> None:
        snap, _ = self._make_bundle("fresh_snap", days=1)
        out = self.root / "fresh_out"
        # Pass a much later local execution time; freshness must still anchor to snapshot_time (2026-12-28T22:00:00+08:00)
        later_local = ensure_shanghai(datetime.fromisoformat("2027-02-15T10:00:00+08:00"))
        res = cvb.check_validation_bundle(snap, out, now=later_local)
        self.assertTrue(res["ok"], res.get("issues"))
        fresh = res["snapshot_freshness"]
        self.assertFalse(fresh["is_live_online_check"])
        self.assertEqual(fresh["snapshot_time"], "2026-12-28T22:00:00+08:00")
        self.assertEqual(fresh["evaluated_at_snapshot_time"], "2026-12-28T22:00:00+08:00")
        self.assertEqual(fresh["local_check_executed_at"], "2027-02-15T10:00:00+08:00")
        self.assertEqual(fresh["health_at_snapshot_time"]["status"], "green")

    def test_old_local_backup_20261224_recognized_and_untouched(self) -> None:
        if not OLD_BACKUP_20261224.is_dir():
            self.skipTest("本地旧备份 data/paper-forward-backups/2026-12-24 不存在")
        before = _dir_digests(OLD_BACKUP_20261224)
        out = self.root / "out_old_20261224"
        res = cvb.check_validation_bundle(OLD_BACKUP_20261224, out)
        after = _dir_digests(OLD_BACKUP_20261224)

        self.assertEqual(before, after, "旧备份原件绝对禁止被修改")
        self.assertFalse(res["ok"])
        self.assertEqual(res["status"], "legacy_snapshot_detected")
        self.assertEqual(res["mode"], "readonly_local")
        self.assertIn(cvb.REAL_SNAPSHOT_PENDING, res["real_snapshot_status"])
        self.assertTrue(any(i["code"] == "legacy_snapshot_detected" for i in res["issues"]))
        md = (out / "check.md").read_text(encoding="utf-8")
        self.assertIn("旧副本被识别", md)
        self.assertIn("2026-12-24", md)
        self.assertIn(cvb.REAL_SNAPSHOT_PENDING, md)

    def test_missing_real_snapshot_marks_pending_without_fallback_to_demo(self) -> None:
        out1 = self.root / "out_no_snap"
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with redirect_stdout(buf_out), redirect_stderr(buf_err):
            rc1 = cvb.main(["--out-dir", str(out1)])
        self.assertEqual(rc1, 2)
        payload1 = json.loads(buf_out.getvalue())
        self.assertFalse(payload1["ok"])
        self.assertEqual(payload1["status"], "pending_real_snapshot")
        self.assertEqual(payload1["real_snapshot_status"], cvb.REAL_SNAPSHOT_PENDING)
        self.assertEqual(payload1["mode"], "readonly_local")

        out2 = self.root / "out_nonexistent_snap"
        buf_out2 = io.StringIO()
        with redirect_stdout(buf_out2):
            rc2 = cvb.main(["--snapshot-dir", str(self.root / "does-not-exist"), "--out-dir", str(out2)])
        self.assertEqual(rc2, 2)
        payload2 = json.loads(buf_out2.getvalue())
        self.assertFalse(payload2["ok"])
        self.assertEqual(payload2["real_snapshot_status"], cvb.REAL_SNAPSHOT_PENDING)

    def test_cli_demo_mode_end_to_end(self) -> None:
        out = self.root / "cli_demo"
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cvb.main(["--demo", "--demo-days", "20", "--out-dir", str(out)])
        self.assertEqual(rc, 0)
        res = json.loads(buf.getvalue())
        self.assertTrue(res["ok"])
        self.assertEqual(res["mode"], "simulated")
        self.assertEqual(res["real_snapshot_status"], cvb.REAL_SNAPSHOT_PENDING)
        self.assertEqual(res["summary"]["verified_common_days"], 20)
        self.assertEqual(res["summary"]["report_count"], 1)
        self.assertTrue(res["summary"]["return_recompute_passed"])
        self.assertTrue((out / "check.json").is_file())
        self.assertTrue((out / "check.md").is_file())

    def test_site_stale_and_missing_existing_report_rejected(self) -> None:
        snap, _ = self._make_bundle("stale_and_miss", days=20)
        site_p = snap / cvb.SITE_JSON_FILENAME
        orig_site = site_p.read_text(encoding="utf-8")

        # 1. site stale=true must fail with site_stale
        doc_stale = json.loads(orig_site)
        doc_stale["stale"] = True
        site_p.write_text(json.dumps(doc_stale, ensure_ascii=False), encoding="utf-8")
        res_stale = cvb.check_validation_bundle(snap, self.root / "out_stale_true")
        self.assertFalse(res_stale["ok"])
        self.assertTrue(any(i["code"] == "site_stale" for i in res_stale["issues"]))

        # 2. site missing stale flag must fail with site_stale
        doc_nostale = json.loads(orig_site)
        doc_nostale.pop("stale", None)
        site_p.write_text(json.dumps(doc_nostale, ensure_ascii=False), encoding="utf-8")
        res_nostale = cvb.check_validation_bundle(snap, self.root / "out_stale_missing")
        self.assertFalse(res_nostale["ok"])
        self.assertTrue(any(i["code"] == "site_stale" for i in res_nostale["issues"]))

        # 3. Missing existing milestone report referenced by reports/index.json must fail (no silent hide)
        site_p.write_text(orig_site, encoding="utf-8")
        out_ok = self.root / "out_missing_rep"
        r_ok = cvb.check_validation_bundle(snap, out_ok)
        self.assertTrue(r_ok["ok"], r_ok.get("issues"))
        m020_json = out_ok / "validation" / "reports" / "m020.json"
        self.assertTrue(m020_json.is_file())
        m020_json.unlink()
        r_miss = cvb.check_validation_bundle(snap, out_ok)
        self.assertFalse(r_miss["ok"])
        self.assertTrue(any(i["code"] == "missing_existing_report" for i in r_miss["issues"]))
        self.assertFalse(r_miss["recompute"]["return_recompute_passed"])

    def test_ui_report_dir_precheck_negatives_and_readonly_server_mount(self) -> None:
        snap, _ = self._make_bundle("ui_pre_d20", days=20)
        out = self.root / "ui_pre_out"
        res = cvb.check_validation_bundle(snap, out)
        self.assertTrue(res["ok"], res.get("issues"))

        val_dir = out / "validation"
        site_p = snap / cvb.SITE_JSON_FILENAME
        before_val = _dir_digests(val_dir)
        before_site = _sha256(site_p)

        # Valid explicit report_dir + site_json passes precheck
        valid = sv_ui.validate_report_dir_inputs(val_dir, site_json_path=site_p)
        self.assertTrue(valid["ok"], valid.get("issues"))
        self.assertEqual(valid["verified_common_days"], 20)
        self.assertEqual(valid["report_ids"], ["m020"])
        self.assertFalse(valid["zero_reports"])

        # Synthetic site JSON includes slots so app.html natively renders leaderboard
        site_doc = json.loads(site_p.read_text(encoding="utf-8"))
        self.assertTrue(isinstance(site_doc.get("slots"), list) and len(site_doc["slots"]) > 0)
        self.assertIn("模拟", str(site_doc.get("backtest_separate_note") or ""))

        # Mount server directly against val_dir (strictly read-only) and test serving & 404 traversal guard
        server, base_url = sv_ui.start_server(
            "<html>ok</html>",
            {"payload": site_doc},
            mounts={"sv-target": val_dir},
        )
        try:
            with urlopen(f"{base_url}sv-target/progress.json") as resp:
                self.assertEqual(resp.status, 200)
                loaded_p = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(loaded_p["verified_common_days"], 20)
            with urlopen(f"{base_url}sv-target/reports/m020.json") as resp:
                self.assertEqual(resp.status, 200)
            with self.assertRaises(HTTPError) as ctx:
                urlopen(f"{base_url}sv-target/reports/m999.json")
            self.assertEqual(ctx.exception.code, 404)
        finally:
            server.shutdown()
            server.server_close()

        # Negative precheck cases on isolated copies
        cases = [
            ("wrong_label", "prog", lambda d: d.update(mode_label=sv.READONLY_LOCAL_LABEL), "mode_mismatch"),
            ("missing_strategy", "prog", lambda d: d["strategies"].pop(), "strategy_set_mismatch"),
            ("missing_site_strategy", "site", lambda d: d["leaderboard"]["windows"]["20d"]["rows"].pop(),
             "strategy_set_mismatch"),
            ("hidden_due", "prog", lambda d: d["milestones"].update(due_report_milestones=[]), "milestone_mismatch"),
            ("wrong_batch", "site", lambda d: d["leaderboard"].update(batch_id="cmp-wrong"), "wrong_batch"),
            ("missing_window", "site", lambda d: d["leaderboard"]["windows"].pop("20d"), "missing_window"),
            (
                "duplicate_id_site",
                "site",
                lambda d: d["leaderboard"]["windows"]["20d"]["rows"].append(dict(d["leaderboard"]["windows"]["20d"]["rows"][0])),
                "duplicate_strategy_id",
            ),
            (
                "duplicate_id_prog",
                "prog",
                lambda d: d["strategies"].append(dict(d["strategies"][0])),
                "duplicate_strategy_id",
            ),
            ("stale_flag", "prog", lambda d: d.update(stale=True), "stale_data"),
            (
                "stale_age_real",
                "prog",
                lambda d: d.update(
                    mode="readonly_local",
                    generated_at=(datetime.now(timezone(timedelta(hours=8))) - timedelta(hours=72)).isoformat(timespec="seconds"),
                ),
                "stale_data",
            ),
        ]
        for cname, target, mutator, exp_code in cases:
            with self.subTest(case=cname):
                c_val = self.root / f"neg_{cname}_val"
                shutil.copytree(val_dir, c_val)
                c_site = self.root / f"neg_{cname}_site.json"
                shutil.copy2(site_p, c_site)
                if target == "site":
                    s_obj = json.loads(c_site.read_text(encoding="utf-8"))
                    mutator(s_obj)
                    c_site.write_text(json.dumps(s_obj, ensure_ascii=False), encoding="utf-8")
                else:
                    p_file = c_val / "progress.json"
                    p_obj = json.loads(p_file.read_text(encoding="utf-8"))
                    mutator(p_obj)
                    p_file.write_text(json.dumps(p_obj, ensure_ascii=False), encoding="utf-8")
                chk = sv_ui.validate_report_dir_inputs(c_val, site_json_path=c_site)
                self.assertFalse(chk["ok"])
                self.assertIn(exp_code, [i["code"] for i in chk["issues"]])

        for label, file, mutate, code in (
            ("cross_batch", "m020.json", lambda d: d.update(batch_id="other"), "report_identity_mismatch"),
            ("wrong_metrics", "m020.json", lambda d: d.update(period_window={}), "report_digest_mismatch"),
            ("index_mode", "index.json", lambda d: d.update(mode="readonly_local"), "mode_mismatch"),
            ("index_duplicate", "index.json", lambda d: d["entries"].append(d["entries"][0]), "duplicate_report"),
        ):
            with self.subTest(label=label):
                clone = self.root / label
                shutil.copytree(val_dir, clone)
                target = clone / "reports" / file
                data = json.loads(target.read_text(encoding="utf-8"))
                mutate(data)
                target.write_text(json.dumps(data), encoding="utf-8")
                check = sv_ui.validate_report_dir_inputs(clone, site_json_path=site_p)
                self.assertFalse(check["ok"])
                self.assertIn(code, [i["code"] for i in check["issues"]])

        # Missing report file in isolated copy
        c_miss = self.root / "neg_missing_report_val"
        shutil.copytree(val_dir, c_miss)
        (c_miss / "reports" / "m020.json").unlink()
        chk_miss = sv_ui.validate_report_dir_inputs(c_miss, site_json_path=site_p)
        self.assertFalse(chk_miss["ok"])
        self.assertIn("missing_report", [i["code"] for i in chk_miss["issues"]])

        # Protected path & input-dir write guards
        with self.assertRaises(ValueError):
            sv_ui._assert_safe_input_path(sv_ui.ROOT / "data" / "personal" / "secret.json")
        with self.assertRaises(ValueError):
            sv_ui._assert_safe_output_path(val_dir / "shots", forbidden_roots=[val_dir])
        with self.assertRaises(ValueError):
            sv_ui._assert_safe_output_path(sv_ui.ROOT / "tools" / "shots")

        # Original inputs strictly untouched
        self.assertEqual(_dir_digests(val_dir), before_val)
        self.assertEqual(_sha256(site_p), before_site)

    def test_bundle_ui_check_wiring_and_ui_parser_compatibility(self) -> None:
        # 1. Parser defaults keep backward compatibility (no args -> default preview mode)
        default_args = sv_ui.build_parser().parse_args([])
        self.assertIsNone(default_args.report_dir)
        self.assertIsNone(default_args.shots_dir)

        explicit_args = sv_ui.build_parser().parse_args(
            ["--report-dir", "a/val", "--site-json", "a/pf.json", "--shots-dir", "a/shots", "--out-json", "a/ui.json"]
        )
        self.assertEqual(explicit_args.report_dir, Path("a/val"))
        self.assertEqual(explicit_args.site_json, Path("a/pf.json"))
        self.assertEqual(explicit_args.shots_dir, Path("a/shots"))
        self.assertEqual(explicit_args.out_json, Path("a/ui.json"))

        # 2. check_validation_bundle(..., ui_check=True) passes exact validation_dir & site_json to UI checker
        snap, _ = self._make_bundle("ui_wire_d1", days=1)
        out = self.root / "ui_wire_out"
        custom_shots = self.root / "ui_wire_shots"
        captured: dict[str, Path | None] = {}

        def fake_ui_check(report_dir, *, shots_dir, site_json_path=None, out_json_path=None, **kwargs):
            captured["report_dir"] = Path(report_dir)
            captured["shots_dir"] = Path(shots_dir)
            captured["site_json_path"] = Path(site_json_path) if site_json_path else None
            return {
                "ok": True,
                "mode": "simulated",
                "mode_label": "模拟验收",
                "viewports": ["360x800", "390x844"],
                "all_inputs_unchanged": True,
                "checks": [{"case": "mock", "status": "pass"}],
                "interactions": [{"action": "render_card", "ok": True}],
                "negative_checks": [{"case": "ui_stale_flag", "status": "pass"}],
                "screenshots": [{"name": "sv-card-1d-360.png", "repo": "mock"}],
                "screenshots_dir": str(shots_dir),
                "external_requests": [],
                "errors": [],
                "out_json_path": str(out_json_path) if out_json_path else "",
            }

        with patch.object(sv_ui, "run_report_dir_check", side_effect=fake_ui_check):
            res = cvb.check_validation_bundle(snap, out, ui_check=True, shots_dir=custom_shots)

        self.assertTrue(res["ok"], res.get("issues"))
        self.assertTrue(res["ui_check"]["executed"])
        self.assertEqual(captured["report_dir"], (out / "validation").resolve())
        self.assertEqual(captured["shots_dir"], custom_shots)
        self.assertEqual(captured["site_json_path"], (snap / cvb.SITE_JSON_FILENAME).resolve())
        md = (out / "check.md").read_text(encoding="utf-8")
        self.assertIn("手机预览与交互验收", md)


if __name__ == "__main__":
    unittest.main()
