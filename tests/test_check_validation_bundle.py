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

    def _make_real_like_bundle(self, name: str, *, days: int = 4) -> tuple[Path, dict]:
        """Build an isolated, offline real-like (readonly_local) fixture with zero cloud/personal data."""
        from tools import paper_forward as pf
        from tools import paper_forward_benchmark as pfb
        from tools.paper_forward_strategies import extension_protocol_bundle

        bdir, meta = self._make_bundle(name, days=days, waiting_retries_on_day=None)
        ledger_p = bdir / cvb.LEDGER_FILENAME
        site_p = bdir / cvb.SITE_JSON_FILENAME
        bench_p = bdir / cvb.BENCHMARK_FILENAME

        core_proto = str(pf.full_protocol_bundle()["protocol_sha256"])
        ext_proto = str(extension_protocol_bundle()["protocol_sha256"])
        proto_by_sid = {
            "Q001_TREND_CAP_SHIELD": core_proto,
            "Q002_TREND_CAP_HUNTER_SHADOW": core_proto,
            "Q003_NAIVE_MA40_CAP": core_proto,
            "Q004_LEFT_D_BATCH": ext_proto,
            "Q005_MOMENTUM_ROTATION": ext_proto,
        }

        with closing(sqlite3.connect(ledger_p)) as db, db:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("UPDATE forward_runs SET note='readonly_local_fixture'")
            db.execute(
                "UPDATE forward_market_snapshots SET source_summary='local_fixture', metadata_json='{}'"
            )
            for bid, rules_j in db.execute("SELECT batch_id, rules_json FROM forward_batches").fetchall():
                rules = json.loads(str(rules_j or "[]"))
                if bid == cvb.TARGET_BATCH_ID:
                    for r in rules:
                        sid = str(r.get("strategy_id") or "")
                        if sid in proto_by_sid:
                            r["protocol_sha256"] = proto_by_sid[sid]
                db.execute(
                    "UPDATE forward_batches SET rules_json=? WHERE batch_id=?",
                    (json.dumps(rules, ensure_ascii=False), bid),
                )
            for sid, psha in proto_by_sid.items():
                db.execute(
                    "UPDATE forward_plans SET protocol_sha256=? WHERE instr(plan_key, ?)=1 AND strategy_id=?",
                    (psha, f"{cvb.TARGET_BATCH_ID}:", sid),
                )
                db.execute(
                    "UPDATE forward_settlements SET protocol_sha256=? WHERE instr(settle_key, ?)=1 AND strategy_id=?",
                    (psha, f"{cvb.TARGET_BATCH_ID}:", sid),
                )

        bench_doc = json.loads(bench_p.read_text(encoding="utf-8"))
        bench_doc["source"] = pfb.URL
        bench_doc.pop("mode", None)
        bench_p.write_text(json.dumps(bench_doc, ensure_ascii=False, indent=2), encoding="utf-8")

        # Regenerate site JSON after protocol updates, then mark as readonly_local
        cvb.write_synthetic_site_json(ledger_p, bench_p, site_p, eff_due=meta["due_day"], include_benchmark=True)
        site_doc = json.loads(site_p.read_text(encoding="utf-8"))
        site_doc["mode"] = "readonly_local"
        site_doc["protocol_sha256"] = core_proto
        site_p.write_text(json.dumps(site_doc, ensure_ascii=False, indent=2), encoding="utf-8")
        return bdir, meta

    def test_real_snapshot_deadline_stale_holiday_intraday_and_future_clock(self) -> None:
        # 4 trading days: 2026-12-28 .. 2026-12-31 (just before 2027-01-01..2027-01-03 New Year holiday)
        snap, _ = self._make_real_like_bundle("real_d4", days=4)
        before = _dir_digests(snap)

        # 1. Exact evening pass after settlement (2026-12-31 22:02 CST)
        r_ok = cvb.check_validation_bundle(
            snap,
            self.root / "out_ok_evening",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2026-12-31T22:02:00+08:00")),
        )
        self.assertTrue(r_ok["ok"], r_ok.get("issues"))
        self.assertEqual(r_ok["mode"], "readonly_local")
        self.assertEqual(r_ok["snapshot_freshness"]["deadline_check"]["missed_trading_days_count"], 0)
        self.assertTrue(r_ok["snapshot_freshness"]["deadline_check"]["enforced"])

        # 2. Holiday (2027-01-01) and weekend (2027-01-03) MUST NOT false-alarm as stale
        for label, ts, exp_type in (
            ("new_year_holiday", "2027-01-01T12:00:00+08:00", "holiday"),
            ("new_year_weekend", "2027-01-03T18:00:00+08:00", "weekend"),
        ):
            with self.subTest(case=label):
                r_hol = cvb.check_validation_bundle(
                    snap,
                    self.root / f"out_{label}",
                    requested_mode="readonly_local",
                    now=ensure_shanghai(datetime.fromisoformat(ts)),
                )
                self.assertTrue(r_hol["ok"], r_hol.get("issues"))
                dchk = r_hol["snapshot_freshness"]["deadline_check"]
                self.assertEqual(dchk["calendar_day_type"], exp_type)
                self.assertTrue(dchk["grace_applied"])
                self.assertEqual(dchk["missed_trading_days_count"], 0)

        # 3. First trading day after holiday (2027-01-04): intraday & evening-window grace MUST NOT false-alarm
        for label, ts, exp_win in (
            ("intraday_morning", "2027-01-04T10:30:00+08:00", "intraday_before_evening_window"),
            ("pre_evening_2059", "2027-01-04T20:59:00+08:00", "intraday_before_evening_window"),
            ("in_evening_2215", "2027-01-04T22:15:00+08:00", "in_evening_settlement_window"),
        ):
            with self.subTest(case=label):
                r_gr = cvb.check_validation_bundle(
                    snap,
                    self.root / f"out_{label}",
                    requested_mode="readonly_local",
                    now=ensure_shanghai(datetime.fromisoformat(ts)),
                )
                self.assertTrue(r_gr["ok"], r_gr.get("issues"))
                dchk = r_gr["snapshot_freshness"]["deadline_check"]
                self.assertEqual(dchk["grace_window"], exp_win)
                self.assertEqual(dchk["missed_trading_days_count"], 0)

        # 4. After 23:15 evening window on 2027-01-04 (23:20 CST) -> MUST FAIL stale_trade_day_gap!
        r_stale_1 = cvb.check_validation_bundle(
            snap,
            self.root / "out_stale_1d",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2027-01-04T23:20:00+08:00")),
        )
        self.assertFalse(r_stale_1["ok"])
        self.assertIn("stale_trade_day_gap", {i["code"] for i in r_stale_1["issues"]})
        self.assertEqual(r_stale_1["snapshot_freshness"]["deadline_check"]["missed_trading_days"], ["2027-01-04"])

        # 5. Multi-day stale gap on 2027-01-07 intraday -> 2 missed trading days (01-04, 01-05, 01-06)
        r_stale_multi = cvb.check_validation_bundle(
            snap,
            self.root / "out_stale_multi",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2027-01-07T14:00:00+08:00")),
        )
        self.assertFalse(r_stale_multi["ok"])
        self.assertIn("stale_trade_day_gap", {i["code"] for i in r_stale_multi["issues"]})
        self.assertEqual(
            r_stale_multi["snapshot_freshness"]["deadline_check"]["missed_trading_days"],
            ["2027-01-04", "2027-01-05", "2027-01-06"],
        )

        # 6. Future snapshot clock: checking on 2026-12-30 or 2026-12-31 10:30 (before 15:00 close) or 21:45 (published 22:00)
        for label, ts in (
            ("future_day", "2026-12-30T22:00:00+08:00"),
            ("before_market_close", "2026-12-31T10:30:00+08:00"),
            ("future_published_at", "2026-12-31T21:45:00+08:00"),
        ):
            with self.subTest(case=label):
                r_fut = cvb.check_validation_bundle(
                    snap,
                    self.root / f"out_{label}",
                    requested_mode="readonly_local",
                    now=ensure_shanghai(datetime.fromisoformat(ts)),
                )
                self.assertFalse(r_fut["ok"])
                self.assertIn("future_snapshot_clock", {i["code"] for i in r_fut["issues"]})

        # 7. Uncovered calendar year (2028) -> MUST FAIL calendar_unavailable
        r_cal = cvb.check_validation_bundle(
            snap,
            self.root / "out_cal_2028",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2028-01-05T12:00:00+08:00")),
        )
        self.assertFalse(r_cal["ok"])
        self.assertIn("calendar_unavailable", {i["code"] for i in r_cal["issues"]})

        # Original real-like snapshot files strictly untouched
        self.assertEqual(_dir_digests(snap), before)

    def test_site_before_settle_and_invalid_snapshot_clock_rejected(self) -> None:
        base, _ = self._make_real_like_bundle("before_settle_base", days=2)
        base_site = (base / cvb.SITE_JSON_FILENAME).read_text(encoding="utf-8")
        check_t = ensure_shanghai(datetime.fromisoformat("2026-12-29T22:02:00+08:00"))

        for cname, pub_val, exp_code in (
            ("prior_day_ts", "2026-12-28T22:00:00+08:00", "site_before_settle"),
            ("intraday_ts", "2026-12-29T14:30:00+08:00", "site_before_settle"),
            ("before_ledger_check", "2026-12-29T20:00:00+08:00", "site_before_settle"),
            ("missing_ts", "", "invalid_snapshot_clock"),
        ):
            with self.subTest(case=cname):
                snap = self.root / f"bs_{cname}"
                shutil.copytree(base, snap)
                doc = json.loads(base_site)
                doc["published_at"] = pub_val
                doc["generated_at"] = pub_val
                doc["last_complete_published_at"] = pub_val
                (snap / cvb.SITE_JSON_FILENAME).write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
                res = cvb.check_validation_bundle(
                    snap,
                    self.root / f"out_bs_{cname}",
                    requested_mode="readonly_local",
                    now=check_t,
                )
                self.assertFalse(res["ok"])
                self.assertIn(exp_code, {i["code"] for i in res["issues"]})

    def test_cross_day_splice_legacy_masquerade_and_strict_dir_extra_files_rejected(self) -> None:
        # 1. Cross-day splice: 4-day ledger paired with Day-2 paper-forward.json (no explicit --as-of-day)
        snap4, _ = self._make_real_like_bundle("splice_d4", days=4)
        snap2, _ = self._make_real_like_bundle("splice_d2", days=2)
        spliced = self.root / "spliced_bundle"
        shutil.copytree(snap4, spliced)
        shutil.copy2(snap2 / cvb.SITE_JSON_FILENAME, spliced / cvb.SITE_JSON_FILENAME)
        r_splice = cvb.check_validation_bundle(
            spliced,
            self.root / "out_splice",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2026-12-31T22:02:00+08:00")),
        )
        self.assertFalse(r_splice["ok"])
        self.assertIn("cross_day_snapshot_splice", {i["code"] for i in r_splice["issues"]})

        # 2. Legacy track masquerading as target 5-strategy batch
        masq = self.root / "legacy_masq"
        shutil.copytree(snap2, masq)
        legacy_rules = [
            {
                "strategy_id": sid,
                "rule_version": ver,
                "role": role,
                "label": lbl,
                "protocol_sha256": "legacy-proto",
                "start_day": cvb.TARGET_FIRST_DAY,
            }
            for sid, ver, role, lbl in sv.LEGACY_EXPECTED_RULES
        ]
        with closing(sqlite3.connect(masq / cvb.LEDGER_FILENAME)) as db, db:
            db.execute(
                "UPDATE forward_batches SET rules_json=? WHERE batch_id=?",
                (json.dumps(legacy_rules, ensure_ascii=False), cvb.TARGET_BATCH_ID),
            )
        r_masq = cvb.check_validation_bundle(
            masq,
            self.root / "out_masq",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2026-12-29T22:02:00+08:00")),
        )
        self.assertFalse(r_masq["ok"])
        self.assertIn("legacy_masquerade_as_new_batch", {i["code"] for i in r_masq["issues"]})

        # 3. Strict pf-checked-* directory rejects extra stray files & tampered receipt as_of_day
        check_t = ensure_shanghai(datetime.fromisoformat("2026-12-31T22:02:00+08:00"))
        r_pass = cvb.check_validation_bundle(snap4, self.root / "out_strict_pass", requested_mode="readonly_local", now=check_t)
        self.assertTrue(r_pass["ok"], r_pass.get("issues"))
        receipt = cvb.snapshot_receipt(snap4, r_pass)
        self.assertEqual(receipt["as_of_day"], "2026-12-31")
        self.assertEqual(receipt["last_trusted_day"], "2026-12-31")

        strict_dir = self.root / (cvb.CHECKED_PREFIX + "real4")
        shutil.copytree(snap4, strict_dir)
        (strict_dir / cvb.RECEIPT_FILENAME).write_text(json.dumps(receipt, ensure_ascii=False), encoding="utf-8")

        # Valid strict dir passes
        r_strict_ok = cvb.check_validation_bundle(
            strict_dir, self.root / "out_strict_ok", requested_mode="readonly_local", now=check_t
        )
        self.assertTrue(r_strict_ok["ok"], r_strict_ok.get("issues"))

        # Extra stray file in pf-checked-* must be rejected
        stray = strict_dir / "paper_forward.log"
        stray.write_text("stray log", encoding="utf-8")
        try:
            r_stray = cvb.check_validation_bundle(
                strict_dir, self.root / "out_strict_stray", requested_mode="readonly_local", now=check_t
            )
            self.assertFalse(r_stray["ok"])
            self.assertIn("invalid_snapshot_receipt", {i["code"] for i in r_stray["issues"]})
        finally:
            stray.unlink()

        # Receipt with mismatched as_of_day must be rejected
        bad_receipt = dict(receipt, as_of_day="2026-12-29")
        (strict_dir / cvb.RECEIPT_FILENAME).write_text(json.dumps(bad_receipt, ensure_ascii=False), encoding="utf-8")
        r_bad_rec = cvb.check_validation_bundle(
            strict_dir, self.root / "out_strict_bad_rec", requested_mode="readonly_local", now=check_t
        )
        self.assertFalse(r_bad_rec["ok"])
        self.assertIn("invalid_snapshot_receipt", {i["code"] for i in r_bad_rec["issues"]})

    def test_cli_check_time_and_enforce_freshness_flags(self) -> None:
        snap, _ = self._make_bundle("cli_fresh_d2", days=2)
        out = self.root / "out_cli_stale"
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cvb.main(
                [
                    "--snapshot-dir",
                    str(snap),
                    "--out-dir",
                    str(out),
                    "--check-time",
                    "2027-01-05T23:30:00+08:00",
                    "--enforce-freshness",
                ]
            )
        self.assertEqual(rc, 2)
        payload = json.loads(buf.getvalue())
        self.assertFalse(payload["ok"])
        report = json.loads((out / "check.json").read_text(encoding="utf-8"))
        self.assertIn("stale_trade_day_gap", {i["code"] for i in report["issues"]})
        md = (out / "check.md").read_text(encoding="utf-8")
        self.assertIn("截止日防过期核验", md)

    def test_deadline_freshness_spring_festival_non_trading_cutoff_and_benchmark_clock(self) -> None:
        # 1. Spring Festival 9-day holiday (2027-02-05..2027-02-13 closed): 2027-02-04 snapshot must NOT false-alarm
        sf_summary, sf_issues = cvb._evaluate_snapshot_deadline_freshness(
            check_dt=ensure_shanghai(datetime.fromisoformat("2027-02-13T16:00:00+08:00")),
            eff_as_of="2027-02-04",
            last_trusted_day="2027-02-04",
            raw_site_published_at="2027-02-04T22:00:00+08:00",
            ledger_checked_at="2027-02-04T21:58:00+08:00",
            bench_updated_at="2027-02-04T21:15:00+08:00",
            bench_has_cutoff=True,
            enforce_freshness=True,
        )
        self.assertEqual(sf_issues, [])
        self.assertEqual(sf_summary["status"], "ok")
        self.assertEqual(sf_summary["expected_settled_day"], "2027-02-04")
        self.assertEqual(sf_summary["missed_trading_days_count"], 0)
        self.assertTrue(sf_summary["grace_applied"])

        # 2. Cutoff on official holiday (2027-01-01) -> non_trading_day_cutoff
        hol_summary, hol_issues = cvb._evaluate_snapshot_deadline_freshness(
            check_dt=ensure_shanghai(datetime.fromisoformat("2027-01-02T12:00:00+08:00")),
            eff_as_of="2027-01-01",
            last_trusted_day="2027-01-01",
            raw_site_published_at="2027-01-01T22:00:00+08:00",
            ledger_checked_at="2027-01-01T21:58:00+08:00",
            bench_updated_at="2027-01-01T21:15:00+08:00",
            bench_has_cutoff=True,
            enforce_freshness=True,
        )
        self.assertIn("non_trading_day_cutoff", {i["code"] for i in hol_issues})
        self.assertEqual(hol_summary["status"], "failed")

        # 3. H00300 updated before 15:00 close -> benchmark_before_settle
        bm_summary, bm_issues = cvb._evaluate_snapshot_deadline_freshness(
            check_dt=ensure_shanghai(datetime.fromisoformat("2026-12-31T22:05:00+08:00")),
            eff_as_of="2026-12-31",
            last_trusted_day="2026-12-31",
            raw_site_published_at="2026-12-31T22:00:00+08:00",
            ledger_checked_at="2026-12-31T21:58:00+08:00",
            bench_updated_at="2026-12-31T14:20:00+08:00",
            bench_has_cutoff=True,
            enforce_freshness=True,
        )
        self.assertIn("benchmark_before_settle", {i["code"] for i in bm_issues})
        self.assertEqual(bm_summary["status"], "failed")

    def test_reconciliation_integrity_blocks_short_slots_missing_day_conflict_and_health_lagging(self) -> None:
        base, _ = self._make_real_like_bundle("rec_int_base", days=2)
        check_now = ensure_shanghai(datetime.fromisoformat("2026-12-30T09:15:00+08:00"))

        # Positive control passes
        ctrl = cvb.check_validation_bundle(
            base, self.root / "out_rec_ctrl", requested_mode="readonly_local", now=check_now
        )
        self.assertTrue(ctrl["ok"], ctrl.get("issues"))
        self.assertEqual(ctrl["summary"]["verified_common_days"], 2)

        def run_mutated(tag: str, mutator):
            snap = self.root / f"rec_{tag}"
            shutil.copytree(base, snap)
            with closing(sqlite3.connect(snap / cvb.LEDGER_FILENAME)) as db, db:
                mutator(db)
            return cvb.check_validation_bundle(
                snap, self.root / f"out_rec_{tag}", requested_mode="readonly_local", now=check_now
            )

        # 1. Day 2 complete reconciliation recorded as 24/25 -> blocked + PF_BATCH_LAGGING
        r_24_d2 = run_mutated(
            "24_d2",
            lambda db: db.execute(
                "UPDATE forward_reconciliations SET settled_count=24 WHERE batch_id=? AND due_day='2026-12-29' AND status='complete'",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_24_d2["ok"])
        codes_24_d2 = {i["code"] for i in r_24_d2["issues"]}
        self.assertIn("reconciliation_slot_count_mismatch", codes_24_d2)
        self.assertIn("paper_forward_health_unhealthy", codes_24_d2)
        self.assertEqual(
            r_24_d2["snapshot_freshness"]["health_at_snapshot_time"]["error_code"],
            "PF_BATCH_LAGGING",
        )

        # 2. Day 1 complete reconciliation recorded as 24/25 (even when Day 2 is 25/25) -> blocked
        r_24_d1 = run_mutated(
            "24_d1",
            lambda db: db.execute(
                "UPDATE forward_reconciliations SET settled_count=24 WHERE batch_id=? AND due_day='2026-12-28' AND status='complete'",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_24_d1["ok"])
        self.assertIn("reconciliation_slot_count_mismatch", {i["code"] for i in r_24_d1["issues"]})

        # 3. Missing Day 2 reconciliation row -> blocked + PF_BATCH_LAGGING
        r_del_d2 = run_mutated(
            "del_d2",
            lambda db: db.execute(
                "DELETE FROM forward_reconciliations WHERE batch_id=? AND due_day='2026-12-29'",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_del_d2["ok"])
        codes_del_d2 = {i["code"] for i in r_del_d2["issues"]}
        self.assertIn("missing_reconciliation_record", codes_del_d2)
        self.assertIn("paper_forward_health_unhealthy", codes_del_d2)

        # 4. Missing Day 1 reconciliation row in 2-day bundle -> blocked
        r_del_d1 = run_mutated(
            "del_d1",
            lambda db: db.execute(
                "DELETE FROM forward_reconciliations WHERE batch_id=? AND due_day='2026-12-28'",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_del_d1["ok"])
        self.assertIn("missing_reconciliation_record", {i["code"] for i in r_del_d1["issues"]})

        # 5. Conflicting waiting row appended after complete on Day 2 -> blocked
        r_conflict = run_mutated(
            "conflict_wait_after_complete",
            lambda db: db.execute(
                """INSERT INTO forward_reconciliations VALUES(
                    'rec-conflict-d2','2026-12-29T21:30:00+08:00',?,'2026-12-29','waiting',75,
                    25,0,0,25,0,'2026-12-28','sim-snap-2026-12-29','[]','',1
                )""",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_conflict["ok"])
        self.assertIn("reconciliation_conflict", {i["code"] for i in r_conflict["issues"]})

        # 6. Complete row without snapshot_id credential -> blocked
        r_nosnap = run_mutated(
            "no_snapshot_cred",
            lambda db: db.execute(
                "UPDATE forward_reconciliations SET snapshot_id='' WHERE batch_id=? AND due_day='2026-12-29'",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_nosnap["ok"])
        self.assertIn("missing_market_snapshot", {i["code"] for i in r_nosnap["issues"]})

        # 7. Fill count mismatch in reconciliation -> blocked
        r_fills = run_mutated(
            "fill_mismatch",
            lambda db: db.execute(
                "UPDATE forward_reconciliations SET trade_fill_count=trade_fill_count+3 WHERE batch_id=? AND due_day='2026-12-29'",
                (cvb.TARGET_BATCH_ID,),
            ),
        )
        self.assertFalse(r_fills["ok"])
        self.assertIn("reconciliation_fill_count_mismatch", {i["code"] for i in r_fills["issues"]})

        # 8. Legacy batch lagging triggers PF_BATCH_LAGGING -> blocked
        r_leg_lag = run_mutated(
            "legacy_lag",
            lambda db: db.execute(
                "DELETE FROM forward_reconciliations WHERE batch_id='pf-legacy-sim' AND due_day='2026-12-29'"
            ),
        )
        self.assertFalse(r_leg_lag["ok"])
        self.assertIn("paper_forward_health_unhealthy", {i["code"] for i in r_leg_lag["issues"]})
        self.assertEqual(
            r_leg_lag["snapshot_freshness"]["health_at_snapshot_time"]["error_code"],
            "PF_BATCH_LAGGING",
        )

    def test_next_plan_snapshot_chain_and_simulated_marker_variants_rejected(self) -> None:
        base, _ = self._make_real_like_bundle("r7_chain_base", days=2)
        check_now = ensure_shanghai(datetime.fromisoformat("2026-12-30T09:15:00+08:00"))
        prefix = f"{cvb.TARGET_BATCH_ID}:"

        def run_mutated(tag: str, mutator, site_mutator=None):
            snap = self.root / f"r7_{tag}"
            shutil.copytree(base, snap)
            with closing(sqlite3.connect(snap / cvb.LEDGER_FILENAME)) as db, db:
                mutator(db)
            if site_mutator is not None:
                sp = snap / cvb.SITE_JSON_FILENAME
                doc = json.loads(sp.read_text(encoding="utf-8"))
                site_mutator(doc)
                sp.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
            return cvb.check_validation_bundle(
                snap, self.root / f"out_r7_{tag}", requested_mode="readonly_local", now=check_now
            )

        ctrl = run_mutated("ctrl", lambda db: None)
        self.assertTrue(ctrl["ok"], ctrl.get("issues"))

        last_plan = (
            "SELECT rowid FROM forward_plans WHERE instr(plan_key, ?)=1 "
            "AND target_day=(SELECT MAX(target_day) FROM forward_plans WHERE instr(plan_key, ?)=1) LIMIT 1"
        )
        res = run_mutated(
            "plan_24",
            lambda db: db.execute(
                "DELETE FROM forward_plans WHERE rowid=(" + last_plan + ")", (prefix, prefix)
            ),
        )
        self.assertFalse(res["ok"])
        self.assertIn("next_plan_slot_mismatch", {i["code"] for i in res["issues"]})

        res = run_mutated(
            "plan_wrong_identity",
            lambda db: db.execute(
                "UPDATE forward_plans SET strategy_id='Q999_UNKNOWN' WHERE rowid=(" + last_plan + ")",
                (prefix, prefix),
            ),
        )
        self.assertFalse(res["ok"])

        def settle_before_snapshot(db):
            row = db.execute(
                "SELECT MIN(settled_at) FROM forward_settlements WHERE instr(settle_key, ?)=1 AND target_day='2026-12-29'",
                (prefix,),
            ).fetchone()
            later = datetime.fromisoformat(str(row[0])) + timedelta(minutes=10)
            db.execute(
                "UPDATE forward_market_snapshots SET captured_at=? WHERE as_of_day='2026-12-29'",
                (later.isoformat(timespec="seconds"),),
            )

        res = run_mutated("settle_before_snapshot", settle_before_snapshot)
        self.assertFalse(res["ok"])
        self.assertTrue(
            {"settlement_before_snapshot", "reconciliation_time_chain_invalid"} & {i["code"] for i in res["issues"]}
        )

        def snap_codes(db):
            db.execute(
                "UPDATE forward_market_snapshots SET codes_json='[\"510300\"]' WHERE as_of_day='2026-12-29'"
            )

        res = run_mutated("snapshot_codes", snap_codes)
        self.assertFalse(res["ok"])
        self.assertIn("snapshot_codes_mismatch", {i["code"] for i in res["issues"]})

        meta_variants = {
            "meta_nospace": '{"mode":"simulated"}',
            "meta_case": '{"Mode": "Simulated"}',
            "meta_nested_flag": '{"inputs": {"Simulated": "true"}}',
            "meta_list": '[{"source_mode": "synthetic-feed"}]',
        }
        for tag, meta in meta_variants.items():
            res = run_mutated(
                tag,
                lambda db, m=meta: db.execute(
                    "UPDATE forward_market_snapshots SET metadata_json=? WHERE as_of_day='2026-12-29'", (m,)
                ),
            )
            self.assertFalse(res["ok"], tag)

        res = run_mutated(
            "src_variant",
            lambda db: db.execute(
                "UPDATE forward_market_snapshots SET source_summary='Synthetic-Feed' WHERE as_of_day='2026-12-29'"
            ),
        )
        self.assertFalse(res["ok"])
        for tag, mut in {
            "site_sandbox": lambda d: d.update(mode="sandbox"),
            "site_flag_str": lambda d: d.update(simulated="true"),
        }.items():
            res = run_mutated(tag, lambda db: None, mut)
            self.assertFalse(res["ok"], tag)

    def test_real_mode_forbids_freshness_opt_out_and_strict_timestamps(self) -> None:
        check_now = ensure_shanghai(datetime.fromisoformat("2026-12-30T09:15:00+08:00"))
        snap4, _ = self._make_real_like_bundle("real_optout_d4", days=4)

        # 1. Real mode MUST NOT allow enforce_freshness=False (both explicit and auto-detected)
        with self.assertRaises(ValueError):
            cvb.check_validation_bundle(
                snap4,
                self.root / "out_optout_explicit",
                requested_mode="readonly_local",
                now=check_now,
                enforce_freshness=False,
            )
        with self.assertRaises(ValueError):
            cvb.check_validation_bundle(
                snap4,
                self.root / "out_optout_auto",
                requested_mode=None,
                now=check_now,
                enforce_freshness=False,
            )

        base2, _ = self._make_real_like_bundle("strict_ts_base", days=2)

        # 2. Invalid / naive / empty benchmark updated_at MUST be rejected
        for label, bad_ts in (
            ("empty", ""),
            ("garbage", "not-a-timestamp"),
            ("date_only", "2026-12-29"),
            ("naive_no_tz", "2026-12-29T21:10:00"),
        ):
            with self.subTest(bench_clock=label):
                snap = self.root / f"bench_ts_{label}"
                shutil.copytree(base2, snap)
                bp = snap / cvb.BENCHMARK_FILENAME
                bdoc = json.loads(bp.read_text(encoding="utf-8"))
                bdoc["updated_at"] = bad_ts
                bp.write_text(json.dumps(bdoc, ensure_ascii=False), encoding="utf-8")
                res = cvb.check_validation_bundle(
                    snap, self.root / f"out_bench_ts_{label}", requested_mode="readonly_local", now=check_now
                )
                self.assertFalse(res["ok"])
                self.assertIn("invalid_benchmark_clock", {i["code"] for i in res["issues"]})

        # 3. Invalid / naive / empty ledger checked_at MUST be rejected
        for label, bad_ts in (
            ("empty", ""),
            ("garbage", "bad-clock"),
            ("date_only", "2026-12-29"),
            ("naive_no_tz", "2026-12-29T21:12:00"),
        ):
            with self.subTest(ledger_clock=label):
                snap = self.root / f"ledger_ts_{label}"
                shutil.copytree(base2, snap)
                with closing(sqlite3.connect(snap / cvb.LEDGER_FILENAME)) as db, db:
                    db.execute(
                        "UPDATE forward_reconciliations SET checked_at=? WHERE batch_id=? AND due_day='2026-12-29'",
                        (bad_ts, cvb.TARGET_BATCH_ID),
                    )
                res = cvb.check_validation_bundle(
                    snap, self.root / f"out_ledger_ts_{label}", requested_mode="readonly_local", now=check_now
                )
                self.assertFalse(res["ok"])
                self.assertIn("invalid_ledger_clock", {i["code"] for i in res["issues"]})

        # 4. Naive site published_at (missing timezone) MUST be rejected
        snap_naive_site = self.root / "naive_site_ts"
        shutil.copytree(base2, snap_naive_site)
        sp = snap_naive_site / cvb.SITE_JSON_FILENAME
        sdoc = json.loads(sp.read_text(encoding="utf-8"))
        sdoc["published_at"] = "2026-12-29T22:00:00"
        sdoc["generated_at"] = "2026-12-29T22:00:00"
        sdoc["last_complete_published_at"] = "2026-12-29T22:00:00"
        sp.write_text(json.dumps(sdoc, ensure_ascii=False), encoding="utf-8")
        r_naive_site = cvb.check_validation_bundle(
            snap_naive_site, self.root / "out_naive_site", requested_mode="readonly_local", now=check_now
        )
        self.assertFalse(r_naive_site["ok"])
        self.assertIn("invalid_snapshot_clock", {i["code"] for i in r_naive_site["issues"]})

        # 5. Pre-close reconciliation (14:55 before 15:00 close) MUST be rejected
        snap_early = self.root / "early_1455"
        shutil.copytree(base2, snap_early)
        with closing(sqlite3.connect(snap_early / cvb.LEDGER_FILENAME)) as db, db:
            db.execute(
                "UPDATE forward_reconciliations SET checked_at='2026-12-29T14:55:00+08:00' WHERE batch_id=? AND due_day='2026-12-29'",
                (cvb.TARGET_BATCH_ID,),
            )
        r_early = cvb.check_validation_bundle(
            snap_early, self.root / "out_early_1455", requested_mode="readonly_local", now=check_now
        )
        self.assertFalse(r_early["ok"])
        self.assertIn("reconciliation_before_close", {i["code"] for i in r_early["issues"]})

        # 6. Future / pre-close / naive market_snapshot captured_at MUST be rejected
        for label, bad_cap, exp_code in (
            ("future_captured_at", "2026-12-30T10:30:00+08:00", "future_snapshot_clock"),
            ("before_close_captured_at", "2026-12-29T14:50:00+08:00", "snapshot_captured_before_close"),
            ("naive_captured_at", "2026-12-29T21:05:00", "invalid_snapshot_captured_at"),
        ):
            with self.subTest(captured_at=label):
                snap = self.root / f"cap_{label}"
                shutil.copytree(base2, snap)
                with closing(sqlite3.connect(snap / cvb.LEDGER_FILENAME)) as db, db:
                    db.execute(
                        "UPDATE forward_market_snapshots SET captured_at=? WHERE as_of_day='2026-12-29'",
                        (bad_cap,),
                    )
                res = cvb.check_validation_bundle(
                    snap, self.root / f"out_cap_{label}", requested_mode="readonly_local", now=check_now
                )
                self.assertFalse(res["ok"])
                self.assertIn(exp_code, {i["code"] for i in res["issues"]})

        # 7. Inverted / late cross-day time chain (Day 1 completed after Day 2 09:25 witness deadline) -> rejected
        snap_chain = self.root / "bad_time_chain"
        shutil.copytree(base2, snap_chain)
        with closing(sqlite3.connect(snap_chain / cvb.LEDGER_FILENAME)) as db, db:
            db.execute(
                "UPDATE forward_reconciliations SET checked_at='2026-12-29T10:00:00+08:00' WHERE batch_id=? AND due_day='2026-12-28'",
                (cvb.TARGET_BATCH_ID,),
            )
        r_chain = cvb.check_validation_bundle(
            snap_chain, self.root / "out_bad_chain", requested_mode="readonly_local", now=check_now
        )
        self.assertFalse(r_chain["ok"])
        self.assertIn("reconciliation_time_chain_invalid", {i["code"] for i in r_chain["issues"]})

        # 8. CLI --check-time without timezone MUST be rejected with exit code 2
        buf_err = io.StringIO()
        with redirect_stderr(buf_err):
            rc = cvb.main(
                [
                    "--snapshot-dir",
                    str(base2),
                    "--out-dir",
                    str(self.root / "out_cli_naive"),
                    "--check-time",
                    "2026-12-30T09:15:00",
                ]
            )
        self.assertEqual(rc, 2)

    def test_next_day_catchup_legal_retries_and_holiday_no_false_alarm(self) -> None:
        # Next-day morning remediation catch-up on Day 1 (3 waiting retries -> complete at 2026-12-29 08:55 CST),
        # followed by normal Day 2 settlement at 2026-12-29 21:12 CST.
        snap, _ = self._make_real_like_bundle("catchup_d2", days=2)
        with closing(sqlite3.connect(snap / cvb.LEDGER_FILENAME)) as db, db:
            # Capture Day 1 snapshot on next morning 08:54 CST, settle at 08:55 CST, plans for Day 2 at 08:55 (< 09:25)
            db.execute(
                "UPDATE forward_market_snapshots SET captured_at='2026-12-29T08:54:00+08:00' WHERE as_of_day='2026-12-28'"
            )
            db.execute(
                "UPDATE forward_settlements SET settled_at='2026-12-29T08:55:00+08:00' WHERE target_day='2026-12-28'"
            )
            db.execute(
                "UPDATE forward_plans SET created_at='2026-12-29T08:55:00+08:00' WHERE target_day='2026-12-29'"
            )
            existing_rows = [
                tuple(r)
                for r in db.execute(
                    """SELECT reconcile_id, checked_at, batch_id, due_day, status, exit_code,
                              expected_count, settled_count, trade_fill_count,
                              next_plan_expected, next_plan_actual, latest_complete_day,
                              snapshot_id, issues_json, next_retry_at, retry_count
                       FROM forward_reconciliations
                       WHERE batch_id=? ORDER BY due_day ASC, rowid ASC""",
                    (cvb.TARGET_BATCH_ID,),
                ).fetchall()
            ]
            db.execute("DELETE FROM forward_reconciliations WHERE batch_id=?", (cvb.TARGET_BATCH_ID,))
            for idx, w_ts in enumerate(
                (
                    "2026-12-28T21:15:00+08:00",
                    "2026-12-28T22:30:00+08:00",
                    "2026-12-29T08:45:00+08:00",
                ),
                start=1,
            ):
                db.execute(
                    "INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        f"wait-d1-{idx}",
                        w_ts,
                        cvb.TARGET_BATCH_ID,
                        "2026-12-28",
                        "waiting",
                        75,
                        25,
                        0,
                        0,
                        25,
                        0,
                        cvb.TARGET_BASELINE_DAY,
                        "",
                        '[{"code":"missing_shares","key":"510300","message":"等待份额补齐"}]',
                        "2026-12-29T08:55:00+08:00",
                        idx,
                    ),
                )
            for row in existing_rows:
                vals = list(row)
                if vals[3] == "2026-12-28" and vals[4] == "complete":
                    vals[1] = "2026-12-29T08:55:00+08:00"
                    vals[15] = 3
                db.execute("INSERT INTO forward_reconciliations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tuple(vals))

        res = cvb.check_validation_bundle(
            snap,
            self.root / "out_catchup_d2",
            requested_mode="readonly_local",
            now=ensure_shanghai(datetime.fromisoformat("2026-12-30T09:15:00+08:00")),
        )
        self.assertTrue(res["ok"], res.get("issues"))
        self.assertEqual(res["summary"]["verified_common_days"], 2)
        wsum = res["ledger_audit"]["waiting_retry_summary"]
        self.assertEqual(wsum["waiting_rows_total"], 3)
        self.assertEqual(wsum["days_with_waiting_then_complete"], ["2026-12-28"])
        self.assertTrue(wsum["waiting_days_counted_once"])

    def test_verify_bundle_for_publish_unified_gate_contract(self) -> None:
        check_now = ensure_shanghai(datetime.fromisoformat("2026-12-30T09:15:00+08:00"))
        snap_ok, _ = self._make_real_like_bundle("pub_ok_d2", days=2)

        # 1. Valid real-like bundle passes production slot with complete publish_binding
        r_ok = cvb.verify_bundle_for_publish(
            snap_ok, self.root / "out_pub_ok", slot="production", now=check_now
        )
        self.assertTrue(r_ok["ok"], r_ok.get("issues"))
        pb = r_ok["publish_binding"]
        self.assertTrue(pb["ok"])
        self.assertEqual(pb["slot"], "production")
        self.assertEqual(pb["mode"], "readonly_local")
        self.assertEqual(pb["batch_id"], cvb.TARGET_BATCH_ID)
        self.assertEqual(pb["as_of_day"], "2026-12-29")
        self.assertEqual(pb["last_trusted_day"], "2026-12-29")
        self.assertEqual(pb["expected_settled_day"], "2026-12-29")
        self.assertEqual(pb["verified_common_days"], 2)
        self.assertTrue(pb["benchmark_available"])
        self.assertTrue(pb["freshness_enforced"])
        self.assertTrue(pb["inputs_unchanged"])
        self.assertEqual(pb["input_sha256"], _dir_digests(snap_ok))

        # 2. Extra stray file in snapshot_dir MUST be rejected
        snap_extra = self.root / "pub_extra"
        shutil.copytree(snap_ok, snap_extra)
        (snap_extra / "stray_notes.txt").write_text("unauthorized", encoding="utf-8")
        r_extra = cvb.verify_bundle_for_publish(
            snap_extra, self.root / "out_pub_extra", slot="production", now=check_now
        )
        self.assertFalse(r_extra["ok"])
        self.assertIn("extra_snapshot_files", r_extra["publish_binding"]["issue_codes"])

        # 3. Simulated input targeting production slot MUST be rejected
        snap_sim, _ = self._make_bundle("pub_sim_d2", days=2)
        r_sim_prod = cvb.verify_bundle_for_publish(
            snap_sim, self.root / "out_pub_sim_prod", slot="production", now=check_now
        )
        self.assertFalse(r_sim_prod["ok"])
        self.assertIn("simulated_in_production_slot", r_sim_prod["publish_binding"]["issue_codes"])
        self.assertIn("simulated_marked_as_real", r_sim_prod["publish_binding"]["issue_codes"])

        # 4. Stale (1-day) & future (4-day) bundles rejected identically to check_validation_bundle
        snap_stale, _ = self._make_real_like_bundle("pub_stale_d1", days=1)
        r_stale = cvb.verify_bundle_for_publish(
            snap_stale, self.root / "out_pub_stale", slot="production", now=check_now
        )
        self.assertFalse(r_stale["ok"])
        self.assertIn("stale_trade_day_gap", r_stale["publish_binding"]["issue_codes"])

        snap_fut, _ = self._make_real_like_bundle("pub_fut_d4", days=4)
        r_fut = cvb.verify_bundle_for_publish(
            snap_fut, self.root / "out_pub_fut", slot="production", now=check_now
        )
        self.assertFalse(r_fut["ok"])
        self.assertIn("future_snapshot_clock", r_fut["publish_binding"]["issue_codes"])

        # 5. Invalid receipt rejected
        snap_bad_rec = self.root / "pub_bad_rec"
        shutil.copytree(snap_ok, snap_bad_rec)
        (snap_bad_rec / cvb.RECEIPT_FILENAME).write_text("{}", encoding="utf-8")
        r_bad_rec = cvb.verify_bundle_for_publish(
            snap_bad_rec, self.root / "out_pub_bad_rec", slot="production", now=check_now
        )
        self.assertFalse(r_bad_rec["ok"])
        self.assertIn("invalid_snapshot_receipt", r_bad_rec["publish_binding"]["issue_codes"])

        # 6. Unsupported slot raises ValueError
        with self.assertRaises(ValueError):
            cvb.verify_bundle_for_publish(snap_ok, self.root / "out_pub_bad_slot", slot="canary", now=check_now)


if __name__ == "__main__":
    unittest.main()
