"""Offline unit tests for tools.validation_publish_plan."""
from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import test_check_validation_bundle as cvb_fixtures
from tools import check_validation_bundle as cvb
from tools import validation_publish_plan as vpp

FIXED_NOW = datetime.fromisoformat("2026-12-30T09:15:00+08:00")


class ValidationPublishPlanTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="vpp-test-")
        self.root = Path(self._tmp.name)
        self.stage_dir = self.root / "stage"
        self.site_dir = self.root / "site"
        self.out_dir = self.root / "out"
        self._fx = cvb_fixtures.CheckValidationBundleTests()
        self._fx.root = self.root / "real_fx"
        self._fx.root.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _build_bundle(self, name: str, *, days: int, include_benchmark: bool = True) -> Path:
        bdir = self.root / "snapshots" / name
        cvb.build_synthetic_snapshot_bundle(
            bdir,
            days=days,
            seed=20261228,
            include_benchmark=include_benchmark,
        )
        return bdir

    def _build_real_like_bundle(self, name: str, *, days: int = 2) -> Path:
        return self._fx._make_real_like_bundle(name, days=days)[0]

    @contextlib.contextmanager
    def _fixed_clock(self, dt: datetime = FIXED_NOW):
        with (
            patch.object(cvb, "ensure_shanghai", side_effect=lambda x=None: x or dt),
            patch.object(vpp, "ensure_shanghai", side_effect=lambda x=None: x or dt),
        ):
            yield

    def test_normal_milestones_atomic_publish_1_5_20_60(self) -> None:
        """Normal days 1/5/20/60 publish atomically; days 1/5 never claim recompute passed."""
        release_digests: dict[int, dict[str, str]] = {}
        for days in (1, 5, 20, 60):
            bundle = self._build_bundle(f"d{days:03d}", days=days)
            res = vpp.publish_snapshot(
                bundle,
                stage_dir=self.stage_dir,
                site_dir=self.site_dir,
                out_dir=self.out_dir / f"d{days:03d}",
                slot="staging",
            )
            self.assertTrue(res["ok"], f"day {days} failed: {res['gate']['issues']}")
            self.assertTrue(res["publish"]["switched"])
            self.assertEqual(res["gate"]["unified_gate_entrypoint"], vpp.UNIFIED_GATE_ENTRYPOINT)
            self.assertTrue(res["gate"]["bundle_check_ok"])
            self.assertEqual(res["gate"]["verified_common_days"], days)
            for fname in vpp.SNAPSHOT_FILES:
                self.assertTrue(res["gate"]["inputs"][fname]["unchanged"])

            recomp = res["gate"]["recompute"]
            if days < 20:
                self.assertEqual(recomp["status"], "not_due_zero_reports")
                self.assertFalse(recomp["return_recompute_passed"])
                self.assertEqual(recomp["nodes"], [])
            else:
                self.assertEqual(recomp["status"], "passed")
                self.assertTrue(recomp["return_recompute_passed"])
                expected_nodes = list(range(20, days + 1, 20))
                self.assertEqual(recomp["nodes"], expected_nodes)
                for node in expected_nodes:
                    self.assertTrue((self.site_dir / "current" / "reports" / f"m{node:03d}.json").is_file())
                    self.assertTrue((self.site_dir / "current" / "reports" / f"m{node:03d}.md").is_file())

            release_digests[days] = dict(res["publish"]["file_digests"])

        cur_digests = vpp._directory_file_digests(
            self.site_dir / "current", exclude_names=(vpp.MANIFEST_FILENAME,)
        )
        self.assertEqual(cur_digests, release_digests[60])

    def test_simulated_rejected_in_production_slot_preserves_prior(self) -> None:
        """mode=simulated targeting production slot MUST be hard-rejected without harming prior site."""
        b20 = self._build_bundle("d020", days=20)
        first = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "ok-d020",
            slot="staging",
        )
        self.assertTrue(first["ok"])
        before_digests = vpp._directory_file_digests(self.site_dir / "current")
        before_state = (self.site_dir / vpp.RELEASE_STATE_FILENAME).read_bytes()

        res = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "neg-prod",
            slot="production",
        )
        self.assertFalse(res["ok"])
        self.assertFalse(res["publish"]["switched"])
        self.assertIn("simulated_in_production_slot", res["gate"]["issue_codes"])
        self.assertTrue(res["publish"]["preserved_prior_snapshot"])
        self.assertEqual(vpp._directory_file_digests(self.site_dir / "current"), before_digests)
        self.assertEqual((self.site_dir / vpp.RELEASE_STATE_FILENAME).read_bytes(), before_state)

    def test_missing_h00300_degrades_and_preserves_prior(self) -> None:
        """Missing H00300 benchmark blocks publish and preserves previous snapshot byte-for-byte."""
        b20 = self._build_bundle("d020-ok", days=20, include_benchmark=True)
        first = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "ok-d020",
            slot="staging",
        )
        self.assertTrue(first["ok"])
        before_digests = vpp._directory_file_digests(self.site_dir / "current")

        b20_nobench = self._build_bundle("d020-nobench", days=20, include_benchmark=False)
        res = vpp.publish_snapshot(
            b20_nobench,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "neg-nobench",
            slot="staging",
        )
        self.assertFalse(res["ok"])
        self.assertFalse(res["publish"]["switched"])
        self.assertTrue(
            "benchmark_missing" in res["gate"]["issue_codes"]
            or "benchmark_unavailable" in res["gate"]["issue_codes"]
        )
        self.assertTrue(res["publish"]["preserved_prior_snapshot"])
        self.assertEqual(vpp._directory_file_digests(self.site_dir / "current"), before_digests)

    def test_corrupt_report_and_site_mismatch_preserve_prior(self) -> None:
        """Corrupted milestone report or mismatched site JSON fails gate and leaves prior site untouched."""
        b20 = self._build_bundle("d020-base", days=20)
        first = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "ok-d020",
            slot="staging",
        )
        self.assertTrue(first["ok"])
        before_digests = vpp._directory_file_digests(self.site_dir / "current")

        def _tamper_report(cand_dir: Path) -> None:
            m20 = cand_dir / "reports" / "m020.json"
            doc = json.loads(m20.read_text(encoding="utf-8"))
            doc["period_window"]["strategies"][0]["net_return_pct"] = 123.45
            m20.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")

        res_corrupt = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "neg-corrupt",
            slot="staging",
            after_stage_hook=_tamper_report,
        )
        self.assertFalse(res_corrupt["ok"])
        self.assertIn("tampered_existing_report", res_corrupt["gate"]["issue_codes"])
        self.assertTrue(res_corrupt["publish"]["preserved_prior_snapshot"])
        self.assertEqual(vpp._directory_file_digests(self.site_dir / "current"), before_digests)

        def _break_json(cand_dir: Path) -> None:
            (cand_dir / "reports" / "m020.json").write_text("{broken json", encoding="utf-8")

        res_broken = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "neg-broken-json",
            slot="staging",
            after_stage_hook=_break_json,
        )
        self.assertFalse(res_broken["ok"])
        self.assertTrue(res_broken["publish"]["preserved_prior_snapshot"])
        self.assertEqual(vpp._directory_file_digests(self.site_dir / "current"), before_digests)

        b_stale = self.root / "snapshots" / "d020-stale"
        shutil.copytree(b20, b_stale)
        site_p = b_stale / vpp.SITE_JSON_FILENAME
        site_doc = json.loads(site_p.read_text(encoding="utf-8"))
        site_doc["stale"] = True
        site_p.write_text(json.dumps(site_doc, ensure_ascii=False, indent=2), encoding="utf-8")

        res_stale = vpp.publish_snapshot(
            b_stale,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "neg-stale",
            slot="staging",
        )
        self.assertFalse(res_stale["ok"])
        self.assertIn("site_stale", res_stale["gate"]["issue_codes"])
        self.assertTrue(res_stale["publish"]["preserved_prior_snapshot"])
        self.assertEqual(vpp._directory_file_digests(self.site_dir / "current"), before_digests)

    def test_one_click_rollback_restores_byte_identical_snapshot(self) -> None:
        """One-click rollback from day 60 to day 20 restores exact byte-identical files."""
        b20 = self._build_bundle("d020-rb", days=20)
        r20 = vpp.publish_snapshot(
            b20,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "rb-d020",
            slot="staging",
        )
        self.assertTrue(r20["ok"])
        d20_digests = dict(r20["publish"]["file_digests"])
        d20_rel_id = r20["publish"]["release_id"]

        b60 = self._build_bundle("d060-rb", days=60)
        r60 = vpp.publish_snapshot(
            b60,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "rb-d060",
            slot="staging",
        )
        self.assertTrue(r60["ok"])
        self.assertTrue((self.site_dir / "current" / "reports" / "m060.json").is_file())

        rb = vpp.rollback_site(self.site_dir)
        self.assertTrue(rb["ok"])
        self.assertTrue(rb["byte_identical"])
        self.assertEqual(rb["to_release_id"], d20_rel_id)
        self.assertEqual(rb["file_digests"], d20_digests)
        self.assertFalse((self.site_dir / "current" / "reports" / "m060.json").exists())
        cur_after = vpp._directory_file_digests(
            self.site_dir / "current", exclude_names=(vpp.MANIFEST_FILENAME,)
        )
        self.assertEqual(cur_after, d20_digests)

    def test_rejects_protected_paths_and_wal_sqlite(self) -> None:
        """Refuses writing to protected dirs and rejects non-standalone WAL SQLite inputs."""
        b05 = self._build_bundle("d005-guard", days=5)
        with self.assertRaises(ValueError):
            vpp.publish_snapshot(
                b05,
                stage_dir=self.stage_dir,
                site_dir=vpp.ROOT / "dist" / "strategy-validation",
                out_dir=self.out_dir / "bad-dist",
                slot="staging",
            )
        with self.assertRaises(ValueError):
            vpp.publish_snapshot(
                b05,
                stage_dir=b05 / "sub-stage",
                site_dir=self.site_dir,
                out_dir=self.out_dir / "bad-inside",
                slot="staging",
            )

        b_wal = self.root / "snapshots" / "d005-wal"
        shutil.copytree(b05, b_wal)
        db = sqlite3.connect(b_wal / vpp.LEDGER_FILENAME)
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.commit()
        finally:
            db.close()
        res_wal = vpp.publish_snapshot(
            b_wal,
            stage_dir=self.stage_dir,
            site_dir=self.site_dir,
            out_dir=self.out_dir / "neg-wal",
            slot="staging",
        )
        self.assertFalse(res_wal["ok"])
        self.assertIn("non_standalone_sqlite", res_wal["gate"]["issue_codes"])

    def test_unified_gate_production_rejects_stale_future_receipt_reconcile_extra_and_mode(self) -> None:
        """B1: Production publish directly invokes A's unified gate and rejects every A-level defect."""
        prod_site = self.root / "site-prod"
        with self._fixed_clock(FIXED_NOW):
            # 1. Control: fresh 2-day real-like snapshot passes production slot
            good = self._build_real_like_bundle("prod_ok", days=2)
            res_ok = vpp.publish_snapshot(
                good,
                stage_dir=self.stage_dir,
                site_dir=prod_site,
                out_dir=self.out_dir / "b1-ok",
                slot="production",
            )
            self.assertTrue(res_ok["ok"], res_ok["gate"]["issues"])
            self.assertEqual(res_ok["gate"]["unified_gate_entrypoint"], vpp.UNIFIED_GATE_ENTRYPOINT)
            self.assertEqual(res_ok["gate"]["expected_settled_day"], "2026-12-29")
            self.assertEqual(res_ok["gate"]["batch_id"], vpp.TARGET_BATCH_ID)
            for fname in vpp.SNAPSHOT_FILES:
                self.assertEqual(
                    res_ok["gate"]["input_sha256"][fname],
                    vpp._file_sha256(good / fname),
                )
            before_digests = vpp._directory_file_digests(prod_site / "current")
            before_state = (prod_site / vpp.RELEASE_STATE_FILENAME).read_bytes()

            def _assert_rejected(snap_path: Path, tag: str, *, expected_code: str | None = None, hook=None) -> dict:
                res = vpp.publish_snapshot(
                    snap_path,
                    stage_dir=self.stage_dir,
                    site_dir=prod_site,
                    out_dir=self.out_dir / f"b1-{tag}",
                    slot="production",
                    after_stage_hook=hook,
                )
                self.assertFalse(res["ok"], f"{tag} unexpectedly passed")
                self.assertFalse(res["publish"]["switched"])
                self.assertTrue(res["publish"]["preserved_prior_snapshot"])
                if expected_code is not None:
                    self.assertIn(expected_code, res["gate"]["issue_codes"], res["gate"]["issues"])
                self.assertEqual(vpp._directory_file_digests(prod_site / "current"), before_digests)
                self.assertEqual((prod_site / vpp.RELEASE_STATE_FILENAME).read_bytes(), before_state)
                return res

            # 2. Stale (1-day snapshot on 2026-12-30 09:15)
            _assert_rejected(self._build_real_like_bundle("prod_stale", days=1), "stale", expected_code="stale_trade_day_gap")

            # 3. Future (4-day snapshot on 2026-12-30 09:15)
            _assert_rejected(self._build_real_like_bundle("prod_future", days=4), "future", expected_code="future_snapshot_clock")

            # 4. Invalid receipt
            bad_rec = self.root / "snapshots" / "prod_bad_receipt"
            shutil.copytree(good, bad_rec)
            (bad_rec / cvb.RECEIPT_FILENAME).write_text("{}", encoding="utf-8")
            _assert_rejected(bad_rec, "bad_receipt", expected_code="invalid_snapshot_receipt")

            # 5. 24/25 short reconciliation row on day 2
            short_day = self.root / "snapshots" / "prod_24_of_25"
            shutil.copytree(good, short_day)
            with contextlib.closing(sqlite3.connect(short_day / cvb.LEDGER_FILENAME)) as db, db:
                changed = db.execute(
                    "UPDATE forward_reconciliations SET settled_count=24 "
                    "WHERE batch_id=? AND due_day='2026-12-29' AND status='complete'",
                    (cvb.TARGET_BATCH_ID,),
                ).rowcount
                self.assertEqual(changed, 1)
            _assert_rejected(short_day, "24_of_25")

            # 6. Missing full-day reconciliation row on day 2
            missing_rec = self.root / "snapshots" / "prod_missing_reconcile"
            shutil.copytree(good, missing_rec)
            with contextlib.closing(sqlite3.connect(missing_rec / cvb.LEDGER_FILENAME)) as db, db:
                deleted = db.execute(
                    "DELETE FROM forward_reconciliations WHERE batch_id=? AND due_day='2026-12-29'",
                    (cvb.TARGET_BATCH_ID,),
                ).rowcount
                self.assertGreaterEqual(deleted, 1)
            _assert_rejected(missing_rec, "missing_reconcile")

            # 7. Extra unauthorized file inside snapshot directory
            extra_snap = self.root / "snapshots" / "prod_extra_snap"
            shutil.copytree(good, extra_snap)
            (extra_snap / "unauthorized.txt").write_text("stray", encoding="utf-8")
            _assert_rejected(extra_snap, "extra_snap", expected_code="extra_snapshot_files")

            # 8. Extra unauthorized file inside staged candidate directory
            def _drop_extra_cand(cand_dir: Path) -> None:
                (cand_dir / "stray.html").write_text("<h1>stray</h1>", encoding="utf-8")

            _assert_rejected(good, "extra_cand", expected_code="extra_candidate_file", hook=_drop_extra_cand)

            # 9. Wrong source mode marker (site JSON says simulated on real-like ledger)
            bad_mode = self.root / "snapshots" / "prod_wrong_mode"
            shutil.copytree(good, bad_mode)
            sp = bad_mode / vpp.SITE_JSON_FILENAME
            sdoc = json.loads(sp.read_text(encoding="utf-8"))
            sdoc["mode"] = "simulated"
            sp.write_text(json.dumps(sdoc, ensure_ascii=False, indent=2), encoding="utf-8")
            _assert_rejected(bad_mode, "wrong_mode", expected_code="mode_marker_conflict")

            # 10. Tampered candidate progress.json mode flipped to simulated after staging
            def _flip_cand_mode(cand_dir: Path) -> None:
                pp = cand_dir / "progress.json"
                pdoc = json.loads(pp.read_text(encoding="utf-8"))
                pdoc["mode"] = "simulated"
                pp.write_text(json.dumps(pdoc, ensure_ascii=False, indent=2), encoding="utf-8")

            _assert_rejected(good, "cand_sim_flip", expected_code="simulated_in_production_slot", hook=_flip_cand_mode)

    def test_slot_isolation_and_rollback_strict_checks(self) -> None:
        """B2: Reject mixed-slot site reuse and reject cross-slot/simulated/tampered rollback targets."""
        with self._fixed_clock(FIXED_NOW):
            # 1. Mixed-slot site reuse: staging -> production on same site_dir MUST be rejected
            sim_snap = self._build_bundle("sim_d1", days=1)
            real_snap = self._build_real_like_bundle("real_d2", days=2)
            mixed_site = self.root / "site-mixed"

            r_stg = vpp.publish_snapshot(
                sim_snap,
                stage_dir=self.stage_dir,
                site_dir=mixed_site,
                out_dir=self.out_dir / "mix-stg",
                slot="staging",
            )
            self.assertTrue(r_stg["ok"], r_stg["gate"]["issues"])
            stg_digests = vpp._directory_file_digests(mixed_site / "current")

            r_prod_on_stg = vpp.publish_snapshot(
                real_snap,
                stage_dir=self.stage_dir,
                site_dir=mixed_site,
                out_dir=self.out_dir / "mix-prod",
                slot="production",
            )
            self.assertFalse(r_prod_on_stg["ok"])
            self.assertIn("site_slot_mismatch", r_prod_on_stg["gate"]["issue_codes"])
            self.assertTrue(r_prod_on_stg["publish"]["preserved_prior_snapshot"])
            self.assertEqual(vpp._directory_file_digests(mixed_site / "current"), stg_digests)

            # 2. Isolated production site: two valid real-like releases support byte-identical rollback
            prod_site = self.root / "site-prod-iso"
            p1 = vpp.publish_snapshot(
                real_snap,
                stage_dir=self.stage_dir,
                site_dir=prod_site,
                out_dir=self.out_dir / "iso-p1",
                slot="production",
            )
            self.assertTrue(p1["ok"], p1["gate"]["issues"])
            p2 = vpp.publish_snapshot(
                real_snap,
                stage_dir=self.stage_dir,
                site_dir=prod_site,
                out_dir=self.out_dir / "iso-p2",
                slot="production",
            )
            self.assertTrue(p2["ok"], p2["gate"]["issues"])

            # Inject a staging/simulated release under prod_site/releases and verify rollback_site REFUSES it
            stg_rel_id = r_stg["publish"]["release_id"]
            shutil.copytree(mixed_site / "releases" / stg_rel_id, prod_site / "releases" / stg_rel_id)
            rb_cross = vpp.rollback_site(prod_site, target_release_id=stg_rel_id)
            self.assertFalse(rb_cross["ok"])
            cur_state = json.loads((prod_site / vpp.RELEASE_STATE_FILENAME).read_text(encoding="utf-8"))
            cur_prog = json.loads((prod_site / "current" / "progress.json").read_text(encoding="utf-8"))
            self.assertEqual(cur_state["slot"], "production")
            self.assertEqual(cur_prog["mode"], "readonly_local")
            self.assertEqual(cur_state["current_release_id"], p2["publish"]["release_id"])

            # Inject a fake production manifest pointing to simulated progress.json -> rollback_site REFUSES it
            fake_id = "rel-production-20261229-d001-99"
            fake_dir = prod_site / "releases" / fake_id
            shutil.copytree(mixed_site / "releases" / stg_rel_id, fake_dir)
            fm_path = fake_dir / vpp.MANIFEST_FILENAME
            fm = json.loads(fm_path.read_text(encoding="utf-8"))
            fm["release_id"] = fake_id
            fm["slot"] = "production"
            fm["mode"] = "readonly_local"
            fm_path.write_text(json.dumps(fm, ensure_ascii=False, indent=2), encoding="utf-8")
            rb_fake = vpp.rollback_site(prod_site, target_release_id=fake_id)
            self.assertFalse(rb_fake["ok"])

            # Drop an extra file into p1 release directory -> rollback refuses incomplete/extra file set
            p1_id = p1["publish"]["release_id"]
            stray_in_rel = prod_site / "releases" / p1_id / "stray.txt"
            stray_in_rel.write_text("tamper", encoding="utf-8")
            try:
                rb_extra = vpp.rollback_site(prod_site, target_release_id=p1_id)
                self.assertFalse(rb_extra["ok"])
            finally:
                stray_in_rel.unlink()

            # Clean production rollback p2 -> p1 succeeds byte-for-byte
            rb_ok = vpp.rollback_site(prod_site)
            self.assertTrue(rb_ok["ok"], rb_ok)
            self.assertEqual(rb_ok["slot"], "production")
            self.assertEqual(rb_ok["mode"], "readonly_local")
            self.assertEqual(rb_ok["to_release_id"], p1_id)
            self.assertTrue(rb_ok["byte_identical"])

    def test_state_commit_failure_and_swap_failure_preserve_consistency(self) -> None:
        """B2: State write OSError or swap OSError keeps current/ and release-state.json strictly consistent."""
        prod_site = self.root / "site-atomic"
        with self._fixed_clock(FIXED_NOW):
            snap = self._build_real_like_bundle("atomic_d2", days=2)
            r1 = vpp.publish_snapshot(
                snap,
                stage_dir=self.stage_dir,
                site_dir=prod_site,
                out_dir=self.out_dir / "atom-1",
                slot="production",
            )
            self.assertTrue(r1["ok"], r1["gate"]["issues"])
            rel1_id = r1["publish"]["release_id"]
            rel1_digests = vpp._directory_file_digests(prod_site / "current")
            state_path = prod_site / vpp.RELEASE_STATE_FILENAME

            # Case 1: release-state.json commit fails during publish -> current/ never switched!
            real_writer = vpp.atomic_write_json

            def fail_state_write(path, *args, **kwargs):
                if Path(path).resolve() == state_path.resolve():
                    raise OSError("synthetic state commit failure")
                return real_writer(path, *args, **kwargs)

            with patch.object(vpp, "atomic_write_json", side_effect=fail_state_write):
                with self.assertRaises(OSError):
                    vpp.publish_snapshot(
                        snap,
                        stage_dir=self.stage_dir,
                        site_dir=prod_site,
                        out_dir=self.out_dir / "atom-fail-state",
                        slot="production",
                    )
            st_after = json.loads(state_path.read_text(encoding="utf-8"))
            cur_after = json.loads((prod_site / "current" / vpp.MANIFEST_FILENAME).read_text(encoding="utf-8"))
            self.assertEqual(st_after["current_release_id"], rel1_id)
            self.assertEqual(cur_after["release_id"], rel1_id)
            self.assertEqual(vpp._directory_file_digests(prod_site / "current"), rel1_digests)
            self.assertFalse((prod_site / vpp.TX_JOURNAL_FILENAME).exists())

            # Case 2: directory swap fails after state_path write -> both state and current rolled back to rel1!
            real_replace = os.replace

            def fail_current_swap(src, dst):
                if Path(src).name.startswith(".current-next-") and Path(dst).resolve() == (prod_site / "current").resolve():
                    raise OSError("synthetic directory swap failure")
                return real_replace(src, dst)

            with patch.object(vpp.os, "replace", side_effect=fail_current_swap):
                with self.assertRaises(OSError):
                    vpp.publish_snapshot(
                        snap,
                        stage_dir=self.stage_dir,
                        site_dir=prod_site,
                        out_dir=self.out_dir / "atom-fail-swap",
                        slot="production",
                    )
            st_after2 = json.loads(state_path.read_text(encoding="utf-8"))
            cur_after2 = json.loads((prod_site / "current" / vpp.MANIFEST_FILENAME).read_text(encoding="utf-8"))
            self.assertEqual(st_after2["current_release_id"], rel1_id)
            self.assertEqual(cur_after2["release_id"], rel1_id)
            self.assertEqual(vpp._directory_file_digests(prod_site / "current"), rel1_digests)

            # Case 3: release-state.json commit fails during rollback -> stays consistent at rel2!
            r2 = vpp.publish_snapshot(
                snap,
                stage_dir=self.stage_dir,
                site_dir=prod_site,
                out_dir=self.out_dir / "atom-2",
                slot="production",
            )
            self.assertTrue(r2["ok"])
            rel2_id = r2["publish"]["release_id"]
            with patch.object(vpp, "atomic_write_json", side_effect=fail_state_write):
                with self.assertRaises(OSError):
                    vpp.rollback_site(prod_site)
            st_after3 = json.loads(state_path.read_text(encoding="utf-8"))
            cur_after3 = json.loads((prod_site / "current" / vpp.MANIFEST_FILENAME).read_text(encoding="utf-8"))
            self.assertEqual(st_after3["current_release_id"], rel2_id)
            self.assertEqual(cur_after3["release_id"], rel2_id)

    def test_concurrent_site_lock_conflict(self) -> None:
        """B2: Concurrent writer lock blocks overlapping publish/rollback/recover cleanly."""
        with self._fixed_clock(FIXED_NOW):
            snap = self._build_real_like_bundle("lock_d2", days=2)
            lock_site = self.root / "site-lock"
            r1 = vpp.publish_snapshot(
                snap,
                stage_dir=self.stage_dir,
                site_dir=lock_site,
                out_dir=self.out_dir / "lock-1",
                slot="production",
            )
            self.assertTrue(r1["ok"], r1["gate"]["issues"])
            before_digests = vpp._directory_file_digests(lock_site / "current")
            before_state = (lock_site / vpp.RELEASE_STATE_FILENAME).read_bytes()

            with vpp.SingleWriterLock(lock_site / vpp.SITE_LOCK_FILENAME):
                with self.assertRaises(vpp.SiteLockBusyError):
                    vpp.publish_snapshot(
                        snap,
                        stage_dir=self.stage_dir,
                        site_dir=lock_site,
                        out_dir=self.out_dir / "lock-conflict",
                        slot="production",
                    )
                with self.assertRaises(vpp.SiteLockBusyError):
                    vpp.rollback_site(lock_site)
                with self.assertRaises(vpp.SiteLockBusyError):
                    vpp.recover_site_state(lock_site)

            self.assertEqual(vpp._directory_file_digests(lock_site / "current"), before_digests)
            self.assertEqual((lock_site / vpp.RELEASE_STATE_FILENAME).read_bytes(), before_state)

            # Once lock is released, publish proceeds normally
            r2 = vpp.publish_snapshot(
                snap,
                stage_dir=self.stage_dir,
                site_dir=lock_site,
                out_dir=self.out_dir / "lock-2",
                slot="production",
            )
            self.assertTrue(r2["ok"], r2["gate"]["issues"])

    def test_restart_recovery_repairs_interrupted_publish_states(self) -> None:
        """B2: Crash/restart recovery deterministically reconciles split-brain, missing current, and leftovers."""
        with self._fixed_clock(FIXED_NOW):
            snap = self._build_real_like_bundle("rec_d2", days=2)
            rec_site = self.root / "site-recover"
            r1 = vpp.publish_snapshot(
                snap,
                stage_dir=self.stage_dir,
                site_dir=rec_site,
                out_dir=self.out_dir / "rec-1",
                slot="production",
            )
            r2 = vpp.publish_snapshot(
                snap,
                stage_dir=self.stage_dir,
                site_dir=rec_site,
                out_dir=self.out_dir / "rec-2",
                slot="production",
            )
            self.assertTrue(r1["ok"] and r2["ok"])
            rel1_id = r1["publish"]["release_id"]
            rel2_id = r2["publish"]["release_id"]
            rel2_digests = vpp._directory_file_digests(rec_site / "releases" / rel2_id)

            # Scenario A: Simulated crash AFTER state committed to rel2, BEFORE current/ swapped (current still rel1)
            shutil.rmtree(rec_site / "current")
            shutil.copytree(rec_site / "releases" / rel1_id, rec_site / "current")
            shutil.copytree(rec_site / "releases" / rel2_id, rec_site / f".current-next-{rel2_id}")
            (rec_site / vpp.TX_JOURNAL_FILENAME).write_text(
                json.dumps({"action": "publish", "to_release_id": rel2_id}), encoding="utf-8"
            )

            res_a = vpp.recover_site_state(rec_site)
            self.assertTrue(res_a["ok"], res_a)
            self.assertTrue(res_a["recovered"])
            self.assertEqual(res_a["action"], "reconciled_current_to_state")
            self.assertEqual(res_a["current_release_id"], rel2_id)
            self.assertEqual(vpp._directory_file_digests(rec_site / "current"), rel2_digests)
            self.assertFalse((rec_site / vpp.TX_JOURNAL_FILENAME).exists())
            self.assertEqual(list(rec_site.glob(".current-*")), [])

            # Scenario B: Simulated crash mid-swap (current/ missing while state points to rel2)
            shutil.rmtree(rec_site / "current")
            shutil.copytree(rec_site / "releases" / rel1_id, rec_site / f".current-prev-{rel2_id}")
            res_b = vpp.recover_site_state(rec_site)
            self.assertTrue(res_b["ok"], res_b)
            self.assertTrue(res_b["recovered"])
            self.assertEqual(res_b["current_release_id"], rel2_id)
            self.assertEqual(vpp._directory_file_digests(rec_site / "current"), rel2_digests)

            # Scenario C: Simulated crash on brand-new site before release-state.json existed
            init_site = self.root / "site-recover-init"
            (init_site / "current").mkdir(parents=True)
            (init_site / "current" / "partial.tmp").write_text("partial", encoding="utf-8")
            (init_site / "releases" / ".rel-01.tmp").mkdir(parents=True)
            (init_site / vpp.TX_JOURNAL_FILENAME).write_text("{}", encoding="utf-8")
            res_c = vpp.recover_site_state(init_site)
            self.assertTrue(res_c["ok"], res_c)
            self.assertTrue(res_c["recovered"])
            self.assertEqual(res_c["action"], "cleaned_uncommitted_initial_publish")
            self.assertFalse((init_site / "current").exists())
            self.assertFalse((init_site / vpp.TX_JOURNAL_FILENAME).exists())

            # Scenario D: State points to corrupt target release while journal has valid old_state (rel1)
            rel1_state = {
                "schema_version": vpp.SCHEMA_VERSION,
                "slot": "production",
                "mode": "readonly_local",
                "batch_id": vpp.TARGET_BATCH_ID,
                "current_release_id": rel1_id,
                "previous_release_id": "",
                "updated_at": FIXED_NOW.isoformat(timespec="seconds"),
                "history": [],
            }
            (rec_site / vpp.TX_JOURNAL_FILENAME).write_text(
                json.dumps({"action": "publish", "old_state": rel1_state, "to_release_id": rel2_id}),
                encoding="utf-8",
            )
            shutil.rmtree(rec_site / "releases" / rel2_id)
            res_d = vpp.recover_site_state(rec_site)
            self.assertTrue(res_d["ok"], res_d)
            self.assertTrue(res_d["recovered"])
            self.assertEqual(res_d["action"], "rolled_back_to_journal_old_state")
            self.assertEqual(res_d["current_release_id"], rel1_id)
            st_d = json.loads((rec_site / vpp.RELEASE_STATE_FILENAME).read_text(encoding="utf-8"))
            cur_d = json.loads((rec_site / "current" / vpp.MANIFEST_FILENAME).read_text(encoding="utf-8"))
            self.assertEqual(st_d["current_release_id"], rel1_id)
            self.assertEqual(cur_d["release_id"], rel1_id)

    def test_missing_release_state_never_deletes_current_version(self) -> None:
        """Lost release-state.json must re-adopt the verifiable current release, not delete it."""
        site = self.site_dir
        with self._fixed_clock():
            res = vpp.publish_snapshot(
                self._build_bundle("lost-state", days=2),
                stage_dir=self.stage_dir,
                site_dir=site,
                out_dir=self.out_dir / "lost-state",
                slot="staging",
            )
        self.assertTrue(res["ok"], res["gate"]["issues"])
        rel_id = res["publish"]["release_id"]
        before = vpp._directory_file_digests(site / "current")
        (site / vpp.RELEASE_STATE_FILENAME).unlink()

        rec = vpp.recover_site_state(site)
        self.assertTrue(rec["ok"], rec)
        self.assertEqual(rec["current_release_id"], rel_id)
        self.assertEqual(vpp._directory_file_digests(site / "current"), before)
        state = json.loads((site / vpp.RELEASE_STATE_FILENAME).read_text(encoding="utf-8"))
        self.assertEqual((state["slot"], state["current_release_id"]), ("staging", rel_id))

        # Unidentifiable current while valid releases exist: refuse and keep everything
        (site / vpp.RELEASE_STATE_FILENAME).unlink()
        (site / "current" / vpp.MANIFEST_FILENAME).write_text("{", encoding="utf-8")
        bad = vpp.recover_site_state(site)
        self.assertFalse(bad["ok"])
        self.assertTrue((site / "current" / "progress.json").is_file())
        self.assertTrue((site / "releases" / rel_id).is_dir())

        # Half-swap with no current and no state: preserved previous copy is restored
        shutil.rmtree(site / "current")
        shutil.copytree(site / "releases" / rel_id, site / f".current-prev-{rel_id}")
        rec2 = vpp.recover_site_state(site)
        self.assertTrue(rec2["ok"], rec2)
        self.assertEqual(vpp._directory_file_digests(site / "current"), before)

    def test_reused_output_dir_allows_consecutive_day_publishes(self) -> None:
        cases = [
            ("staging", [(1, "2026-12-28T23:25:00+08:00"), (2, "2026-12-29T23:25:00+08:00"), (3, "2026-12-30T23:25:00+08:00")]),
            ("production", [(2, "2026-12-29T23:25:00+08:00"), (3, "2026-12-30T23:25:00+08:00")]),
        ]
        for slot, schedule in cases:
            site = self.root / f"site-{slot}"
            shared_out = self.out_dir / f"shared-{slot}"
            for n, clock_iso in schedule:
                clock = datetime.fromisoformat(clock_iso)
                bundle = (
                    self._build_bundle(f"reuse-{slot}-{n}", days=n)
                    if slot == "staging"
                    else self._build_real_like_bundle(f"reuse-{slot}-{n}", days=n)
                )
                with self._fixed_clock(clock):
                    res = vpp.publish_snapshot(
                        bundle,
                        stage_dir=self.stage_dir,
                        site_dir=site,
                        out_dir=shared_out,
                        slot=slot,
                        now=clock,
                    )
                self.assertTrue(res["ok"], f"{slot} day={n} failed: {res['gate']['issues']}")

    def test_cli_demo_end_to_end(self) -> None:
        """CLI --demo executes complete rehearsal and returns exit code 0."""
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = vpp.main(
                [
                    "--demo",
                    "--stage-dir",
                    str(self.stage_dir),
                    "--site-dir",
                    str(self.site_dir),
                    "--out-dir",
                    str(self.out_dir),
                ]
            )
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["ok"])
        self.assertTrue(all(payload["checks"].values()))
        self.assertTrue((self.out_dir / "publish-plan-report.json").is_file())
        self.assertTrue((self.out_dir / "publish-plan-report.md").is_file())


if __name__ == "__main__":
    unittest.main()
