import csv
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from tools import q007_history_stage as stage


class Q007HistoryStageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.source, self.output = root / "input.sqlite", root / "out"
        with closing(sqlite3.connect(self.source)) as db:
            db.executescript("""
                CREATE TABLE daily(symbol,day,open,high,low,close,volume);
                INSERT INTO daily VALUES
                    ('sh000300','2022-01-04',1,2,1,2,10),
                    ('sh000300','2022-01-05',1,2,1,2,10),
                    ('sh510300','2021-12-31',1,2,1,2,10),
                    ('sh510300','2022-01-04',1,2,1,2,10),
                    ('sz159338','2022-01-04',1,2,1,2,10),
                    ('sh512800','2022-01-04',1,2,1,2,10);
                CREATE TABLE units(code,day,shares,source,available_at);
                INSERT INTO units VALUES
                    ('510300','2022-01-04',120,'fixture','2022-01-05T08:00:00+08:00'),
                    ('510300','2022-01-05',125,'fixture','2022-01-05T08:00:00');
                CREATE TABLE unit_nav(code,day,nav,first_seen,source);
                INSERT INTO unit_nav VALUES
                    ('510300','2022-01-04',2,'2026-12-14T08:00:00+08:00','fixture');
            """)

    def test_real_contract_checks_and_provenance(self):
        digest = stage.q.sha256_file(self.source)
        report = stage.build_stage(self.source, self.output)
        self.assertEqual(digest, stage.q.sha256_file(self.source))
        self.assertFalse(report["matches_registered_history"])
        self.assertFalse(report["ready_for_full_q007_backtest"])
        self.assertEqual(report["missing_p0_bars"], stage.P0)
        self.assertEqual(report["codes_with_bars"], ["159338", "510300"])
        self.assertEqual(report["counts"]["daily"], 4)
        with (self.output / "coverage.csv").open(encoding="utf-8-sig") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), len(stage.POOL) * 5)
        first = next(r for r in rows if r["code"] == "510300" and r["year"] == "2022")
        self.assertEqual(first["daily_gap"], "1")
        self.assertEqual(first["units_provenance"], "1")
        self.assertEqual(first["unit_nav_ext_provenance"], "0")
        self.assertEqual(first["amount"], "0")
        with closing(stage.q._open_readonly_db(self.output / "history-stage.sqlite")) as db:
            self.assertEqual(db.execute("SELECT unit_nav,cum_nav,available_at FROM unit_nav_ext").fetchone(),
                             (2, None, None))

    def test_idempotent_fresh_runs_no_overwrite(self):
        report = stage.build_stage(self.source, self.output)
        with self.assertRaises(FileExistsError):
            stage.build_stage(self.source, self.output)
        self.assertEqual(report, stage.build_stage(self.source, self.output.with_name("second")))

    def test_short_reference_cannot_hide_missing_frozen_period(self):
        days = stage.open_sessions_between("2025-12-25", "2026-12-25")
        self.assertEqual(len(days), 242)
        with closing(sqlite3.connect(self.source)) as db, db:
            db.executemany("INSERT INTO daily VALUES(?,?,1,2,1,2,10)",
                           [(symbol, d) for d in days[:60] for symbol in ("sh000300", "sh510300")])
        report = stage.build_stage(self.source, self.output)
        stress = report["calendar_diagnostics"]["stress"]
        self.assertEqual(stress["expected_sessions_in_checked_years"], len(days))
        self.assertEqual(stress["reference_sessions"], 60)
        self.assertEqual(stress["missing_reference_dates"], days[60:])
        self.assertEqual(stress["candidate_bar_sessions"]["510300"], 60)
        self.assertEqual(stress["candidate_bar_sessions"]["511360"], 0)

    def test_unknown_calendar_years_not_inferred_from_reference(self):
        with patch.object(stage, "official_days", return_value={2025: set()}):
            diag = stage.build_stage(self.source, self.output)["calendar_diagnostics"]
        self.assertEqual(diag["historical"]["unverified_years"], [2022, 2023, 2024])
        self.assertEqual(diag["historical"]["checked_years"], [2025])
        self.assertEqual(diag["stress"]["unverified_years"], [2026])
        self.assertTrue(all(d.startswith("2025-") for d in diag["historical"]["missing_reference_dates"]))

    def test_static_contract_success_is_never_decision_time_validation(self):
        gate = {"missing_buckets": [], "ready_for_full_q007_backtest": True}
        with patch.object(stage.q, "validate_q007_universe_coverage", return_value=gate):
            report = stage.build_stage(self.source, self.output)
        self.assertTrue(report["static_contracts_satisfied"])
        self.assertFalse(report["point_in_time_verified"])
        self.assertFalse(report["ready_for_full_q007_backtest"])

    def test_drift_or_missing_reference_cannot_publish(self):
        with patch.object(stage, "FROZEN_V2", "wrong"), self.assertRaises(ValueError):
            stage.build_stage(self.source, self.output)
        self.assertFalse(self.output.exists())
        with closing(sqlite3.connect(self.source)) as db, db:
            db.execute("DELETE FROM daily WHERE symbol='sh000300'")
        with self.assertRaisesRegex(ValueError, "reference"):
            stage.build_stage(self.source, self.output)
        self.assertFalse((self.output / "manifest.json").exists())

    def test_unstable_source_denies_manifest(self):
        with patch.object(stage, "snapshot_hash", side_effect=["a", "b"]), self.assertRaisesRegex(
            ValueError, "changed"
        ):
            stage.build_stage(self.source, self.output)
        self.assertFalse((self.output / "manifest.json").exists())
