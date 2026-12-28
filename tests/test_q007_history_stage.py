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
