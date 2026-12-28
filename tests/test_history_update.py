import sqlite3
import unittest
from unittest.mock import patch
from tempfile import TemporaryDirectory
from pathlib import Path
from tools.dashboard import watch_series
from tools.history import ROOT, check_latest
from tools.trends import returns


class HistoryTests(unittest.TestCase):
    def test_watch_aligns_missing_sessions_and_does_not_fill_units(self):
        with TemporaryDirectory() as folder, patch('tools.dashboard.ROOT',Path(folder)):
            root=Path(folder)
            (root/'data').mkdir()
            (root/'monitor.toml').write_text('[groups]\nexample=["588170"]',encoding='utf8')
            db=sqlite3.connect(root/'data/history.sqlite')
            try:
                db.executescript("""
                    CREATE TABLE daily(symbol,day,close,volume);
                    CREATE TABLE units(code,day,shares);
                    INSERT INTO daily VALUES('sh588170','2026-12-11',1,100),
                        ('sh588170','2026-12-15',2,150),('sh588170','2026-12-16',3,200);
                    INSERT INTO units VALUES('588170','2026-12-11',500);
                """)
            finally:
                db.close()
            result=watch_series(['2026-12-11','2026-12-14','2026-12-15'])
            self.assertEqual(result['588170']['rows'],[[1,100,500],None,[2,150,None]])

    def test_weekend_publication(self):
        days = ["2026-12-11", "2026-12-14"]
        self.assertEqual(returns(days, [100, 103], "2026-12-12"), [3, None, None, None])

    def test_stale_data(self):
        with sqlite3.connect(":memory:") as db:
            db.executescript("create table daily(symbol,day);create table units(code,day,shares);")
            with self.assertRaisesRegex(RuntimeError, "2026-12-11"):
                check_latest(db, "2026-12-13")

    def test_local_archive(self):
        path = ROOT / 'data/history.sqlite'
        if not path.exists():
            self.skipTest('local archive missing')
        with sqlite3.connect(path.as_uri()+'?mode=ro', uri=True) as db:
            self.assertEqual(check_latest(db, '2026-12-13'), '2026-12-11')
