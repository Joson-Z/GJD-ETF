import json
import sqlite3
import tempfile
import unittest
import zlib
from contextlib import closing
from pathlib import Path
from tools.research_archive import config, save


class ArchiveTest(unittest.TestCase):
    def test_version_and_snapshot(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'test.sqlite'
            rules = config()
            def run():
                return save(path,rules,json.dumps(rules),'2026-12-11',{})
            first = run()
            self.assertEqual(first,run())
            rules['R001']['declines'] += 1
            with self.assertRaises(ValueError):
                run()
            rules['R001']['version'] += 1
            self.assertEqual(len(run()),2)
            with closing(sqlite3.connect(path)) as db:
                blob = db.execute('select payload from snapshots where hash=?',(first[0][-1],)).fetchone()[0]
                self.assertEqual(json.loads(zlib.decompress(blob)),config())
