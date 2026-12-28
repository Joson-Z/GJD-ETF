"""The host may export validated OHLCV only, even when the collector failed."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from deploy import daily_channel as channel


DAY = '2026-12-28'
ANCHOR = '2026-12-25'
NOW = datetime(2026, 12, 28, 20, 50, tzinfo=channel.BEIJING)


class DailyChannelTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.current = self.root / 'current'
        self.candidate = self.root / 'candidate'
        self.path = self.root / 'daily-channel/daily.json'
        for build in (self.current, self.candidate):
            (build / 'data').mkdir(parents=True)
            with closing(sqlite3.connect(build / 'data/history.sqlite')) as db, db:
                db.executescript("""
                    CREATE TABLE daily(symbol,day,open,high,low,close,volume,PRIMARY KEY(symbol,day));
                    CREATE TABLE units(code,day,shares);
                    INSERT INTO units VALUES('510300','2026-12-28',1234567);
                    CREATE TABLE articles(url);
                    INSERT INTO articles VALUES('private');
                """)
                for code in ('000300', *channel.CODES, '510500'):
                    db.execute("INSERT INTO daily VALUES(?,?,1,2,1,2,1000)", ('sh'+code, ANCHOR))
                    if build == self.candidate:
                        db.execute("INSERT INTO daily VALUES(?,?,2,3,1,2.5,2000)", ('sh'+code, DAY))
        self.db = self.candidate / 'data/history.sqlite'

    def run_publish(self, now=NOW):
        return channel.publish_daily(self.candidate, self.current, self.root, now)

    def edit(self, sql, params=()):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute(sql, params)

    def test_output_is_restricted_readonly_and_repeat_preserves_timestamp(self):
        self.edit("UPDATE daily SET open=NULL,volume=NULL WHERE symbol='sh000300'")
        inputs = {p: p.read_bytes() for p in self.root.rglob('history.sqlite')}
        self.assertTrue(self.run_publish(NOW.astimezone(timezone.utc)))
        packet = json.loads(self.path.read_bytes())
        self.assertEqual(packet, dict(
            version=1, source='sina_daily', day=DAY, anchor_day=ANCHOR,
            captured_at=NOW.isoformat(timespec='seconds'),
            bars={c: [[1,2,1,2,1000], [2,3,1,2.5,2000]]
                  for c in ['510300','512480','515980','562500','588170']}))
        with patch.object(channel.os, 'replace') as replace:
            self.assertTrue(self.run_publish(NOW + timedelta(hours=12)))
            replace.assert_not_called()
        for path, data in inputs.items():
            self.assertEqual(path.read_bytes(), data)

    def test_rejects_premature_stale_and_ambiguous_clock(self):
        for now in [NOW.replace(hour=15), NOW + timedelta(days=1), NOW.replace(tzinfo=None)]:
            with self.subTest(now=now):
                self.assertFalse(self.run_publish(now))
        self.assertFalse(self.path.exists())

    def test_rejects_incomplete_and_misaligned_dates(self):
        old = self.db.read_bytes()
        for sql in [
            "DELETE FROM daily WHERE symbol='sh000300' AND day='2026-12-28'",
            "DELETE FROM daily WHERE symbol='sh562500' AND day='2026-12-28'",
            "UPDATE daily SET day='2026-12-29' WHERE day='2026-12-28'",
            "UPDATE daily SET day='2026-12-24' WHERE symbol='sh000300' AND day='2026-12-25'",
            "UPDATE daily SET volume=999 WHERE symbol='sh510300' AND day='2026-12-25'",
        ]:
            with self.subTest(sql=sql):
                self.db.write_bytes(old)
                self.edit(sql)
                self.assertFalse(self.run_publish())
        self.assertFalse(self.path.exists())

    def test_rejects_suspensions_and_malformed_ohlcv(self):
        old = self.db.read_bytes()
        for field,value in [('low',2.1),('open',4),('high',1.9),('close',0),('close',None),
                            ('volume',0),('volume','2000'),('volume',1.5),('high',float('inf'))]:
            with self.subTest(field=field, value=value):
                self.db.write_bytes(old)
                self.edit(f"UPDATE daily SET {field}=? WHERE symbol='sh512480' AND day=?", (value, DAY))
                self.assertFalse(self.run_publish())
        self.assertFalse(self.path.exists())

    def test_untrusted_input_and_publish_failure_preserve_old_channel(self):
        self.assertTrue(self.run_publish())
        packet = json.loads(self.path.read_bytes())
        packet['day'] = ANCHOR
        packet['anchor_day'] = '2026-12-24'
        prior = json.dumps(packet).encode()
        self.path.write_bytes(prior)
        with patch.object(channel, 'MAX_DB_BYTES', self.db.stat().st_size - 1):
            self.assertFalse(self.run_publish())
        with patch.object(channel.os, 'replace', side_effect=OSError()):
            self.assertFalse(self.run_publish())
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])
        Path(str(self.db) + '-wal').touch()
        self.assertFalse(self.run_publish())
        self.assertEqual(self.path.read_bytes(), prior)

    def test_same_day_conflict_preserves_first_observation(self):
        self.assertTrue(self.run_publish())
        prior = self.path.read_bytes()
        self.edit("UPDATE daily SET volume=2100 WHERE day=?", (DAY,))
        self.assertFalse(self.run_publish(NOW + timedelta(minutes=15)))
        self.assertEqual(self.path.read_bytes(), prior)

    @unittest.skipUnless(os.name == 'posix', 'Linux worker path guards')
    def test_refuses_linked_input_and_output(self):
        original = self.db.rename(self.root / 'outside.sqlite')
        self.db.symlink_to(original)
        self.assertFalse(self.run_publish())
        self.db.unlink()
        original.rename(self.db)
        outside = self.root / 'outside'
        outside.mkdir()
        self.path.parent.symlink_to(outside, target_is_directory=True)
        self.assertFalse(self.run_publish())
        self.assertEqual(list(outside.iterdir()), [])
