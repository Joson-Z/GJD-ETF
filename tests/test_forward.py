import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tools.forward import track, sessions


class ForwardTest(unittest.TestCase):
    def test_first_seen_and_settlement(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'test.sqlite'
            day = '2026-12-11'
            days = [str(i) for i in range(121)] + [day]
            rules = {key:dict(version=1) for key in ('R001','R002')}
            row = dict(u=[1]*130,p=[100]*130,study=dict(sync=[[day]],abnormal=[]))
            def run(d, hour=20):
                return track(path,days,{'test':row},rules,'digest',datetime.fromisoformat(d).replace(hour=hour))
            self.assertIn('已登记 0 天',run(day,15))
            self.assertIn('已登记 0 天',run('2026-12-12'))
            self.assertIn('信号 1 条',run(day))
            row['study']=dict(sync=[],abnormal=[[day]])
            self.assertIn('R002',run(day))
            future=sessions(day)
            self.assertEqual(future[0],'2026-12-14')
            days.append(future[0])
            run(days[-1])
            row['p'][122]=999
            days.extend(future[1:-1])
            self.assertIn('已到期 0 条',run(days[-1]))
            days.append(future[-1])
            row['p'][127]=103
            self.assertIn('+3.00%',run(days[-1]))
            row['p'][127]=70
            self.assertIn('+3.00%',run(days[-1]))
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute('select count(*) from observations').fetchone()[0],8)
