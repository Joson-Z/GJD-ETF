import os
import sqlite3
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from etf_monitor import outlook, qq
from etf_monitor.core import Settings, at, SHANGHAI, WINDOWS
from tools.outlook_research import breadth, flags, contrast, BROAD


class StudyTests(unittest.TestCase):
    def test_missing_holdout_and_threshold(self):
        rows=[[100-i, 1, 100+i] for i in range(6)]
        self.assertIsNone(flags(rows,1)[0])
        self.assertTrue(flags(rows,1)[3])
        self.assertTrue(flags(rows,5)[2])
        self.assertIsNone(flags(rows,5)[6])
        rows[3]=None
        self.assertIsNone(flags(rows,5)[0])

    def test_windows_are_disjoint_across_groups_and_use_lagged_close(self):
        rows=[[100+i,1,1] for i in range(21)]
        result=contrast(rows,[i%2==0 for i in range(21)],horizon=4,lag=1)
        self.assertEqual(result['events'],[(0,1,5,True),(5,6,10,False),
                                           (10,11,15,True),(15,16,20,False)])
        self.assertEqual(result['case'][0],2)
        rows[2]=None
        self.assertNotEqual(contrast(rows,[True]*21)['events'][0][0],0)

    def test_breadth_holds_out_latest_day(self):
        rows=[[100+i,0,0] for i in range(15)]
        a=breadth(dict.fromkeys(BROAD,rows))
        rows[-1][0]=93
        self.assertEqual(breadth(dict.fromkeys(BROAD,rows)),a)
        self.assertEqual(a['baseline'][:2],[12,12])


class BriefTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.settings=Settings.load('monitor.toml',str(self.root/'db'))
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript('CREATE TABLE bars(provider,code,ended,close); CREATE TABLE trade_days(day);')
        self.day=date(2026,12,18)
        self.hist=[self.day-timedelta(days=i) for i in (1,2,3,4,7,8)]
        for d in [self.day,*self.hist]:
            for c in (*BROAD,'588170','515980'):
                self.db.execute('INSERT INTO bars VALUES(?,?,?,?)',('sina',c,at(d,'15:00').isoformat(),100))
        self.raw='机构披露\n公告覆盖受限｜来源\n\n南向资金（港股通）\n数据日 12-17｜南向合计 +1 亿港元\n私人细节'

    def test_missing_and_previous_snapshot_do_not_imply_inflows(self):
        def render(slot, packet=None):
            return outlook.view(self.db,self.settings,self.day,slot,self.hist,self.raw,packet)

        for slot, stamp in [('09:00','12-17'), ('15:00','12-18')]:
            brief = render(slot)
            self.assertIn(stamp+' 份额快照未就绪',brief)
            self.assertNotIn('扩份仍跌',brief)
            self.assertIn('② 看设备能否收在 100.000',brief)

        packet = dict(day='2026-12-17',start='2021-12-13',
                      broad=dict(groups=[[0,0,None]]*4),
                      focus=dict(rates=[1],last='-',study=[dict(now=False)]))
        self.assertIn('12-17 设备下跌，份额 +1.00%',render('09:00',packet))
        close = render('15:00',packet)
        self.assertIn('12-18 份额尚未核齐，最近快照为 12-17',close)
        self.assertNotIn('设备下跌',close)
        packet['focus']['rates'] = [None]
        self.assertIn('暂停判断',render('09:00',packet))
        self.db.execute("DELETE FROM bars WHERE code='588170'")
        self.assertIn('② 等设备收盘价补齐',render('15:00'))

    def test_replay_qq_keeps_full_archive_and_does_not_resend_details(self):
        bot=qq.QQBot('123','fixture',self.root/'unused')
        for slot in WINDOWS:
            m=outlook.attach(self.db,self.settings,self.day,slot,self.hist,self.raw)
            self.assertTrue(m.endswith(self.raw))
            self.assertEqual(m,outlook.attach(self.db,self.settings,self.day,slot,self.hist,m))
            brief=outlook.extract(m)
            self.assertIn('公告覆盖不全',brief)
            self.assertNotIn('私人细节',brief)
            if slot=='15:00':
                self.assertIn('12-21 周一',brief)
            elif slot=='09:00':
                self.assertIn('南向合计',brief)
                self.assertIn('12-17 15:00',brief)
            else:
                self.assertIn('宽基数据未齐',brief)
                self.assertNotIn('次日 510300',brief)
            with patch.object(bot,'recipient',return_value='offline'), patch.object(
                 bot,'authorization',return_value='fixture'),patch.object(
                 bot,'_request',return_value={'id':'fixture'}) as api:
                bot.send('国家队 ETF 简报｜测试',m)
                self.assertEqual(api.call_args.kwargs['json']['content'],'国家队 ETF 简报｜测试\n\n'+brief)

    def test_future_snapshot_and_malformed_input(self):
        path=self.root/outlook.FILE
        path.write_text('{"day":"2026-12-17","focus":{"code":"588170"},"version":1}')
        cutoff=at(self.day,'09:00')
        ts=cutoff.replace(tzinfo=SHANGHAI).timestamp()
        os.utime(path,(ts+1,ts+1))
        self.assertIsNone(outlook.read_packet(path,cutoff,self.hist))
        os.utime(path,(ts-1,ts-1))
        self.assertIsNotNone(outlook.read_packet(path,cutoff,self.hist))
        self.assertIsNone(outlook.read_packet(path,cutoff,[]))
        path.write_text('broken')
        self.assertIsNone(outlook.read_packet(path,cutoff,self.hist))

    def test_holiday_and_uncovered_year(self):
        self.assertEqual(outlook.following(self.db,self.settings,date(2026,9,30)),date(2026,10,8))
        self.assertEqual(outlook.following(self.db,self.settings,date(2026,12,31)),date(2027,1,4))
        self.assertEqual(outlook.following(self.db,self.settings,date(2027,2,4)),date(2027,2,15))
        self.assertIsNone(outlook.following(self.db,self.settings,date(2027,12,31)))
