"""Offline crash injection for the release coordinator. No Docker or network required."""
from contextlib import ExitStack
from datetime import date, datetime, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from deploy import refresh as worker
from etf_monitor.calendar import archive_session, CalendarUnavailable, OFFICIAL
from tools import cloud_collect, guanchao_daily as daily, history
from tools.outlook_sync import validate_breadth


class Interrupted(BaseException):
    pass


DAY = '2026-12-18'
SLOT = '20261221previous'


def page(day):
    return ('<title>Test</title>const B='+json.dumps({'days':[day]})).encode()


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(TemporaryDirectory()))
        self.site = self.root/'site'
        self.site.mkdir()
        self.index = self.site/'index.html'
        self.index.write_bytes(page('2026-12-17'))
        self.target = self.root/'build-20261221-083000'
        self.target.mkdir()
        self.version = (DAY,page(DAY),b'packet')
        self.packet = '2026-12-17'
        self.current = 'old'
        self.stop = None
        self.writes = 0
        stack.enter_context(patch.multiple(worker,ROOT=self.root,SITE=self.site,
            anonymous=lambda:None, snapshot_day=lambda:self.packet,
            validate=lambda target:self.version,install=self.install,
            run=self.run_command,switch=self.switch))

    def interrupt(self,point):
        if self.stop==point:
            self.stop=None
            raise Interrupted()

    def install(self,path):
        self.interrupt('pending')
        self.index.write_bytes(path.read_bytes())
        self.interrupt('page')

    def run_command(self,*args,data):
        self.assertEqual(args[:2],('docker','exec'))
        if self.packet!=DAY:
            self.writes+=1
            self.packet=DAY
        self.interrupt('snapshot')
        return hashlib.sha256(data).hexdigest()[:12].encode()

    def switch(self,target):
        self.current=target.name
        self.interrupt('current')

    def crash(self,point):
        self.stop=point
        with self.assertRaises(Interrupted):
            worker.commit(self.target,self.version,SLOT)
        self.assertTrue((self.root/'pending').exists())

    def check_recovery(self,point):
        self.crash(point)
        if point!='current':
            self.assertEqual(self.current,'old')
        self.assertTrue(worker.recover(SLOT))
        self.assertEqual(self.current,self.target.name)
        self.assertEqual(self.index.read_bytes(),page(DAY))
        self.assertEqual(self.packet,DAY)
        self.assertEqual(self.writes,1)
        self.assertFalse(worker.recover(SLOT))

    def test_after_pending(self):
        self.check_recovery('pending')

    def test_after_page(self):
        self.check_recovery('page')

    def test_after_snapshot(self):
        self.check_recovery('snapshot')

    def test_after_current(self):
        self.check_recovery('current')

    def test_newer_page_never_replayed(self):
        self.crash('pending')
        self.index.write_bytes(page('2026-12-21'))
        self.assertFalse(worker.recover(SLOT))
        self.assertEqual(worker.page_day(self.index.read_bytes()),'2026-12-21')
        self.assertFalse((self.root/'pending').exists())

    def test_newer_packet_never_replayed(self):
        self.crash('pending')
        self.packet='2026-12-21'
        self.assertFalse(worker.recover(SLOT))
        self.assertEqual(self.current,'old')

    def test_old_pending_does_not_block_collect(self):
        for text in (SLOT,'{','{}'):
            (self.root/'pending').write_text(text)
            with patch.object(worker,'clean_collectors'),patch.object(worker,'refresh') as run,patch.object(worker,'status'):
                worker.execute()
                run.assert_called_once()
        self.assertEqual(len(list(self.root.glob('rejected-*'))),3)

    def test_next_period_collects_without_replay(self):
        self.crash('pending')
        self.assertFalse(worker.recover('20261221update'))
        self.assertEqual(self.writes,0)

    def test_failed_collection_visible(self):
        with patch.object(worker,'clean_collectors'),patch.object(worker,'refresh',side_effect=ValueError),patch.object(worker,'status') as status:
            with self.assertRaises(ValueError):
                worker.execute()
            self.assertEqual(status.call_args.args[0],'blocked')
            self.assertEqual(self.current,'old')

    def test_only_owned_container_is_cleaned(self):
        cid='c'*64
        with patch.object(worker,'run',side_effect=[cid.encode(),b'',b'']) as ps,patch.object(worker.subprocess,'run') as run:
            worker.clean_collectors()
            self.assertIn('label='+worker.LABEL,ps.call_args_list[0].args)
            self.assertEqual(run.call_args.args[0][-1],cid)

    def test_legacy_name_requires_matching_private_mount(self):
        cid='a'*64
        for folder in [self.root, self.root/'unrelated']:
            info=f'/guanchao-collect gjd-etf-monitor:latest {folder}/tmp123/build:/work'
            responses=[b'',cid.encode(),info.encode(),cid.encode(),b'']
            with patch.object(worker,'run',side_effect=responses) as ps,patch.object(worker.subprocess,'run') as run:
                worker.clean_collectors()
                if folder==self.root:
                    self.assertEqual(ps.call_args.args,('docker','rm',cid))
                else:
                    run.assert_not_called()


class IntegrityTests(unittest.TestCase):
    def test_stale_details_even_if_matching_disk(self):
        with TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'dist').mkdir()
            pages={}
            for key in worker.DYNAMIC|worker.ARCHIVE:
                pages[key]=f'<h1>起始 至 {DAY}</h1>'+json.dumps({'days':[DAY]})
            def write():
                for k,text in pages.items():
                    name='guanchao.html' if k=='case' else f'guanchao-{k}.html'
                    (root/'dist'/name).write_text(text,encoding='utf8')
            bundle=dict(pages=pages,days=[DAY])
            write()
            worker.validate_pages(bundle,root)
            for key in ('history','daily','timeline','study','trends','features'):
                original=pages[key]
                pages[key]=original.replace(DAY,'2026-12-17')
                write()
                with self.assertRaisesRegex(ValueError,'stale detail'):
                    worker.validate_pages(bundle,root)
                pages[key]=original

    def test_empty_and_invalid_groups(self):
        base=[4,4,0.1]
        valid=[[1,1,0.1]]*4
        validate_breadth(dict(groups=valid,baseline=base))
        for rows in ([],valid[:3],[[1,2,0.1]]*4,[[1,1,float('nan')]]*4,[[1,0,0]]*4):
            with self.assertRaises(ValueError):
                validate_breadth(dict(groups=rows,baseline=base))

    def test_previous_excludes_full_close(self):
        rows=[dict(day=d+' '+t,close=100) for d in (DAY,'2026-12-21') for t in daily.CLOCK]
        self.assertEqual(max(daily.sessions(rows,'close')),'2026-12-21')
        self.assertEqual(max(daily.sessions(rows,'close',DAY)),DAY)

    def test_previous_after_close_and_evening_agree(self):
        days=[date(2026,12,21)-timedelta(days=i) for i in range(31)]
        rows=[dict(day=f'{d} {t}',close=100,amount=1)
              for d in days if d.weekday()<5 for t in daily.CLOCK]
        def data(symbol):
            return rows
        with patch.object(daily,'fetch',data),patch('tools.paths.write_dist') as output,patch.object(history,'update') as update:
            for mode,now in [('update',datetime(2026,12,18,20,30)),
                             ('previous',datetime(2026,12,21,8,30)),
                             ('previous',datetime(2026,12,21,15,0)),
                             ('previous',datetime(2026,12,21,15,59))]:
                cloud_collect.collect(mode,now)
                html=output.call_args.args[1]
                batch=json.JSONDecoder().raw_decode(html.split('const data=',1)[1])[0]
                self.assertEqual(batch['days'][0],DAY)
                self.assertEqual(update.call_args.kwargs['end_day'],DAY)
                self.assertTrue(all(max(s)==DAY for s in batch['series'].values()))

    def test_year_boundary(self):
        self.assertEqual(archive_session(date(2026,10,7)),date(2026,9,30))
        with patch.dict(OFFICIAL,{2026:()},clear=True):
            with self.assertLogs('etf_monitor.calendar',level='WARNING'):
                self.assertEqual(archive_session(date(2026,12,31),warn=True),date(2026,12,31))
            with self.assertRaises(CalendarUnavailable):
                daily.analyze({'2027-01-05':[]},{},dict(history_days=1))
            with self.assertRaises(CalendarUnavailable):
                history.check_latest(None,'2027-01-04')
            # Synthetic coverage, not a claim about exchange announcements.
            with patch.dict(OFFICIAL,{2027:('01-01',)}):
                self.assertEqual(archive_session(date(2027,1,3)),date(2026,12,31))
                self.assertEqual(archive_session(date(2027,1,4)),date(2027,1,4))

    def test_single_day_repair_keeps_other_rows(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("create table daily(symbol,day,close);create table units(code,day,shares);")
        db.executemany('insert into daily values(?,?,1)',[('sz159919',DAY),('sz159922',DAY)])
        db.execute('insert into units values(?,?,8)',('159922',DAY))
        with patch.object(history,'codes',{'159919','159922'}),patch.object(history,'SYMBOLS',{}),patch.object(history,'safe',return_value=[
            ('159919',DAY,5),('159922',DAY,99),('159919','2026-12-21',10)]) as fetch:
            history.repair_session(db,DAY)
            fetch.assert_called_once_with((history.sz,(DAY,DAY)))
        self.assertEqual(db.execute('select shares from units order by code').fetchall(),[(5,),(8,)])
