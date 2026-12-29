import json
import os
import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import requests

from tools import paper_daily as daily, paper_forward as paper
from tools.splits import OhlcvBar

DAY = '2026-12-28'
PREV = '2026-12-25'
NOW = datetime.fromisoformat(DAY+'T21:10:00+08:00')
CODE = '510300'
OLD = [4.002, 4.026, 3.978, 3.978, 936467332]
NEW = [3.97, 3.985, 3.964, 3.971, 717073123]


def sample():
    return dict(version=1, source='sina_daily', anchor_day=PREV, day=DAY,
                captured_at=DAY+'T20:43:00+08:00', bars={CODE:[OLD[:], NEW[:]]})


class DailyTests(unittest.TestCase):
    def setUp(self):
        self.history = [OhlcvBar(CODE, PREV, *OLD, shares=800000)]
        self.feed = Mock()
        self.fetch = self.feed.fetch_recent_daily_qfq
        self.anchor = OhlcvBar(CODE, PREV, *OLD[:4], 936467300)
        self.today = OhlcvBar(CODE, DAY, *NEW[:4], 717073100)
        self.fetch.return_value = [self.anchor, self.today]
        get = patch('tools.paper_daily.requests.get', side_effect=AssertionError('unexpected network'))
        self.addCleanup(get.stop)
        self.get = get.start()

    def load(self, channel=None):
        return daily.complete_daily(self.history, DAY, NOW, self.feed, channel or {})

    def packet(self, data):
        with TemporaryDirectory() as folder:
            path = Path(folder)/'daily.json'
            path.write_text(json.dumps(data))
            with patch.object(os, "environ", dict(os.environ, PF_DAILY_CHANNEL=str(path))):
                return daily.read_channel(DAY, NOW)

    def test_channel_matches_raw_db_and_adds_no_shares(self):
        rows, src = self.load(self.packet(sample()))
        self.assertEqual(src, 'sina_channel')
        self.assertEqual(rows, self.history + [OhlcvBar(CODE, DAY, *NEW)])
        self.assertIsNone(rows[-1].shares)
        self.fetch.assert_not_called()
        self.history = rows
        self.assertEqual(self.load(), (rows,'history_readonly'))
        self.fetch.assert_not_called()

    def test_packet_rejects_stale_early_future_and_nonadjacent(self):
        for bad in [dict(day=PREV),dict(anchor_day='2026-12-24'),dict(version=2),
                    dict(captured_at=DAY+'T14:30:00+08:00'),dict(captured_at=DAY+'T22:00:00+08:00'),
                    dict(captured_at=DAY+'T19:30:00'),dict(bars={CODE:[OLD,NEW+[1]]})]:
            self.assertFalse(self.packet({**sample(),**bad}))
        self.assertFalse(self.packet({**sample(),'bars':{CODE:[OLD,NEW[:4]+[float('inf')]]}}))
        with self.assertRaises(RuntimeError):
            daily.complete_daily(self.history,DAY,NOW.replace(hour=14),self.feed,{})
        self.fetch.assert_not_called()

    def test_bad_packet_anchor_reverts_to_validated_tencent(self):
        for field in [0, 4]:
            data = sample()
            data['bars'][CODE][0][field] += 0.005 if field == 0 else 1
            rows, src = self.load(self.packet(data))
            self.assertEqual(src, 'tencent_qfq')
            self.assertEqual(rows[-1], self.today)

    def test_stale_tencent_or_transport_error_fetches_sina_in_shares(self):
        self.get.side_effect = None
        rows = [dict(zip(('day','open','high','low','close','volume'),map(str,[d,*r])))
                for d,r in [(PREV,OLD),(DAY,NEW),('2026-12-29',NEW)]]
        self.get.return_value.json.return_value = {'result':{'status':{'code':0},'data':rows}}
        for missing in ([self.anchor],[],requests.Timeout(), requests.ConnectionError()):
            self.fetch.side_effect = [missing]
            bars, src = self.load()
            self.assertEqual(src,'sina_daily')
            self.assertEqual(bars[-1],OhlcvBar(CODE,DAY,*NEW))
            self.assertEqual(self.get.call_args.kwargs['params']['scale'],240)
            self.assertEqual(self.get.call_args.kwargs['params']['symbol'],'sh510300')

    @patch('tools.paper_daily.time.sleep')
    def test_only_transient_backup_failure_retries(self, sleep):
        self.fetch.return_value = []
        response = Mock()
        rows = [dict(zip(('day','open','high','low','close','volume'),[d,*r]))
                for d,r in [(PREV,OLD),(DAY,NEW)]]
        response.json.return_value = {'result':{'status':{'code':0},'data':rows}}
        self.get.side_effect = [requests.ReadTimeout(),response]
        bars,src = self.load()
        sleep.assert_called_once_with(1)
        self.assertEqual((src,bars[-1].timestamp),('sina_daily',DAY))
        self.assertEqual(self.get.call_count,2)
        self.get.side_effect = requests.HTTPError('403')
        with self.assertRaises(RuntimeError):
            self.load()
        self.assertEqual(self.get.call_count,3)

    @patch('tools.paper_daily.time.sleep')
    def test_no_fake_close_on_data_conflict_or_both_unavailable(self, sleep):
        self.get.side_effect = requests.Timeout('private details')
        for bars in [[self.today], [self.anchor,self.today,self.today],
                     [self.anchor,OhlcvBar(CODE,DAY,1,1,1,1,100)],
                     [OhlcvBar(CODE,PREV,*OLD[:4],OLD[4]*100),self.today],
                     [self.anchor,OhlcvBar(CODE,DAY,*NEW[:4],0)],
                     [self.anchor,OhlcvBar('588170',DAY,*NEW)]]:
            self.fetch.return_value = bars
            with self.assertRaisesRegex(RuntimeError, '510300.*sina_daily') as err:
                self.load()
            self.assertNotIn('private details',str(err.exception))
            self.assertEqual(len(self.history),1)

    def test_complete_backup_requires_raw_anchor_and_no_missing_session(self):
        raw = OhlcvBar(CODE,DAY,*NEW)
        for prior in [self.anchor,OhlcvBar(CODE,PREV, *[p/2 for p in OLD[:4]],OLD[4])]:
            with self.assertRaises(ValueError):
                daily._join(self.history,[prior,raw],[DAY],adjusted=False)
        with self.assertRaises(ValueError):
            daily._join(self.history,[self.anchor,self.today],[DAY,'2026-12-29'],adjusted=True)

    def test_split_like_qfq_cannot_rescale_frozen_orders(self):
        self.fetch.return_value = [
            OhlcvBar(CODE,d,*[p/2 for p in r[:4]],r[4]) for d,r in ((PREV,OLD),(DAY,NEW))]
        with self.assertRaisesRegex(RuntimeError,'前复权锚点偏移'):
            self.load()
        self.get.assert_not_called()
        self.assertEqual(self.history[-1].close, OLD[3])

    def test_only_confirmed_halt_can_freeze_and_positive_volume_always_conflicts(self):
        self.get.side_effect = requests.HTTPError()
        self.fetch.return_value = []
        with patch.object(paper,'load_readonly_history',return_value=(self.history,[])), \
             patch.object(paper,'read_channel',return_value={}), \
             patch.object(paper,'FastMultiSourceFeed') as client:
            client.return_value.__enter__.return_value = self.feed
            params = dict(codes=[CODE],as_of_day=DAY,now=NOW,fetch=True,
                          policy_ctx_override=paper.ASharePolicyContext((),(),frozenset()))
            with self.assertRaises(RuntimeError):
                paper.build_market_snapshot(**params)
            params['suspended_by_day'] = {DAY:[CODE]}
            snap = paper.build_market_snapshot(**params)
            self.assertIsNone(snap.bar_for(CODE,DAY))  # never eligible for matching
            frozen = snap.bars_by_code[CODE][-1]
            self.assertEqual((frozen.timestamp,frozen.volume,frozen.close),(DAY,0,OLD[3]))
            self.fetch.return_value = [self.anchor,self.today]
            with self.assertRaisesRegex(RuntimeError,'停牌'):
                paper.build_market_snapshot(**params)

    @patch('tools.paper_daily.time.sleep')
    def test_shared_snapshot_does_not_mask_second_failure_and_offline_never_fetches(self, sleep):
        def base(code, **kwargs):
            return [OhlcvBar(code, PREV, *OLD)], []
        with patch.object(paper,'load_readonly_history',side_effect=base), \
             patch.object(paper,'read_channel',return_value={}) as channel, \
             patch.object(paper,'FastMultiSourceFeed') as client:
            client.return_value.__enter__.return_value = self.feed
            self.fetch.return_value = []
            self.get.side_effect = requests.Timeout()
            with self.assertRaisesRegex(RuntimeError,'510300.*588170'):
                paper._load_bars_for_codes([CODE,'588170'],through_day=DAY,now=NOW,fetch=True)
            channel.assert_called_once()
            self.assertEqual(self.fetch.call_count,2)
            rows,_ = paper._load_bars_for_codes([CODE],through_day=DAY,now=NOW,fetch=False)
            self.assertEqual(rows[CODE][-1].timestamp,PREV)
            channel.assert_called_once()
            client.assert_called_once()
