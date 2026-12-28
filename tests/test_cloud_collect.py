import unittest
from datetime import datetime
from unittest.mock import Mock, patch

import requests

from tools import cloud_collect


class CloudCollectTests(unittest.TestCase):
    def test_probe_needs_both_markets_and_exact_date(self):
        day = '2026-12-25'
        now = datetime(2026,12,26,7,30)
        history = cloud_collect.history
        with patch.object(history,'codes',{'510300','159919'}), \
             patch.object(history,'sh',return_value=[]) as sh, \
             patch.object(history,'sz',return_value=[]) as sz, \
             patch.object(history,'update') as update:
            with self.assertRaises(history.UnitsPending):
                cloud_collect.probe(day, now)
            sh.return_value = [('510300',day,123), ('159919',day,42)]
            for rows in [[], [('159919','2026-12-24',9)], [('159919',day,0)],
                         [('159919',day,2),('159919',day,3)]]:
                sz.return_value = rows
                with self.assertRaises(history.UnitsPending):
                    cloud_collect.probe(day, now)
            sz.return_value = [('159919',day,456)]
            cloud_collect.probe(day, now)
            sh.assert_called_with(day)
            sz.assert_called_with((day,day))
            with self.assertRaises(ValueError):
                cloud_collect.probe(day, now.replace(hour=20))
            update.assert_not_called()

    @patch('tools.cloud_collect.time.sleep')
    def test_probe_retries_read_timeout(self, sleep):
        day = '2026-12-25'
        history = cloud_collect.history
        with patch.object(history,'codes',{'510300'}), \
             patch.object(history,'sh',autospec=True,side_effect=[
                 requests.ConnectionError('read timeout'), [('510300',day,12)]]) as sh, \
             patch.object(history,'sz',return_value=[]):
            cloud_collect.probe(day,datetime(2026,12,25,21,5))
            self.assertEqual(sh.call_count,2)
            sleep.assert_called_once_with(1)

    def test_exit_75_only_for_missing_units(self):
        with patch.object(cloud_collect,'collect') as collect:
            collect.side_effect = cloud_collect.history.UnitsPending('late')
            self.assertEqual(cloud_collect.main(['update']),75)
            collect.side_effect = RuntimeError('other')
            with self.assertRaises(RuntimeError):
                cloud_collect.main(['previous'])
        with patch.object(cloud_collect,'probe') as probe:
            self.assertEqual(cloud_collect.main(['probe','2026-12-25']),0)
            probe.side_effect = requests.Timeout()
            with self.assertRaises(requests.Timeout):
                cloud_collect.main(['probe','2026-12-25'])

    @patch('tools.cloud_collect.time.sleep')
    def test_retry_transient_errors_only(self, sleep):
        fetch = Mock(side_effect=[requests.Timeout(),requests.ConnectionError(),42])
        fetch.__name__ = 'sample'
        self.assertEqual(cloud_collect.retry(fetch)('ETF'),42)
        self.assertEqual(fetch.call_count,3)
        self.assertEqual(sleep.call_count,2)
        fetch.side_effect = ValueError('invalid data')
        with self.assertRaises(ValueError):
            cloud_collect.retry(fetch)('ETF')
        self.assertEqual(fetch.call_count,4)

    @patch('tools.cloud_collect.history.update')
    @patch('tools.cloud_collect.guanchao_daily.refresh')
    def test_modes_and_failure(self, daily, update):
        now = datetime(2026,12,21,15,59)
        cloud_collect.collect('previous',now)
        daily.assert_called_once_with(end_day='2026-12-18')
        update.assert_called_once_with(previous=True,end_day='2026-12-18')
        cloud_collect.collect('update',now.replace(hour=20))
        update.assert_called_with(previous=False,end_day='2026-12-21')
        daily.side_effect = requests.Timeout()
        with self.assertRaises(requests.Timeout):
            cloud_collect.collect('previous',now)
        self.assertEqual(update.call_count,2)
