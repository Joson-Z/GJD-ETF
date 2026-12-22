import unittest
from datetime import datetime
from unittest.mock import Mock, patch

import requests

from tools import cloud_collect


class CloudCollectTests(unittest.TestCase):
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
