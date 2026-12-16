import json
import unittest
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch

from etf_monitor import southbound

DAY = date(2026, 12, 7)
WATCH = {"02800": "盈富基金", "03033": "南方恒生科技"}


def fixture(day):
    def record(market, buy, sell, rows):
        return {"market": market, "date": day.isoformat(), "tradingDay": 1, "content": [
            {"table": {"classname": "tradingTable", "schema": [["Buy Turnover", "Sell Turnover"]],
                       "tr": [{"td": [[buy]]}, {"td": [[sell]]}]}},
            {"table": {"classname": "top10Table",
                       "schema": [["Stock Code", "Buy Turnover", "Sell Turnover"]],
                       "tr": [{"td": [row]} for row in rows]}},
        ]}

    return [
        record("SZSE Southbound", "11,644.64", "16,524.06", [
            ["03033", "1,838,004", "888,400,289"], ["02800", "404,210", "885,156,700"],
        ]),
        record("SSE Southbound", "20,340.54", "25,095.15", [["02800", "6,139,840", "3,928,624,160"]]),
    ]


def script(data):
    return "tabData = " + json.dumps(data) + ";"


class SouthboundTests(unittest.TestCase):
    def test_daily_net_and_active_list_are_labeled_with_correct_scope(self):
        result = southbound.parse(script(fixture(DAY)), DAY)
        self.assertEqual([channel.net for channel in result.channels],
                         [Decimal("-4754610000"), Decimal("-4879420000")])
        content = "\n".join(southbound.lines(result, WATCH))
        self.assertIn("2026-12-07｜南向合计 净卖出 96.34 亿港元", content)
        self.assertIn("沪深榜内合计 净卖出 48.07 亿港元", content)
        self.assertIn("深榜内 净卖出 8.87 亿港元｜沪未上榜", content)

    def test_closed_channel_and_missing_watch_are_explicit(self):
        records = fixture(DAY)
        records[1]["tradingDay"] = 0
        result = southbound.parse(script(records), DAY)
        self.assertIsNone(result.channels[0].net)
        content = "\n".join(southbound.lines(result, {"09999": "测试证券"}))
        self.assertIn("南向合计 净卖出 48.79 亿港元", content)
        self.assertIn("沪 休市", content)
        self.assertIn("未进入当日开放通道的前十榜", content)

    def test_search_uses_earlier_available_day_and_rejects_wrong_date(self):
        previous = DAY - timedelta(days=3)
        available = Mock(status_code=200, content=script(fixture(previous)).encode())
        with patch.object(southbound.requests, "get", side_effect=[Mock(status_code=404), available]) as fetch:
            self.assertEqual(southbound.latest([DAY, previous]).day, previous)
        self.assertEqual([call.args[0] for call in fetch.call_args_list],
                         [southbound.SOURCE.format(day=day) for day in (DAY, previous)])
        with self.assertRaises(ValueError):
            southbound.parse(script(fixture(previous)), DAY)
        with self.assertRaises(ValueError):
            southbound.parse(script(fixture(DAY)[:1]), DAY)
