from collections import Counter
from datetime import date
from decimal import Decimal
import json
import tempfile
import unittest
from pathlib import Path

from etf_monitor import qq, report, southbound
from etf_monitor.core import Settings
from etf_monitor.market import Summary


def sample_payload(day: str, *, sz_open: int = 1) -> str:
    sse = {
        "market": "SSE Southbound",
        "date": day,
        "tradingDay": 1,
        "content": [
            {"table": {
                "classname": "tradingTable",
                "schema": [["Buy Turnover", "Sell Turnover"]],
                "tr": [{"td": [["2,500.00"]]}, {"td": [["1,500.00"]]}],
            }},
            {"table": {
                "classname": "top10Table",
                "schema": [["Stock Code", "Buy Turnover", "Sell Turnover"]],
                "tr": [{"td": [["00700", "500,000,000", "200,000,000"]]}],
            }},
        ],
    }
    szse = {
        "market": "SZSE Southbound",
        "date": day,
        "tradingDay": sz_open,
        "content": [
            {"table": {
                "classname": "tradingTable",
                "schema": [["Buy Turnover", "Sell Turnover"]],
                "tr": [{"td": [["800.00"]]}, {"td": [["1,000.00"]]}],
            }},
            {"table": {
                "classname": "top10Table",
                "schema": [["Stock Code", "Buy Turnover", "Sell Turnover"]],
                "tr": [{"td": [["00700", "100,000,000", "50,000,000"]]}],
            }},
        ] if sz_open else [],
    }
    return f"var tabData = {json.dumps([sse, szse])};"


class SouthboundTests(unittest.TestCase):
    def test_parse_and_lines(self):
        day = date(2026, 12, 17)
        snap = southbound.parse(sample_payload("2026-12-17"), day)
        self.assertIsNotNone(snap)
        out = southbound.lines(snap, {"00700": "腾讯控股", "09988": "阿里巴巴"})
        self.assertIn("南向合计 净买入 8.00 亿港元", out[0])
        self.assertIn("沪 净买入 10.00 亿港元｜深 净卖出 2.00 亿港元", out[1])
        self.assertIn("腾讯控股（00700）｜沪深榜内合计 净买入 3.50 亿港元", out[2])
        self.assertIn("阿里巴巴（09988）｜未进入当日开放通道的前十榜", out[3])

    def test_single_open_channel_and_missing(self):
        day = date(2026, 12, 17)
        snap = southbound.parse(sample_payload("2026-12-17", sz_open=0), day)
        out = southbound.lines(snap, {"00700": "腾讯控股"})
        self.assertIn("深 休市", out[1])
        self.assertIn("沪榜内 净买入 3.00 亿港元", out[2])
        self.assertEqual(southbound.lines(None, {"00700": "腾讯控股"}),
                         ["暂未取得可用的港交所南向盘后数据。"])

    def test_net_text_units(self):
        self.assertEqual(southbound.net_text(Decimal("0")), "净额持平")
        self.assertEqual(southbound.net_text(Decimal("250000")), "净买入 25.00 万港元")
        self.assertEqual(southbound.net_text(Decimal("-150000000")), "净卖出 1.50 亿港元")

    def test_settings_watch_validation(self):
        base = (
            '[market]\nprovider = "sina"\nworkers = 1\nthreshold = 2.0\n'
            'history_days = 20\nmin_samples = 10\nsettle_seconds = 8\n'
            '[groups]\n"沪深300" = ["510300"]\n'
            '[notices]\nlookback_days = 30\nmax_pages = 5\n'
            '[calendar]\nextra_closed = []\nextra_open = []\n'
        )
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "monitor.toml"
            cfg.write_text(base + '[southbound.watch]\n"00700" = "腾讯控股"\n', encoding="utf-8")
            settings = Settings.load(str(cfg), str(Path(tmp) / "m.sqlite"))
            self.assertEqual(settings.southbound_watch, {"00700": "腾讯控股"})
            cfg.write_text(base + '[southbound.watch]\n"700" = "腾讯控股"\n', encoding="utf-8")
            with self.assertRaises(ValueError):
                Settings.load(str(cfg), str(Path(tmp) / "m.sqlite"))

    def test_report_and_qq_heading(self):
        summary = Summary(spikes=[], latest=None, missing=Counter(), short_history=Counter(), late=[])
        _, content = report.render(
            date(2026, 12, 18), "09:00", summary, [], None, [], [],
            previous_day=date(2026, 12, 17),
            southbound_lines=["数据日 2026-12-17｜南向合计 净买入 8.00 亿港元"],
        )
        self.assertIn(southbound.HEADING, content)
        formatted = qq.format_report(content)
        self.assertIn(f"【{southbound.HEADING}】", formatted)


if __name__ == "__main__":
    unittest.main()
