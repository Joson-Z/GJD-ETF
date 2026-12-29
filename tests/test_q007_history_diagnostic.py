import json
from pathlib import Path
import tempfile
import unittest

from tools import q007_history_diagnostic as h
from tools import q007_market_collect as m


class HistoricalSources(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()

    def test_fund_snapshot_converts_declared_units(self):
        page = {"metadata": {"catalogid": "1815_stock_snapshot", "recordcount": 1,
                             "tabkey": "tab2", "cols": {"cjgs": "成交量（万份）", "cjje": "成交金额(万元)"}},
                "data": [{"zqdm": "159338", "jyrq": "2026-02-25", "ks": "1.252", "zg": "1.270",
                          "zd": "1.250", "ss": "1.263", "cjgs": "576,067.34", "cjje": "727,518.97"}]}
        row, = m.parse_szse_fund_snapshot([page])
        daily, *_ = m.validate_and_normalize_daily_row(
            row, mode="public", expected_code="159338", source="szse_fund_snapshot",
            source_url="https://www.szse.cn/report", retrieved_at="2026-12-29T19:04:00+08:00",
            evidence_path="raw/sample", evidence_sha256="b"*64)
        self.assertEqual(daily["volume"], 5760673400)
        self.assertEqual(daily["amount"], 7275189700)
        self.assertIsNone(daily["available_at"])
        for change in ({"tabkey": "tab1"}, {"recordcount": 2},
                       {"cols": {"cjgs": "成交量（份）", "cjje": "成交金额(万元)"}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                m.parse_szse_fund_snapshot([{**page, "metadata": {**page["metadata"], **change}}])

    def test_annual_binding_and_non_executable_jsonp(self):
        url = "https://d.10jqka.com.cn/v2/line/hs_159338/00/2024.js"
        data = b'quotebridge_v2_line_hs_159338_00_2024({"data":"20241015,0.97,0.97,0.93,0.932,300,282.4"})'
        row, = m.parse_ths_year(data, "159338", url)
        self.assertEqual((row["open"], row["close"], row["amount"]), ("0.97", "0.932", "282.4"))
        self.assertEqual(row["exchange"], "SZSE")
        for bad in (data.replace(b"_00_", b"_01_"), data.replace(b"20241015", b"20231015"),
                    data + b";alert(1)", data.replace(b"159338", b"159339")):
            with self.assertRaises(ValueError):
                m.parse_ths_year(bad, "159338", url)
        with self.assertRaises(ValueError):
            m.parse_ths_year(data, "159338", url.replace("/00/", "/01/"))

    def test_exchange_and_annual_windows_do_not_overlap(self):
        _, end = h._market_window({"source": "ths_unadjusted_year"})
        start, _ = h._market_window({"source": "szse_fund_snapshot", "source_url": "https://www.szse.cn/report"})
        self.assertEqual((end, start), ("2025-12-25", "2025-12-26"))

    def test_overlap_keeps_exchange_volume_and_signed_differences(self):
        data = b'quotebridge_v2_line_hs_159338_00_2026({"data":"20260122,1.25,1.258,1.243,1.25,6587507500,8228380400"})'
        ev = m.save_raw_evidence(
            self.root, "raw/year", data, source="ths_unadjusted_year",
            source_url="https://d.10jqka.com.cn/v2/line/hs_159338/00/2026.js",
            retrieved_at="2026-12-29T19:04:00+08:00", kind="daily", entity="159338")
        (self.root / "raw_evidence_index.json").write_text(
            json.dumps({"evidences": [ev.__dict__]}), encoding="utf8")
        path = self.root / "daily.jsonl"
        h.audit.write_jsonl(path, [dict(code="159338", day="2026-01-22", source="szse_fund_snapshot",
                                     open=1.25, high=1.258, low=1.243, close=1.25, volume=6841307500,
                                     amount=8545630400, evidence_sha256="a"*64)])
        before = path.read_bytes()
        h.compare_annual(self.root, self.root / "cross-source.jsonl")
        self.assertEqual(path.read_bytes(), before)
        pair, = h._rows(self.root / "cross-source.jsonl")
        self.assertEqual(pair["exchange_minus_vendor"]["volume"], "253800000")
        self.assertEqual(pair["exchange_minus_vendor"]["amount"], "317250000")

    def test_untrusted_path_and_replaced_bytes_rejected(self):
        dest = self.root / "out"
        dest.mkdir()
        (self.root / "other").write_bytes(b"other")
        (self.raw / "page").write_bytes(b"other")
        with self.assertRaises(ValueError):
            h._copy_raw(self.root, dest, "raw/../other", m.sha256_bytes(b"other"))
        with self.assertRaises(ValueError):
            h._copy_raw(self.root, dest, "raw/page", m.sha256_bytes(b"original"))
        self.assertFalse(list(dest.iterdir()))

    def test_nav_binds_code_date_page_and_both_values(self):
        page = {"ErrCode": 0, "PageIndex": 3, "Data": {"LSJZList": [
            {"FSRQ": "2025-12-23", "DWJZ": "1.2100", "LJJZ": "2.4200"}]}}
        body = json.dumps(page).encode()
        digest = m.sha256_bytes(body)
        (self.raw / digest).write_bytes(body)
        url = ("https://api.fund.eastmoney.com/f10/lsjz?fundCode=159338"
               "&startDate=2025-01-01&endDate=2025-12-31&pageIndex=3")
        row = {"code": "159338", "day": "2025-12-23", "source_url": url, "source": "eastmoney_f10_lsjz",
               "evidence_sha256": digest, "unit_nav": 1.21, "cum_nav": 2.42}
        pages = {}
        h._check_nav(row, self.raw, pages)
        for change in ({"code": "510300"}, {"unit_nav": 2.42}, {"cum_nav": 1.21},
                       {"day": "2025-12-24"}, {"source_url": url[:-1] + "2"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                h._check_nav({**row, **change}, self.raw, pages)

    def test_reject_fixture_before_replay(self):
        (self.root / "raw_evidence_index.json").write_text('{"mode":"fixture"}', encoding="utf8")
        with self.assertRaises(ValueError):
            h.build_market([self.root], self.root / "out")

    def test_only_open_sessions_after_listing_in_denominator(self):
        for name in ("history", "stress", "market", "fund"):
            (self.root / name).mkdir()
        for name in ("history", "stress"):
            payload = {"assets": {"159338": {"expected_sessions": 1}}, "time_evidence_audit": {},
                       "summary": {"codes_passing_window_pit_all_eight": []}}
            (self.root / name / "visibility.json").write_text(json.dumps(payload), encoding="utf8")
        common = {"code": "159338", "source": "source", "day": "2024-10-15"}
        h.audit.write_jsonl(self.root / "fund/metadata.jsonl", [
            dict(common, exchange="SZSE", official_listing_date="2024-10-15")])
        h.audit.write_jsonl(self.root / "market/daily.jsonl", [])
        h.audit.write_jsonl(self.root / "cross-source.jsonl", [])
        h.audit.write_jsonl(self.root / "market/units.jsonl", [dict(common, shares=4123)])
        h.audit.write_jsonl(self.root / "fund/nav.jsonl", [
            dict(common, unit_nav=1.2, cum_nav=1.3),
            dict(common, day="2024-10-14", unit_nav=1.1, cum_nav=1.2)])
        result = h.summarize(self.root, [{"exchange": "SZSE", "day": "2024-10-14"},
                                        {"exchange": "SZSE", "day": "2024-10-15"}])
        self.assertEqual(result["expected_code_days"], 1)
        self.assertEqual(result["fields"]["amount"]["missing"], 1)
        self.assertEqual(result["fields"]["unit_nav"]["present"], 1)
        self.assertEqual(result["outside_calendar_or_listing"], {"fund/nav.jsonl": 1})
        self.assertFalse(result["ready_for_full_q007_backtest"])


if __name__ == "__main__":
    unittest.main()
