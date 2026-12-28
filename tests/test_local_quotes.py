"""Offline unit tests for tools/local_quotes.py (zero network access, pure mocks)."""
from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from unittest import mock
from zoneinfo import ZoneInfo

import requests

from tools import local_quotes as lq

TZ = ZoneInfo("Asia/Shanghai")


class _FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _FakeResponse:
    def __init__(
        self,
        *,
        status_code: int = 200,
        json_data=None,
        json_error: Exception | None = None,
        raw_bytes: bytes = b"",
    ) -> None:
        self.status_code = status_code
        self._json_data = json_data
        self._json_error = json_error
        self._raw_bytes = raw_bytes
        self.encoding = "utf-8"

    def json(self):
        if self._json_error is not None:
            raise self._json_error
        return self._json_data

    @property
    def text(self) -> str:
        return self._raw_bytes.decode(self.encoding or "utf-8", errors="replace")


def _tx_line(
    sym: str,
    code6: str,
    name: str,
    last_str: str,
    prev_close: str,
    open_p: str,
    vol_lots: str,
    bid1: str,
    ask1: str,
    ts_str: str,
    change: str,
    change_pct: str,
    high: str,
    low: str,
    amt_wan: str,
    iopv: str = "",
) -> str:
    parts = [""] * 80
    parts[0] = "1"
    parts[1] = name
    parts[2] = code6
    parts[3] = last_str
    parts[4] = prev_close
    parts[5] = open_p
    parts[6] = vol_lots
    parts[9] = bid1
    parts[19] = ask1
    parts[30] = ts_str
    parts[31] = change
    parts[32] = change_pct
    parts[33] = high
    parts[34] = low
    parts[37] = amt_wan
    parts[78] = iopv
    return f'v_{sym}="{"~".join(parts)}";'


def _em_row(
    code6: str,
    mkt: int,
    name: str,
    *,
    decimals: int = 3,
    last: object = 1.234,
    chg_pct: object = 1.25,
    chg: object = 0.015,
    vol: object = 123456,
    amt: object = 152340000.0,
    high: object = 1.250,
    low: object = 1.210,
    open_p: object = 1.220,
    prev_c: object = 1.219,
    bid1: object = 1.233,
    ask1: object = 1.234,
    iopv: object = 1.2335,
    ts: object = 1798445509,
) -> dict[str, object]:
    return {
        "f1": decimals,
        "f2": last,
        "f3": chg_pct,
        "f4": chg,
        "f5": vol,
        "f6": amt,
        "f12": code6,
        "f13": mkt,
        "f14": name,
        "f15": high,
        "f16": low,
        "f17": open_p,
        "f18": prev_c,
        "f31": bid1,
        "f32": ask1,
        "f124": ts,
        "f441": iopv,
    }


class _FakeSession:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[dict[str, object]] = []
        self.closed = False

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append({"url": url, "params": params, "headers": headers, "timeout": timeout})
        return self._handler(url, params, headers, timeout)

    def close(self) -> None:
        self.closed = True


class LocalQuotesTests(unittest.TestCase):
    def test_01_to_eastmoney_secid_mapping_and_invalid(self) -> None:
        cases = [
            ("sh000300", ("sh000300", "1.000300", "000300")),
            ("SH510300", ("sh510300", "1.510300", "510300")),
            ("sz399001", ("sz399001", "0.399001", "399001")),
            (" 588170 ", ("sh588170", "1.588170", "588170")),
            ("510300", ("sh510300", "1.510300", "510300")),
            ("600519", ("sh600519", "1.600519", "600519")),
            ("900901", ("sh900901", "1.900901", "900901")),
            ("000001", ("sz000001", "0.000001", "000001")),
            ("159915", ("sz159915", "0.159915", "159915")),
            ("200002", ("sz200002", "0.200002", "200002")),
            ("300750", ("sz300750", "0.300750", "300750")),
        ]
        for raw, expected in cases:
            with self.subTest(code=raw):
                self.assertEqual(lq.to_eastmoney_secid(raw), expected)

        for bad in ("", "   ", "400001", "830001", "bj430047", "51030", "5103000", "abc123"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    lq.to_eastmoney_secid(bad)

    def test_02_eastmoney_happy_path_order_dedup_and_batching(self) -> None:
        ts_val = int(datetime(2026, 12, 28, 15, 0, 0, tzinfo=TZ).timestamp())
        em_rows = [
            _em_row("000300", 1, "沪深300", decimals=2, last=4012.34, bid1="-", ask1="-", iopv="-", ts=ts_val),
            _em_row("588170", 1, "科创半导体ETF", decimals=3, last=1.234, bid1=1.233, ask1=1.234, iopv=1.2335, ts=ts_val),
        ]

        def handler(url, params, headers, timeout):
            self.assertEqual(url, lq.EASTMONEY_PUSH2_URL)
            self.assertEqual(headers["Referer"], lq.EASTMONEY_REFERER)
            self.assertEqual(params["fltt"], "2")
            self.assertEqual(params["invt"], "2")
            self.assertNotIn("f51", params["fields"])
            self.assertNotIn("f52", params["fields"])
            return _FakeResponse(json_data={"data": {"diff": em_rows}})

        sess = _FakeSession(handler)
        client = lq.LocalQuoteClient(session=sess)
        out = client.fetch(["588170", "sh000300", "588170"])
        self.assertEqual(list(out.keys()), ["588170", "sh000300"])
        self.assertEqual(len(sess.calls), 1)

        etf = out["588170"]
        self.assertEqual(etf["code"], "588170")
        self.assertEqual(etf["name"], "科创半导体ETF")
        self.assertEqual(etf["decimals"], 3)
        self.assertEqual(etf["last_price"], 1.234)
        self.assertEqual(etf["bid1"], 1.233)
        self.assertEqual(etf["ask1"], 1.234)
        self.assertEqual(etf["iopv"], 1.2335)
        self.assertEqual(etf["quote_time"], "2026-12-28T15:00:00+08:00")
        self.assertEqual(etf["source"], lq.SOURCE_EASTMONEY)
        self.assertIsInstance(etf["latency_ms"], float)

        idx = out["sh000300"]
        self.assertEqual(idx["code"], "000300")
        self.assertIsNone(idx["bid1"])
        self.assertIsNone(idx["ask1"])
        self.assertIsNone(idx["iopv"])
        self.assertEqual(idx["source"], lq.SOURCE_EASTMONEY)

        # Batching > 50 codes splits into 50 + 3
        many_codes = [f"51{i:04d}" for i in range(53)]
        def batch_handler(url, params, headers, timeout):
            secids = params["secids"].split(",")
            return _FakeResponse(json_data={"data": {"diff": [_em_row(s.split(".")[1], 1, f"ETF{s}") for s in secids]}})
        batch_sess = _FakeSession(batch_handler)
        batch_out = lq.LocalQuoteClient(session=batch_sess, batch_size=50).fetch(many_codes)
        self.assertEqual(len(batch_sess.calls), 2)
        self.assertEqual(len(batch_sess.calls[0]["params"]["secids"].split(",")), 50)
        self.assertEqual(len(batch_sess.calls[1]["params"]["secids"].split(",")), 3)
        self.assertEqual(list(batch_out.keys()), many_codes)

    def test_03_partial_missing_fallback_to_tencent_gbk(self) -> None:
        def handler(url, params, headers, timeout):
            if url == lq.EASTMONEY_PUSH2_URL:
                # Only return 510300; omit 588170 and sh000300
                return _FakeResponse(json_data={"data": {"diff": [_em_row("510300", 1, "沪深300ETF", last=4.123)]}})
            # Tencent fallback (GBK-encoded)
            lines = [
                _tx_line(
                    "sh588170", "588170", "科创半导体ETF",
                    "1.250", "1.200", "1.210", "50000", "1.249", "1.250",
                    "20261228150003", "0.050", "4.17", "1.260", "1.205", "6250.5", iopv="1.2495",
                ),
                _tx_line(
                    "sh000300", "000300", "沪深300",
                    "4012.34", "4000.00", "4005.00", "1000000", "0.00", "0.00",
                    "20261228150003", "12.34", "0.31", "4020.00", "3998.00", "2500000", iopv="0.00",
                ),
            ]
            return _FakeResponse(raw_bytes="\n".join(lines).encode("gbk"))

        sess = _FakeSession(handler)
        out = lq.LocalQuoteClient(session=sess).fetch(["588170", "510300", "sh000300"])
        # Order preserved even though sources are mixed
        self.assertEqual(list(out.keys()), ["588170", "510300", "sh000300"])
        self.assertEqual(out["510300"]["source"], lq.SOURCE_EASTMONEY)
        self.assertEqual(out["588170"]["source"], lq.SOURCE_TENCENT)
        self.assertEqual(out["588170"]["name"], "科创半导体ETF")
        self.assertEqual(out["588170"]["amount_yuan"], 62505000.0)
        self.assertEqual(out["588170"]["bid1"], 1.249)
        self.assertEqual(out["588170"]["ask1"], 1.250)
        self.assertEqual(out["588170"]["iopv"], 1.2495)
        self.assertEqual(out["588170"]["decimals"], 3)
        self.assertEqual(out["588170"]["quote_time"], "2026-12-28T15:00:03+08:00")
        self.assertEqual(out["sh000300"]["source"], lq.SOURCE_TENCENT)
        self.assertIsNone(out["sh000300"]["bid1"])
        self.assertIsNone(out["sh000300"]["ask1"])
        self.assertIsNone(out["sh000300"]["iopv"])
        self.assertEqual(out["sh000300"]["decimals"], 2)

    def test_04_eastmoney_errors_fallback_and_no_fallback_raises(self) -> None:
        tx_bytes = _tx_line(
            "sh510300", "510300", "沪深300ETF",
            "4.123", "4.100", "4.105", "10000", "4.122", "4.123",
            "20261228150000", "0.023", "0.56", "4.130", "4.095", "4123.0", iopv="4.1225",
        ).encode("gbk")

        cases = [
            ("connection_error", lambda: (_ for _ in ()).throw(requests.ConnectionError("boom"))),
            ("bad_json", lambda: _FakeResponse(json_error=ValueError("invalid json"))),
            ("non_dict_json", lambda: _FakeResponse(json_data=["unexpected"])),
            ("http_502", lambda: _FakeResponse(status_code=502)),
        ]
        for label, em_factory in cases:
            with self.subTest(case=label):
                def handler(url, params, headers, timeout, factory=em_factory):
                    if url == lq.EASTMONEY_PUSH2_URL:
                        return factory()
                    return _FakeResponse(raw_bytes=tx_bytes)

                sess = _FakeSession(handler)
                client = lq.LocalQuoteClient(session=sess)
                out = client.fetch(["510300"], allow_fallback=True)
                self.assertEqual(out["510300"]["source"], lq.SOURCE_TENCENT)
                self.assertEqual(out["510300"]["last_price"], 4.123)

                with self.assertRaises((requests.RequestException, ValueError, RuntimeError)):
                    lq.LocalQuoteClient(session=_FakeSession(handler)).fetch(["510300"], allow_fallback=False)

    def test_05_cooldown_circuit_breaker_and_reset(self) -> None:
        clock = _FakeClock(start=1000.0)
        em_status = {"code": 502}
        em_hits = {"count": 0}
        tx_bytes = _tx_line(
            "sh562500", "562500", "机器人ETF",
            "0.950", "0.940", "0.942", "20000", "0.949", "0.950",
            "20261228150000", "0.010", "1.06", "0.955", "0.938", "1900.0", iopv="0.9495",
        ).encode("gbk")

        def handler(url, params, headers, timeout):
            if url == lq.EASTMONEY_PUSH2_URL:
                em_hits["count"] += 1
                if em_status["code"] != 200:
                    return _FakeResponse(status_code=em_status["code"])
                return _FakeResponse(json_data={"data": {"diff": [_em_row("562500", 1, "机器人ETF", last=0.951)]}})
            return _FakeResponse(raw_bytes=tx_bytes)

        client = lq.LocalQuoteClient(
            session=_FakeSession(handler),
            clock=clock,
            cooldown_seconds=60.0,
            cooldown_threshold=2,
        )
        # First 403 -> streak=1, NOT in cooldown yet
        em_status["code"] = 403
        self.assertEqual(client.fetch(["562500"])["562500"]["source"], lq.SOURCE_TENCENT)
        self.assertFalse(client.in_cooldown)
        self.assertEqual(em_hits["count"], 1)

        # HTTP 200 resets streak back to 0
        em_status["code"] = 200
        self.assertEqual(client.fetch(["562500"])["562500"]["source"], lq.SOURCE_EASTMONEY)
        self.assertFalse(client.in_cooldown)
        self.assertEqual(em_hits["count"], 2)

        # Two consecutive 502/429 trigger cooldown
        em_status["code"] = 502
        client.fetch(["562500"])
        self.assertFalse(client.in_cooldown)
        em_status["code"] = 429
        client.fetch(["562500"])
        self.assertTrue(client.in_cooldown)
        self.assertAlmostEqual(client.cooldown_remaining_seconds, 60.0, places=3)
        self.assertEqual(em_hits["count"], 4)

        # During cooldown, Eastmoney is skipped completely (goes straight to Tencent)
        clock.advance(30.0)
        self.assertTrue(client.in_cooldown)
        self.assertAlmostEqual(client.cooldown_remaining_seconds, 30.0, places=3)
        res_cd = client.fetch(["562500"])
        self.assertEqual(res_cd["562500"]["source"], lq.SOURCE_TENCENT)
        self.assertEqual(em_hits["count"], 4)

        # After cooldown expires, Eastmoney is probed again and recovers
        clock.advance(31.0)
        self.assertFalse(client.in_cooldown)
        em_status["code"] = 200
        res_rec = client.fetch(["562500"])
        self.assertEqual(res_rec["562500"]["source"], lq.SOURCE_EASTMONEY)
        self.assertEqual(em_hits["count"], 5)

    def test_06_cli_json_table_and_bench_smoke(self) -> None:
        em_rows = [_em_row("588170", 1, "科创半导体ETF", last=1.234, bid1=1.233, ask1=1.234, iopv=1.2335)]
        tx_bytes = _tx_line(
            "sh588170", "588170", "科创半导体ETF",
            "1.234", "1.219", "1.220", "123456", "1.233", "1.234",
            "20261228150000", "0.015", "1.25", "1.250", "1.210", "15234.0", iopv="1.2335",
        ).encode("gbk")

        orig_cls = lq.LocalQuoteClient

        def make_fake_client(*args, **kwargs):
            def handler(url, params, headers, timeout):
                if url == lq.EASTMONEY_PUSH2_URL:
                    return _FakeResponse(json_data={"data": {"diff": em_rows}})
                return _FakeResponse(raw_bytes=tx_bytes)
            return orig_cls(session=_FakeSession(handler), timeout=kwargs.get("timeout", 6.0))

        with mock.patch.object(lq, "LocalQuoteClient", side_effect=make_fake_client):
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = lq.main(["588170", "--json"])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["588170"]["source"], lq.SOURCE_EASTMONEY)

            buf_tbl = io.StringIO()
            with redirect_stdout(buf_tbl):
                rc_tbl = lq.main(["588170"])
            self.assertEqual(rc_tbl, 0)
            self.assertIn("科创半导体ETF", buf_tbl.getvalue())

            buf_bench = io.StringIO()
            with redirect_stdout(buf_bench):
                rc_bench = lq.main(["588170", "--bench", "--json"])
            self.assertEqual(rc_bench, 0)
            bench = json.loads(buf_bench.getvalue())
            self.assertEqual(bench["eastmoney_cold_count"], 1)
            self.assertEqual(bench["eastmoney_warm_count"], 1)
            self.assertEqual(bench["tencent_count"], 1)


if __name__ == "__main__":
    unittest.main()
