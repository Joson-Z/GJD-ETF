"""Offline request accounting, reuse gates and independent price evidence."""
from __future__ import annotations

import io
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from openpyxl import Workbook

from tools import market_radar_data as cli
from tools import market_radar_fetch as f
from tools import market_radar_incremental as inc
from tools import market_radar_store as s

DAY = "2022-05-16"
PRIOR = f.sessions(DAY)[-2]
CODE = "510300"
STAMP = int(datetime.fromisoformat(DAY+"T00:00:00+08:00").timestamp()*1000)


def history(code, end):
    days = f.expected(code, end)
    return f.Packet(dict.fromkeys(days, (1000,)*4+(100, 100000)), [],
                    dict.fromkeys(days, ("qfqday", (1000,)*4)), True, s.now())


def fields(code):
    qt = [""]*58
    qt[2:7] = [code, "1.000", "1.000", "1.000", "1"]
    qt[30] = DAY.replace("-", "")+"150015"
    qt[33:37] = ["1.000", "1.000", "1.000/1/100", "1"]
    qt[57] = "0.0100"
    return qt


def response(value):
    body = value if isinstance(value, bytes) else json.dumps(value).encode()
    return Mock(content=body, is_redirect=False)


class Incremental(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.path = self.folder/s.NAME
        with patch.object(f, "fetch_core", side_effect=lambda _, c, lo, end: history(c, end)):
            self.assertEqual(cli.ingest_core(self.folder, PRIOR, backfill=True)["core"], "ok")
        with s.writer(self.folder) as db:
            s.save_units(db, {(c, d): ("ok", 100, s.now())
                              for c in f.POOL for d in f.sessions(PRIOR)[-10:]}, 1)
        self.edit = lambda c, qt, bars: None
        self.lag = set()
        self.nav_lag = set()
        self.status = None
        self.sz_pending = False
        for p in (patch.object(requests.Session, "get", side_effect=self.respond),
                  patch.object(f.time, "sleep")):
            p.start()
            self.addCleanup(p.stop)

    def respond(self, url, params=None, **kwargs):
        self.assertIs(kwargs["allow_redirects"], False)
        if "gtimg" in url:
            if self.status:
                raise requests.HTTPError(response=Mock(status_code=self.status, headers={}))
            sym, _, lo, hi, _, mode = params["param"].split(",")
            code = sym[2:]
            rows = [[d, *["1.000"]*4, "1"] for d in f.expected(code, hi) if d >= lo]
            qt = fields(code)
            if mode:
                self.edit(code, qt, rows)
                if code in self.lag:
                    rows.pop()
            return response({"data": {sym: {mode+"day": rows, "qt": {sym: qt}}}})
        if "push2his" in url:
            code = params["secid"][2:]
            return response({"data": {"code": code, "klines": [DAY+",1,1,1,1,1,100"]}})
        if "fhsp_" in url:
            code = url.split("fhsp_")[1][:6]
            return response(f"<table>{code}暂无分红拆分</table>".encode())
        if "pingzhong" in url:
            code = url.split("pingzhongdata/")[1][:6]
            nav = [{"x": STAMP-int(code in self.nav_lag)*86400000}]
            return response(f'var fS_code = "{code}";var Data_netWorthTrend = {json.dumps(nav)};'.encode())
        if "sse.com" in url:
            return response({"result": [{"STAT_DATE": DAY, "SEC_CODE": c, "TOT_VOL": "1"}
                                        for c in f.POOL if c.startswith("5")]})
        if "szse" in url:
            book = Workbook()
            book.active.append(["日期", "基金代码", "基金规模(份)"])
            if not self.sz_pending:
                book.active.append([DAY, "159928", 10000])
            output = io.BytesIO()
            book.save(output)
            return response(output.getvalue())
        self.fail("unexpected source")

    def core(self, **kwargs):
        return cli.ingest_core(self.folder, DAY, **kwargs)

    def units(self):
        return cli.ingest_units(self.folder, DAY)

    def test_normal_increment_requires_two_independent_responses_per_code(self):
        result = self.core()
        self.assertEqual(result["core"], "ok")
        self.assertEqual(result["network"]["by_source"], {"qfq": 14, "nav": 14})
        self.assertEqual(result["changed"], 14)
        self.assertEqual(self.units()["units_network"]["attempts"], 2)
        before = self.path.read_bytes()
        for _ in range(2):
            self.assertEqual(self.core()["network"]["attempts"], 0)
            self.assertEqual(self.units()["units_network"]["attempts"], 0)
        self.assertEqual(self.path.read_bytes(), before)
        full = self.core(refresh=True)
        self.assertEqual(full["network"]["attempts"], 70)
        self.assertEqual(full["changed"], 0)
        with s.reader(self.path) as db:
            self.assertEqual(len(s.verify(db, DAY)), 14)

    def test_single_lag_partial_cache_and_recovery(self):
        self.lag.add(CODE)
        partial = self.core()
        self.assertEqual(partial["paused"], {CODE: "quote_gap:qfq"})
        self.assertEqual(partial["network"]["attempts"], 28)
        with s.reader(self.path) as db, self.assertRaisesRegex(ValueError, "core_paused"):
            s.verify(db, DAY)
        self.lag.clear()
        recovered = self.core()
        self.assertEqual(recovered["network"]["by_source"], {"qfq": 1})
        self.assertEqual(len(recovered["reused"]), 13)
        self.assertEqual(recovered["changed"], 1)
        with s.reader(self.path) as db:
            self.assertEqual(len(s.verify(db, DAY)), 14)

    def test_nav_lag_does_not_spend_quote_calls(self):
        self.nav_lag.add(CODE)
        partial = self.core()
        self.assertEqual(partial["paused"], {CODE: "nav_pending"})
        self.assertEqual(partial["network"]["by_source"], {"nav": 14, "qfq": 13})
        self.nav_lag.clear()
        self.assertEqual(self.core()["network"]["attempts"], 2)

    def test_independent_units_retry(self):
        self.core()
        self.sz_pending = True
        self.assertEqual(self.units()["counts"], {"ok": 13, "pending": 1})
        self.sz_pending = False
        retry = self.units()
        self.assertEqual(retry["units_network"]["by_source"], {"szse": 1})
        self.assertEqual(retry["reused_units"], 13)
        self.assertEqual(self.units()["units_network"]["attempts"], 0)

    def test_unchanged_units_after_expiry_get_new_receipt_without_new_revision(self):
        self.core()
        self.units()
        with s.reader(self.path) as db:
            rows = s.unit_rows(db)
        later = datetime.now(f.CN)+timedelta(hours=13)
        with patch.object(s, "now", return_value=later.isoformat()):
            recheck = self.units()
            self.assertEqual(recheck["units_network"]["attempts"], 2)
            self.assertEqual(recheck["unit_changes"], 0)
            self.assertEqual(self.units()["units_network"]["attempts"], 0)
        with s.reader(self.path) as db:
            self.assertEqual(rows, s.unit_rows(db))

    def test_optional_schema_failure_trips_circuit_but_wrong_code_is_fatal(self):
        client = f.Public(folder=self.folder)
        with patch.object(client, "_request", return_value=b"<html>error</html>") as request:
            for c in f.POOL:
                self.assertIsNone(f.turnover(client, c, DAY, DAY))
            self.assertEqual(request.call_count, 2)
        self.assertEqual(f.Public(folder=self.folder).stats()["paused"], {"turnover": "invalid_payload"})
        with patch.object(f.Public, "_request", return_value=b'{"data":{"code":"510500"}}'):
            with self.assertRaisesRegex(ValueError, "wrong_instrument"):
                f.turnover(f.Public(), CODE, DAY, DAY)

    def test_validated_amount_repair_rejects_different_volume(self):
        pkt = history(CODE, DAY)
        with patch.object(f, "turnover", return_value=[DAY+",1,1,1,1,9,900"]):
            with self.assertRaisesRegex(ValueError, "raw_mismatch"):
                inc.repair_amount(None, CODE, DAY, pkt)

    def test_denial_survives_restart_and_refresh_then_expires(self):
        self.status = 501
        first = self.core()
        self.assertEqual(first["network"]["by_source"], {"nav": 1, "qfq": 1})
        self.assertEqual(first["core"], "blocked")
        self.status = None
        self.assertEqual(self.core(refresh=True)["network"]["attempts"], 0)
        with patch.object(f.time, "time", return_value=f.time.time()+3601):
            self.assertEqual(self.core()["core"], "ok")

    def test_long_retry_after_and_no_blocking_other_hosts(self):
        r = Mock(status_code=429, headers={"Retry-After": "7200"})
        client = f.Public(folder=self.folder)
        with patch.object(client, "_request", side_effect=requests.HTTPError(response=r)) as call:
            for _ in range(2):
                with self.assertRaisesRegex(ValueError, "nav_http:429"):
                    f.fetch_nav(client, CODE, DAY)
            self.assertEqual(call.call_count, 1)
        with patch.object(f.time, "time", return_value=f.time.time()+4000):
            self.assertEqual(f.Public(folder=self.folder).stats()["paused"], {"nav": 429})
        self.assertEqual(f.fetch_events(client, CODE), [])

    def test_transient_and_denied_have_different_retry_windows(self):
        self.status = 503
        result = self.core()
        self.assertEqual(result["network"]["by_source"], {"nav": 1, "qfq": 2})
        self.assertEqual(set(result["paused"].values()), {"quote_unavailable:503"})
        self.assertNotIn("_http:", result["paused"][CODE])
        self.status = None
        self.assertEqual(self.core()["network"]["attempts"], 0)
        with patch.object(f.time, "time", return_value=f.time.time()+301):
            after = self.core()
        self.assertEqual(after["network"]["by_source"], {"nav": 13, "qfq": 14})
        self.assertEqual(after["core"], "ok")

    def test_broken_schema_stops_after_two_and_challenge_after_one(self):
        for body, total in [(b"invalid", 2), (b"<html><title>Access denied</title>", 1)]:
            client = f.Public()
            with patch.object(client, "_request", return_value=body) as http:
                for c in f.POOL:
                    with self.assertRaises(ValueError):
                        f.fetch_nav(client, c, DAY)
                self.assertEqual(http.call_count, total)

    def test_wrong_date_or_precision_needs_full_raw_source(self):
        def edit(c, qt, bars):
            if c == CODE:
                qt[30] = "20220513153000"
            if c == "510500":
                qt[3] = "1.00"
        self.edit = edit
        out = self.core()
        self.assertEqual(out["core"], "ok")
        self.assertEqual(out["network"]["by_source"],
                         {"nav": 14, "qfq": 14, "events": 2, "raw": 2, "turnover": 2})

    def test_bad_qfq_proof_not_cached_or_relaxed(self):
        def edit(c, qt, bars):
            if c == CODE:
                bars[0][1] = "1.001"
        self.edit = edit
        out = self.core()
        self.assertEqual(out["paused"], {CODE: "qfq_mismatch"})
        with s.reader(self.path) as db:
            self.assertNotIn(DAY, s.raw_rows(db, CODE))
        self.edit = lambda *args: None
        self.assertEqual(self.core()["changed"], 1)

    def test_unknown_reference_requires_event_and_blocks(self):
        self.edit = lambda c, qt, rows: qt.__setitem__(4, "0.980") if c == CODE else None
        out = self.core()
        self.assertEqual(out["network"]["by_source"]["events"], 1)
        self.assertEqual(out["paused"], {CODE: "unconfirmed_reference"})

    def test_receipt_does_not_hide_tampering_and_expires(self):
        self.core()
        with s.writer(self.folder) as db:
            db.execute("UPDATE daily_raw SET volume=volume+1 WHERE code=? AND day=?", (CODE, DAY))
        out = self.core()
        self.assertEqual(out["paused"], {CODE: "cache_mismatch"})
        self.assertEqual(out["network"]["attempts"], 0)
        now = datetime.now(f.CN)
        self.assertFalse(inc.recent((now-timedelta(hours=12)).isoformat(), now))
        self.assertFalse(inc.recent((now+timedelta(seconds=1)).isoformat(), now))

    def test_rolling_audit_and_missing_session_force_recheck(self):
        prior = dict.fromkeys(f.POOL, PRIOR)
        with s.reader(self.path) as db:
            self.assertIsNone(inc.review_due(db, prior, DAY))
            self.assertEqual(inc.prepare(db, CODE, f.sessions(DAY)[-3], DAY, datetime.now(f.CN)),
                             (None, None))
        with patch.object(inc, "last_check", return_value=("ok", {"review_day": f.sessions(DAY)[-7]})):
            self.assertEqual(inc.review_due(None, prior, DAY), min(prior))
            prior[min(prior)] = DAY
            self.assertEqual(inc.review_due(None, prior, DAY), min(prior))

    def test_clean_audit_checks_raw_and_events_without_optional_network(self):
        with patch.object(inc, "review_due", return_value=CODE):
            result = self.core()
        self.assertEqual(result["core"], "ok")
        self.assertEqual(result["network"]["by_source"], {"nav": 14, "qfq": 14, "raw": 1, "events": 1})
        with s.reader(self.path) as db:
            info = inc.last_check(db, CODE, DAY)[1]
            self.assertEqual(info["review_day"], DAY)
            self.assertTrue(info["rolling_audit"])
            self.assertEqual(inc.last_check(db, "510500", DAY)[1]["review_day"], PRIOR)
            self.assertEqual(s.raw_rows(db, CODE)[DAY][1][-1], 100000)
            self.assertEqual(len(s.verify(db, DAY)), 14)

    def test_paused_action_source_only_blocks_symbols_requiring_it(self):
        client = f.Public(folder=self.folder)
        client.pause("fundf10.eastmoney.com", 403, 3600)
        with patch.object(inc, "review_due", return_value=CODE):
            result = self.core()
        self.assertEqual(result["paused"], {CODE: "events_http:403"})
        self.assertEqual(result["network"]["by_source"], {"nav": 13, "qfq": 13})
        self.assertEqual(result["core"], "degraded")

    def test_audit_rejects_conflicting_raw_data_even_if_qfq_checks_pass(self):
        original = f.quote_page
        def changed(*args):
            key, rows = original(*args)
            rows[-1][5] = "2"
            return key, rows
        with patch.object(inc, "review_due", return_value=CODE), patch.object(f, "quote_page", changed):
            result = self.core()
        self.assertEqual(result["paused"], {CODE:"raw_mismatch"})
        with s.reader(self.path) as db:
            self.assertNotIn(DAY, s.raw_rows(db, CODE))
