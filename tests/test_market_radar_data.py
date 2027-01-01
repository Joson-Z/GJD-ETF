"""Offline acceptance for the independent radar ledger. No live requests."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from decimal import Decimal as D
from pathlib import Path
from unittest.mock import Mock, patch

import requests

from tools import market_radar_data as cli
from tools import market_radar_fetch as f
from tools import market_radar_store as s

DAY = "2021-12-31"
STAMP = "2022-01-02T16:00:00+08:00"


def quote(n):
    return (n, n, n, n, 100, n*100)


def packet(c, end=DAY):
    dates = f.expected(c, end)
    return f.Packet({d: quote(1000) for d in dates},
                    [], {d: ("day", (1000,)*4) for d in dates}, True, STAMP)


def pairs(event, *others):
    return [(str(i), 1, e) for i, e in enumerate([event, *others])]


class MarketRadar(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.path = self.folder/s.NAME

    def populate(self):
        with patch.object(f, "fetch_core", side_effect=lambda _, c, lo, end: packet(c, end)):
            run = cli.ingest_core(self.folder, DAY, backfill=True)
        self.assertEqual(run["core"], "ok")

    def test_p0_01_noninteger_conversion(self):
        e = f.parse_events([["2022年", "2022-08-26", "份额分拆", "1:1.1454"]])[0]
        self.assertEqual(e.effective_day, "2022-08-29")
        bars = {"2022-08-26": (1, quote(7220)), "2022-08-29": (1, quote(6300))}
        out = dict(s.adjusted("510500", bars, pairs(e)))
        self.assertLess(abs(D(out[e.effective_day][4])/D(out["2022-08-26"][4])-1), D(".002"))
        with self.assertRaisesRegex(ValueError, "jump"):
            dict(s.adjusted("510500", bars, []))

    def test_p0_02_future_dividend_never_changes_yesterday(self):
        e = f.Event("cash", "2026-12-30", "2026-12-31", "0.024")
        p = f.Packet({"2026-12-30": quote(1209)}, [e],
                     {"2026-12-30": ("qfqday", (1185,)*4)}, True, STAMP)
        self.assertEqual(D(dict(s.evidence(p, pairs(e)))["2026-12-30"][0]), 0)
        rows = {"2026-12-30": (1, quote(1209))}
        self.assertEqual(list(s.adjusted("515220", rows, pairs(e))),
                         list(s.adjusted("515220", rows, [])))
        with self.assertRaisesRegex(ValueError, "unknown_vendor_basis"):
            list(s.evidence(p, []))

    def test_p0_03_multiple_dividends_are_counted_once(self):
        ds = ["2026-06-24", "2026-06-25", "2026-09-18"]
        ev = pairs(f.Event("cash", ds[1], ds[1], "1"),
                   f.Event("cash", ds[2], ds[2], "2"))
        prices = dict(zip(ds, map(quote, (135000, 134000, 132000))))
        p = f.Packet(prices, [], {d: ("qfqday", (132000,)*4) for d in ds}, True, STAMP)
        self.assertTrue(all(D(x[0]) == 0 for _, x in s.evidence(p, ev)))
        for _, result in s.adjusted("511260", {d: (1, v) for d, v in prices.items()}, ev):
            self.assertLess(abs(D(result[4])-135), D("1e-25"))
        r = ["2026年", ds[1], ds[1], "每10份派现金10元", ds[2]]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            f.parse_events([r, r])

    def test_p0_04_plain_day_requires_confirmation_and_jump_pauses_one_code(self):
        p = packet("562500")
        p.confirmed = False
        with self.assertRaisesRegex(ValueError, "unconfirmed"):
            list(s.evidence(p, []))
        p.confirmed = True
        self.assertEqual(len(list(s.evidence(p, []))), 3)
        self.populate()
        p.prices[DAY] = quote(500)
        p.quotes[DAY] = ("day", (500,)*4)
        with patch.object(f, "fetch_core", side_effect=lambda _, c, lo, end:
                          p if c == "562500" else packet(c)):
            r = cli.ingest_core(self.folder, DAY)
        self.assertEqual(r["paused"], {"562500": "unconfirmed_jump"})
        with s.reader(self.path) as db:
            self.assertEqual(s.raw_rows(db, "562500")[DAY][0], 1)
            self.assertEqual(db.execute("SELECT count(*) FROM radar_checks WHERE state='paused'").fetchone()[0], 1)

    def test_p0_05_all_units_timeout_core_is_independent(self):
        self.populate()
        client = Mock()
        client.get.side_effect = requests.Timeout()
        with s.reader(self.path) as db:
            before = list(db.execute("SELECT * FROM daily_adjusted"))
        with patch.object(f, "sh_units", side_effect=requests.Timeout()), \
             patch.object(f, "sz_units", side_effect=requests.Timeout()):
            result = cli.ingest_units(self.folder, DAY, client=client)
            with patch.object(f, "fetch_core", side_effect=lambda _, c, lo, end: packet(c)):
                self.assertEqual(cli.ingest_core(self.folder, DAY)["core"], "ok")
        self.assertEqual(set(result["counts"]), {"source_error"})
        with s.reader(self.path) as db:
            self.assertEqual(before, list(db.execute("SELECT * FROM daily_adjusted")))
            self.assertTrue(all(v[1:3] == ("source_error", None) for v in s.unit_rows(db).values()))

    def test_p0_06_split_changes_units_before_price_day(self):
        e = f.Event("split", "2025-09-29", "2025-09-30", "2")
        self.assertEqual(s.share_delta(100, 200, [e], "2025-09-26", "2025-09-29"), 0)
        self.assertEqual(s.share_delta(200, 203, [e], "2025-09-29", "2025-09-30"), 3)
        self.assertIsNone(s.share_delta(None, 203, [e], "2025-09-29", "2025-09-30"))

    def test_p0_07_replay_revision_and_recompute(self):
        c = "510300"
        p = packet(c)
        ex = "2021-12-30"
        p.actions = [f.Event("cash", "2021-12-29", ex, "0.01")]
        for day in p.prices:
            p.quotes[day] = ("qfqday", (990 if day < ex else 1000,)*4)
        with s.writer(self.folder) as db:
            s.apply_core(db, c, p, 1)
            self.assertEqual(s.apply_core(db, c, p, 2)["changed"], 0)
            p.prices["2021-12-29"] = quote(1001)
            p.quotes["2021-12-29"] = ("qfqday", (991,)*4)
            v = s.apply_core(db, c, p, 3)
            self.assertEqual((v["first"], v["changed"]), ("2021-12-29", 3))
            self.assertEqual(s.raw_rows(db, c)["2021-12-29"][0], 2)
            self.assertEqual(s.adj_rows(db, c)[DAY][0], 2)
            self.assertEqual(s.adj_rows(db, c)["2021-12-28"][0], 1)
            self.assertEqual(db.execute("SELECT available_at FROM corporate_actions").fetchall(), [(None,)])
            p.actions[0] = f.Event("cash", "2021-12-29", ex, "0.02")
            for d in p.prices:
                if d < ex:
                    p.quotes[d] = ("qfqday", (p.prices[d][1]-20,)*4)
            self.assertEqual(s.apply_core(db, c, p, 4)["first"], ex)
            self.assertEqual(db.execute("SELECT count(*) FROM corporate_actions").fetchone()[0], 2)
            s.check_revisions(db)

    def test_p0_08_abort_preserves_previous_and_backup(self):
        self.populate()
        with self.assertRaises(KeyboardInterrupt):
            with s.writer(self.folder) as db:
                db.execute("DELETE FROM daily_adjusted")
                raise KeyboardInterrupt
        for path in [self.path, self.folder/(s.NAME+".prev")]:
            with s.reader(path) as db:
                self.assertEqual(len(s.verify(db, DAY)), 14)

    def test_reject_unrelated_database(self):
        self.path.write_bytes(b"not a ledger")
        with self.assertRaises(sqlite3.DatabaseError):
            with s.writer(self.folder):
                self.fail()
        self.assertEqual(self.path.read_bytes(), b"not a ledger")

    def test_verify_detects_tampering_and_missing_days(self):
        self.populate()
        with s.writer(self.folder) as db:
            db.execute("UPDATE daily_adjusted SET factor='0' WHERE code='510300'")
            with self.assertRaisesRegex(ValueError, "wrong_adjustment"):
                s.verify(db, DAY)
            db.execute("DELETE FROM daily_raw WHERE day=?", (DAY,))
            with self.assertRaisesRegex(ValueError, "calendar_gap"):
                s.verify(db, DAY)

    def test_unit_conflicts_and_revision(self):
        self.assertEqual(f.unit_result([]), ("pending", None))
        self.assertEqual(f.unit_result([0]), ("invalid", None))
        self.assertEqual(f.unit_result(["1.2", "1.3"], 10000), ("invalid", None))
        self.assertEqual(f.unit_result(["1.23"], 10000), ("ok", 12300))
        with s.writer(self.folder) as db:
            key = "510300", DAY
            for n, (state, value, changed) in enumerate([
                    ("pending", None, 1), ("ok", 100, 1), ("ok", 100, 0),
                    ("source_error", None, 0), ("ok", 101, 1)]):
                self.assertEqual(s.save_units(db, {key: (state, value, STAMP)}, n), changed)
            self.assertEqual(s.unit_rows(db)[key][:3], (3, "ok", 101))

    def test_offline_verify_cli_and_independent_lock(self):
        self.populate()
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(cli.main(["verify", "--folder", str(self.folder), "--day", DAY]), 0)
        self.assertEqual(len(json.loads(out.getvalue())["verified"]), 14)
        with s.lock(self.folder), self.assertRaisesRegex(RuntimeError, "radar_busy"):
            with s.lock(self.folder):
                self.fail()


    def test_first_build_abort_leaves_clean_target(self):
        with self.assertRaises(KeyboardInterrupt):
            with s.writer(self.folder):
                raise KeyboardInterrupt
        self.assertFalse(self.path.exists())
        self.populate()

    def test_turnover_outage_recovery_and_no_regression(self):
        prior, day = "2021-12-30", DAY
        with patch.object(f, "fetch_core", side_effect=lambda _, c, lo, end: packet(c, end)):
            cli.ingest_core(self.folder, prior, backfill=True)
        attempts = []
        online = False
        stamp = int(datetime.fromisoformat(DAY+"T00:00:00+08:00").timestamp()*1000)

        def respond(url, params=None, **kwargs):
            if "push2his" in url:
                attempts.append(kwargs["timeout"])
                if not online:
                    raise requests.exceptions.ProxyError()
                code = params["secid"][2:]
                body = {"data": {"code": code, "klines": [
                    f"{d},1,1,1,1,1,100" for d in f.expected(code, day)
                ]}}
            elif "gtimg" in url:
                sym, _, lo, *_ = params["param"].split(",")
                rows = [[d, "1", "1", "1", "1", "1"] for d in f.expected(sym[2:], day) if d >= lo]
                body = {"data": {sym: {"day": rows}}}
            elif "fhsp_" in url:
                c = url.split("fhsp_")[1][:6]
                return Mock(content=f"<table>{c}暂无分红拆分</table>".encode())
            else:
                return Mock(content=("var Data_netWorthTrend = "+json.dumps([{"x": stamp}])+";").encode())
            return Mock(content=json.dumps(body).encode())

        def ingest(refresh=False):
            with patch.object(requests.Session, "get", side_effect=respond), patch.object(f.time, "sleep"):
                return cli.ingest_core(self.folder, day, refresh=refresh)

        out = ingest()
        self.assertEqual(attempts, [(1.5, 2.5)]*2)
        self.assertEqual(out["core"], "ok")
        self.assertEqual(set(out["turnover_unavailable"]), set(f.POOL))
        with s.reader(self.path) as db:
            self.assertEqual(len(s.verify(db, day)), 14)
            self.assertEqual(db.execute("SELECT count(*) FROM daily_raw WHERE amount_m IS NULL").fetchone()[0], 14)
            for code in f.POOL:
                rows = s.raw_rows(db, code)
                self.assertEqual(rows[prior], (1, quote(1000)))
                self.assertEqual(rows[day], (1, (*quote(1000)[:-1], None)))
            details = db.execute("SELECT detail FROM radar_checks WHERE run_id=(SELECT max(run_id) FROM radar_runs)")
            self.assertEqual([json.loads(d)["turnover_status"] for d, in details], ["unavailable"]*14)

        online = True
        cooling = ingest()
        self.assertEqual(cooling["network"]["attempts"], 0)
        self.assertEqual(set(cooling["turnover_unavailable"]), set(f.POOL))
        with patch.object(f.time, "time", return_value=f.time.time()+301):
            restored = ingest()
            self.assertEqual(restored["changed"], 14)
            self.assertEqual(restored["network"]["by_source"], {"turnover": 14})
            self.assertEqual(len(attempts), 16)
            online = False
            self.assertEqual(ingest(refresh=True)["changed"], 0)
        self.assertEqual(len(attempts), 18)
        with s.reader(self.path) as db:
            self.assertEqual(len(s.verify(db, day)), 14)
            for c in f.POOL:
                self.assertEqual(s.raw_rows(db, c)[day], (2, quote(1000)))

    def test_real_price_conflict_still_pauses(self):
        c = "562500"
        raw = [("day", [[d, "1", "1", "1", "1", "1"] for d in f.expected(c, DAY)])]
        with self.assertRaisesRegex(ValueError, "raw_mismatch"):
            f.make_packet(c, f.START, DAY, [DAY+",1,2,2,1,1,100"], raw, raw, [], [])

    def test_lagged_qfq_replaces_entire_page_and_keeps_cutoff(self):
        client = Mock()
        window = ["2026-12-30", "2026-12-31"]
        def body(rows, key="qfqday"):
            return json.dumps({"data":{"sh515220":{key:rows}}})
        stale = body([[window[0], "1.209"]])
        good = [[window[0], "1.185"], [window[1], "1.196"]]
        client.get.side_effect = [stale, body([["2026-12-29"], *good, ["2027-01-04"]])]
        self.assertEqual(f.quote_page(client, "sh515220", window, "qfq"), ("qfqday", good))
        self.assertTrue(all(c.args[1]["param"].split(",")[3] == window[-1]
                            for c in client.get.call_args_list))
        client.get.side_effect = [stale, body(good, "day")]
        with self.assertRaisesRegex(ValueError, "qfq_downgrade"):
            f.quote_page(client, "sh515220", window, "qfq")
        client.get.side_effect = [stale, stale]
        with self.assertRaisesRegex(ValueError, "quote_gap:qfq"):
            f.quote_page(client, "sh515220", window, "qfq")

    def test_challenge_stops_batch_and_does_not_publish_partial_prices(self):
        self.populate()
        for status in [403, 429, 501]:
            with self.subTest(status=status):
                client = f.Public()
                def request(url, *args):
                    if "push2his" in url:
                        return b'{"data":null}'
                    raise requests.HTTPError(response=Mock(status_code=status))
                with patch.object(client, "_request", side_effect=request) as http, patch.object(f.time, "sleep"):
                    out = cli.ingest_core(self.folder, DAY, client=client)
                    self.assertEqual(http.call_count, 2)
                self.assertEqual(out["core"], "blocked")
                self.assertEqual(out["changed"], 0)
                self.assertEqual(out["paused"], dict.fromkeys(f.POOL, f"quote_http:{status}"))
                self.assertFalse(f.Public().paused_hosts)

    def test_nav_must_include_target_even_without_dividend(self):
        stamp = int(datetime.fromisoformat("2021-12-30T00:00:00+08:00").timestamp()*1000)
        client = Mock()
        client.get.side_effect = [requests.Timeout(),
                                  ("var Data_netWorthTrend = "+json.dumps([{"x":stamp}])+";").encode()]
        with patch.object(f, "quote_page", return_value=("day", [])), self.assertRaisesRegex(
                ValueError, "nav_pending"):
            f.fetch_core(client, "562500", "2021-12-29", DAY)
        self.assertEqual(client.get.call_count, 2)

    def test_batch_deadline_stops_new_network_requests(self):
        client = f.Public(deadline=0)
        client.http = Mock()
        with self.assertRaises(requests.Timeout):
            client.get("https://example.invalid/")
        client.http.get.assert_not_called()

    def test_malformed_workbook_dimensions_are_ignored(self):
        from openpyxl import Workbook
        from zipfile import ZipFile

        book = Workbook()
        book.active.append(["日期", "基金代码", "基金简称", "基金规模(份)"])
        book.active.append([DAY, "159928  ", "消费", "10,000"])
        original, broken = io.BytesIO(), io.BytesIO()
        book.save(original)
        with ZipFile(original) as source, ZipFile(broken, "w") as dest:
            for name in source.namelist():
                dest.writestr(name, source.read(name).replace(b"A1:D2", b"A1:A1"))
        client = Mock()
        client.get.return_value = broken.getvalue()
        self.assertEqual(f.sz_units(client, [DAY])[("159928", DAY)], ("ok", 10000))
        with self.assertRaisesRegex(ValueError, "unexpected_report"):
            f.sz_units(client, ["2021-12-30"])

    def test_padded_codes_are_normalized_before_duplicate_checks(self):
        from openpyxl import Workbook
        book = Workbook()
        book.active.append(["日期", "基金代码", "基金规模(份)"])
        book.active.append([DAY, "159928  ", "10,000"])
        book.active.append([DAY, "159928", "10,001"])
        buf = io.BytesIO()
        book.save(buf)
        client = Mock()
        client.get.return_value = buf.getvalue()
        self.assertEqual(f.sz_units(client, [DAY])[("159928", DAY)], ("invalid", None))
        client.get.return_value = json.dumps({"result": [
            {"STAT_DATE": DAY, "SEC_CODE": "510300  ", "TOT_VOL": "1.2"}]})
        self.assertEqual(f.sh_units(client, DAY, {"510300"})[("510300", DAY)], ("ok", 12000))

    def test_sse_wrong_date_is_not_pending(self):
        client = Mock()
        client.get.return_value = json.dumps({"result": [{"STAT_DATE": "2021-12-30"}]})
        with self.assertRaisesRegex(ValueError, "unexpected_report"):
            f.sh_units(client, DAY, {"510300"})

    def test_ordinary_day_cannot_hide_dividend(self):
        p = packet("562500")
        e = f.Event("cash", DAY, DAY, "0.01")
        with self.assertRaisesRegex(ValueError, "unadjusted_fallback"):
            dict(s.evidence(p, pairs(e)))

    def test_precise_quote_and_exact_threshold(self):
        with self.assertRaises(ValueError):
            f.number("0.1234", 1000)
        with self.assertRaisesRegex(ValueError, "qfq_mismatch"):
            s.cross_error(quote(1000), json.dumps(["qfqday", [999]*4, "1", "0"]))

    def test_core_gap_keeps_last_good_version_and_reports_pause(self):
        self.populate()
        broken = packet("510300")
        del broken.prices["2021-12-30"]
        with patch.object(f, "fetch_core", side_effect=lambda _, c, lo, end:
                          broken if c == "510300" else packet(c)):
            out = cli.ingest_core(self.folder, DAY)
        self.assertIn("510300", out["paused"])
        with s.reader(self.path) as db, self.assertRaisesRegex(ValueError, "core_paused"):
            s.verify(db, DAY)
