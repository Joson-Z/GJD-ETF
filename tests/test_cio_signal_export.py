"""Synthetic closed copies of the real producer schemas, exercised through B4."""
import ast
from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from etf_monitor import alerts, fund_review
from tools import cio_signal_export as export, paper_forward as pf, strategy_brief as paper
from tools.cio_signal_inputs import InvalidPath, local_input
from tools.paper_forward_integrity import ReconciliationReport
from tools.personal_cio import brief_demo as demo
from tools.personal_cio.brief import CHECKLIST, render_markdown
from tools.personal_cio.ledger import Ledger
from tools.personal_cio.signal_receipts import FEEDS, PROTOCOL, complete, receipt_digest, verify_sources

DAY, PRIOR, NEXT = demo.END, demo.START, "2027-01-08"
SEEN = DAY+"T20:55:00+08:00"
CHECKED = DAY+"T20:30:00+08:00"
HB = DAY+"T15:00:05"
ETF, A, B = "510300", "011840", "014320"
MARK = "DO_NOT_PASS_105"
PAPER, FUNDS, RADAR, ALERTS = "five_strategies", "fund_review", "market_radar", "price_alerts"


def save(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf8")


def key(day, sid, version, code):
    return f"{paper.BATCH}:{day}:{sid}:v{version}:{code}"


def make_paper(root, plans=None, fills=None, bad=""):
    root.mkdir(exist_ok=True)
    plans, fills = plans or {}, fills or {}
    total = 0
    with closing(sqlite3.connect(root/"paper_forward.sqlite")) as db:
        pf.init_ledger_schema(db)
        for i, (sid, ver, _) in enumerate(paper.RULES):
            for code in paper.CODES:
                pin = paper.PROTOCOLS[int(i >= 3)]
                hit = code == ETF and i == 0
                before = demo.stamp(PRIOR)
                db.execute("INSERT INTO forward_states VALUES ("+",".join("?"*20)+")",
                           (key(PRIOR, sid, ver, code), PRIOR, sid, ver, "demo", code,
                            1, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, "{}", before))
                sides = fills.get(i, []) if code == ETF else []
                actual = [dict(side=s, shares=100, price=1., note=MARK) for s in sides]
                total += len(actual)
                for start, end, ts in ((PRIOR, DAY, before), (DAY, NEXT, CHECKED)):
                    if end == NEXT and hit and bad == "missing_plan":
                        continue
                    if end == NEXT:
                        actions = plans.get(i, []) if code == ETF else []
                    else:
                        actions = [] if bad == "unplanned" else ["open_"+s for s in sides]
                    orders = json.dumps([dict(action=a, price=1., reason=MARK)
                                         for a in actions or ["hold_flat"]])
                    digest = pf._recompute_plan_digest(start, end, sid, code, 1., orders)
                    if hit and end == NEXT and bad == "digest":
                        digest = "0"*16
                    if hit and end == NEXT and bad == "late":
                        ts = demo.stamp(DAY)
                    db.execute("INSERT INTO forward_plans VALUES ("+",".join("?"*18)+")",
                               (key(end, sid, ver, code), start, end, sid, ver, code, pin, 1.,
                                1., 1., 0., 0, "", 0, orders, MARK, digest, ts))
                if hit and bad == "missing":
                    continue
                if hit and bad == "protocol":
                    pin = "0"*64
                db.execute("INSERT INTO forward_settlements VALUES ("+",".join("?"*19)+")",
                           (key(DAY, sid, ver, code), PRIOR, DAY, sid, ver, code, pin, 1., 1., 1.,
                            1., 1., json.dumps(actual), len(actual), 0., 1., 0., "", CHECKED))
        r = ReconciliationReport("complete", 0, paper.BATCH, DAY, DAY, 25, 25, total, NEXT, 25,
                                 25, (), (), (), "", 0, "", "", CHECKED)
        pf._record_reconciliation(db, r)
        db.commit()
    report = dict(zero_real_capital=True, batch_reports={paper.BATCH: r.to_public_dict()})
    save(root/"paper-forward.json", report)
    return report


def radar():
    items = [dict(code=c, trade_day=DAY, status="ok", close=1.0, close_adj=1.0,
                  above_ma20=True, above_ma60=True, name=MARK) for c in export.ETFS]
    return dict(schema_version="1.0", status="ok", stale=False, trade_day=DAY,
                ready_count=14, total_count=14, core_updated_at=DAY+"T19:40:00+08:00",
                exported_at=DAY+"T20:50:00+08:00", items=items)


def nav(*first):
    prices = [Decimal(x) for x in first] + [Decimal(1)]*(11-len(first))
    rows, day = [], DAY
    for i in range(10):
        rows.append(dict(FSRQ=day, DWJZ=str(prices[i]), JZZZL=str((prices[i]/prices[i+1]-1)*100),
                         FHSP="", FHFCZ="", SHZT="开放赎回"))
        day = paper.previous_official_session(day)
    return rows


def funds():
    return dict(as_of=DAY, captured_at=CHECKED, funds={c: nav() for c in fund_review.FUNDS})


def poll(ts=HB):
    return dict(checked_at=ts, heartbeat_at=ts, monitoring_open=True, calendar_ok=True,
                quote_ok=True, code_states={ETF: dict(state="ok", quote_time=ts[:17]+"00")},
                triggered=[])


def make_monitor(path):
    with closing(sqlite3.connect(path)) as db:
        db.executescript(alerts.ALERTS_SCHEMA)
        for n, status in enumerate(("active", "deleted", "paused"), 1):
            db.execute("INSERT INTO alert_rules (id,code,market,name,kind,decimals,direction,"
                       "target_price,frequency,note,status,created_at,updated_at) "
                       "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                       (n, ETF, "sh", MARK, "etf", 3, "lte", 10000, "daily", MARK, status, PRIOR+"T10:00:00",
                        PRIOR+"T10:00:00"))
        alerts.set_runtime(db, "status", poll(HB), now=datetime.fromisoformat(HB))


def event(db, rule=1, mode="record", state="recorded", day=DAY, version=1):
    ts = day+"T10:00:00"
    db.execute("INSERT INTO alert_events (rule_id,rule_version,dedup_period,code,name,decimals,"
               "direction,target_price,quote_price,frequency,quote_time,sample_time,delivery_mode,"
               "state,detail,message,created_at,updated_at) VALUES ("+",".join("?"*18)+")",
               (rule, version, day, ETF, MARK, 3, "lte", 10000, 9900, "daily", ts, ts,
                mode, state, MARK, MARK, ts, ts))


def remap(obj):
    if isinstance(obj, list):
        return [remap(x) for x in obj]
    if isinstance(obj, dict):
        return {remap(k): remap(v) for k, v in obj.items()}
    return {"A": A, "B": B, "E": ETF}.get(obj, obj)


def head(packet, name):
    return next(r for r in packet["signal_receipts"] if r["source"] == name)


def verify(packet):
    return verify_sources(packet["signals"], packet["signal_receipts"], as_of=DAY,
                          cutoff_at=demo.stamp(DAY), session="post_close", synthetic=False)


class ExportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.book = Path(tmp.name)/"demo.sqlite"
        rows = remap(demo.rows())
        cls.bundle = remap(demo.bundle())
        with Ledger(cls.book) as db:
            db.append(rows[:-1])
        with Ledger(cls.book, readonly=True) as db:
            refs = dict(opening=asdict(demo.capture_journal(db, demo.stamp(PRIOR))),
                        earlier=asdict(demo.capture_journal(db, demo.NOON)))
        with Ledger(cls.book) as db:
            db.append(rows[-1:])
        with Ledger(cls.book, readonly=True) as db:
            refs["closing"] = asdict(demo.capture_journal(db, demo.stamp(DAY)))
        cls.bundle["journal_receipts"] = refs

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.prepare_inputs()

    def prepare_inputs(self):
        self.paper = self.root/"paper"
        self.db = self.paper/"paper_forward.sqlite"
        self.report = make_paper(self.paper)
        self.alerts = self.root/"monitor.sqlite"
        make_monitor(self.alerts)
        self.radar = self.root/"market-radar.json"
        save(self.radar, radar())
        self.nav = self.root/"fund-nav.json"
        save(self.nav, funds())
        self.paths = dict(paper_dir=self.paper, radar_json=self.radar,
                          fund_nav_json=self.nav, alerts_db=self.alerts)
        self.options = dict(as_of=DAY, observed_at=SEEN, session="post_close", **self.paths)

    def export(self, **overrides):
        packet = export.export_signals(**dict(self.options, **overrides))
        text = json.dumps(packet, ensure_ascii=False)
        self.assertNotIn(MARK, text)
        self.assertNotIn(self.root.name, text)
        return packet

    def brief(self, packet, **options):
        bundle = dict(self.bundle, signals=packet["signals"], signal_receipts=packet["signal_receipts"])
        with Ledger(self.book, readonly=True) as db:
            db.pin_read()
            return demo.from_bundle(db, bundle, require_sources=True, require_journal=True,
                                    latest=True, **options)

    def grey(self, name, expected="error", **options):
        data = self.export(**options)
        self.assertEqual(head(data, name)["state"], expected, data["diagnostics"])
        self.assertEqual([r.source for r in verify(data)[0] if r.state != "ok"], [name])
        self.assertEqual(self.brief(data).status, "GREY")
        return data

    def monitor_sql(self, sql, args=()):
        with closing(sqlite3.connect(self.alerts)) as db:
            db.execute(sql, args)
            db.commit()

    def heartbeat(self, value):
        with closing(sqlite3.connect(self.alerts)) as db:
            alerts.set_runtime(db, "status", value, now=datetime.fromisoformat(value["heartbeat_at"]))

    def test_four_verified_zero_counts_and_captured_book_are_green(self):
        packet = self.export()
        self.assertEqual(packet["signals"], [])
        self.assertEqual(tuple(r["source"] for r in packet["signal_receipts"]), FEEDS)
        for item in packet["signal_receipts"]:
            body = item.copy()
            digest = body.pop("digest")
            self.assertEqual(receipt_digest(body, []), digest)
            self.assertEqual((body["protocol"], body["origin"], body["state"], body["row_count"]),
                             (PROTOCOL, "offline", "complete", 0))
            self.assertLess(body["updated_at"], body["observed_at"])
        self.assertTrue(complete(verify(packet)[0]), packet["diagnostics"])
        b = self.brief(packet)
        self.assertEqual((b.status, b.journal_scope), ("GREEN", "captured"))
        self.assertIn("🟢 休战日", b.title)

    def test_25_cells_protocol_digest_and_time_pins(self):
        for bad in ("missing", "missing_plan", "protocol", "digest", "late", "unplanned"):
            with self.subTest(bad=bad):
                path = self.root/bad
                make_paper(path, bad=bad, fills={0: ["buy"]})
                data = self.grey(PAPER, paper_dir=path)
                self.assertEqual(data["signals"], [])

    def test_report_must_match_latest_sqlite_receipt(self):
        report = self.report
        base = report["batch_reports"][paper.BATCH]
        for edits in (dict(issues=[MARK]), dict(due_day=PRIOR), dict(trade_fill_count=1),
                      dict(missing_keys=[MARK]), dict(checked_at=demo.stamp(DAY)),
                      dict(checked_at=DAY+"T14:59:00+08:00"), dict(checked_at=SEEN)):
            with self.subTest(fields=list(edits)):
                report["batch_reports"][paper.BATCH] = dict(base, **edits)
                save(self.paper/"paper-forward.json", report)
                self.grey(PAPER)
        report["batch_reports"][paper.BATCH] = base
        save(self.paper/"paper-forward.json", dict(report, zero_real_capital=1))
        self.grey(PAPER)

    def test_three_plans_merge_without_claiming_real_fills(self):
        path = self.root/"trio"
        make_paper(path, plans={0: ["open_buy"], 1: ["limit_buy"]*2, 2: ["open_buy"]})
        packet = self.export(paper_dir=path)
        self.assertEqual([r["strategy_group"] for r in packet["signals"]], ["trend_trio"]*3)
        b = self.brief(packet)
        self.assertEqual((b.status, len(b.items)), ("YELLOW", 1))
        self.assertIn("3 套同向合并", b.action)
        self.assertEqual(head(packet, PAPER)["updated_at"], CHECKED)

    def test_paper_only_settlements_distinct_from_next_orders(self):
        root = self.root/"trades"
        make_paper(root, plans={3: ["stop_sell"], 4: ["open_sell", "limit_sell"]},
                   fills={0: ["buy", "buy"], 3: ["sell"]})
        packet = self.export(paper_dir=root)
        self.assertCountEqual([(s["stage"], s["direction"]) for s in packet["signals"]],
                              [("paper_settled", "add"), ("paper_settled", "reduce"),
                               ("near", "exit"), ("near", "reduce")])
        b = self.brief(packet)
        self.assertEqual(b.status, "YELLOW")
        self.assertIn("纸面模拟结算", b.action)
        self.assertNotIn("实际成交", render_markdown(b))

    def test_pre_open_reuses_verified_day_and_does_not_extend_lifetime(self):
        self.assertEqual(head(self.pre_open_pair(), ALERTS)["valid_until"], NEXT+HB[10:]+"+08:00")

    def pre_open_pair(self):
        first = self.export()
        morning = self.export(observed_at=NEXT+"T08:45:00+08:00", session="pre_open")
        for source in FEEDS:
            a, b = head(first, source), head(morning, source)
            self.assertEqual(b["state"], "complete")
            self.assertNotEqual(a["observed_at"], b["observed_at"])
            self.assertEqual((a["updated_at"], a["valid_until"]), (b["updated_at"], b["valid_until"]))
        checks, _ = verify_sources(morning["signals"], morning["signal_receipts"], as_of=DAY,
                                   cutoff_at=NEXT+"T08:45:00+08:00", session="pre_open",
                                   synthetic=False, previous=verify(first)[0])
        self.assertTrue(complete(checks))
        return first

    def test_holiday_pre_open(self):
        from etf_monitor.calendar import OFFICIAL
        from tools.personal_cio.signal_receipts import _HOLIDAYS
        self.assertEqual(_HOLIDAYS, OFFICIAL)
        day = "2026-12-31"
        with patch.dict(globals(), DAY=day, PRIOR="2026-12-30", NEXT="2027-01-04",
                        HB=day+HB[10:], CHECKED=day+CHECKED[10:], SEEN=day+SEEN[10:]):
            self.root /= "holiday"
            self.root.mkdir()
            self.prepare_inputs()
            data = self.pre_open_pair()
            self.assertEqual(head(data, ALERTS)["valid_until"], NEXT+"T09:29:59.999999+08:00")
            checks, _ = verify_sources(data["signals"], data["signal_receipts"], as_of=DAY,
                                       cutoff_at=NEXT+"T09:30:00+08:00", session="pre_open", synthetic=False)
            self.assertTrue(all(c.state == "expired" for c in checks))

    def test_radar_core_clock_not_share_refresh_and_no_action(self):
        obj = radar()
        obj["items"][0]["above_ma20"] = False
        save(self.radar, obj)
        packet = self.export()
        row, = packet["signals"]
        self.assertEqual((row["source"], row["direction"], row["stage"]), (RADAR, "watch", "quote"))
        self.assertEqual(row["observed_at"], obj["core_updated_at"])
        self.assertEqual(head(packet, RADAR)["updated_at"], obj["core_updated_at"])
        self.assertEqual(self.brief(packet).status, "GREEN")
        for edits in (dict(status="blocked"), dict(stale=True), dict(stale=0),
                      dict(core_updated_at=demo.stamp(PRIOR)), dict(core_updated_at=demo.stamp(DAY)),
                      dict(trade_day=PRIOR), dict(schema_version="2.0"), dict(items=obj["items"][:-1]),
                      dict(items=[obj["items"][0]]*14), dict(ready_count=13)):
            with self.subTest(keys=list(edits)):
                save(self.radar, dict(obj, **edits))
                self.grey(RADAR)

    def test_degraded_radar_cannot_supply_or_close_signals(self):
        obj = radar()
        obj["items"][-1].update(status="missing", trade_day=None)
        obj["items"][0]["above_ma60"] = False
        save(self.radar, dict(obj, status="degraded", ready_count=13))
        packet = self.grey(RADAR, "partial")
        self.assertEqual(head(packet, RADAR)["row_count"], 1)
        self.assertFalse(verify(packet)[1])

    def test_complete_digest_precedes_holding_filter(self):
        obj = radar()
        obj["items"][-1]["above_ma20"] = False
        save(self.radar, obj)
        packet = self.export()
        self.assertEqual(self.brief(packet).filtered_count, 1)
        self.assertEqual(head(packet, RADAR)["row_count"], 1)
        packet["signals"].clear()
        self.assertEqual(self.brief(packet).status, "GREY")

    def test_incomplete_or_unconfirmed_nav_is_partial(self):
        for bad in ([], nav()[1:], nav()[1:]+[nav()[-1]], [dict(nav()[0], FHSP=MARK), *nav()[1:]],
                    [dict(nav()[0], FHFCZ=1), *nav()[1:]], [dict(nav()[0], JZZZL="7"), *nav()[1:]],
                    [dict(nav()[0], SHZT=None), *nav()[1:]], [None]+nav()[1:],
                    [dict(nav()[0], FCODE=A), *nav()[1:]]):
            with self.subTest(history=len(bad)):
                obj = funds()
                obj["funds"][B] = bad
                save(self.nav, obj)
                self.grey(FUNDS, "partial")
        obj = funds()
        obj["funds"].pop(B)
        obj["funds"][A] = nav("1.04")
        save(self.nav, obj)
        packet = self.grey(FUNDS, "partial")
        self.assertEqual(head(packet, FUNDS)["row_count"], 1)
        self.assertEqual(verify(packet)[1], ())

    def test_fund_rebound_and_breakdown_have_all_redemption_lots(self):
        obj = funds()
        obj["funds"].update({A: nav("1.04"), B: nav("0.88", "0.91")})
        save(self.nav, obj)
        packet = self.export()
        self.assertTrue(complete(verify(packet)[0]))
        self.assertEqual({s["summary"].split("，")[0] for s in packet["signals"]},
                         {"反弹减仓窗口", "破位控险复核"})
        self.assertTrue(all((s["direction"], s["stage"]) == ("exit", "triggered")
                            for s in packet["signals"]))
        b = self.brief(packet)
        self.assertEqual(b.status, "RED")
        self.assertEqual(sorted(l.symbol for l in b.redemption_lots), [A, A, B])
        self.assertEqual({l.short_holding for l in b.redemption_lots if l.symbol == A}, {False, True})
        self.assertIn(CHECKLIST, render_markdown(b))
        self.assertNotIn("免赎回费", json.dumps(packet, ensure_ascii=False)+render_markdown(b))

    def test_suspended_redemption_and_weak_nav_never_emit_exit(self):
        obj = funds()
        obj["funds"].update({A: nav("1.04"), B: nav("0.88", "0.91"), "025500": nav("0.99")})
        for c in (A, B):
            obj["funds"][c][0]["SHZT"] = "暂停赎回"
        save(self.nav, obj)
        packet = self.export()
        self.assertEqual({s["symbol"] for s in packet["signals"]}, {B, "025500"})
        self.assertTrue(all((s["direction"], s["stage"]) == ("risk", "near") for s in packet["signals"]))
        self.assertEqual(self.brief(packet).status, "YELLOW")

    def test_missing_heartbeat_off_hours_stale_and_failed_poll(self):
        for edits in (dict(monitoring_open=False), dict(quote_ok=False), dict(calendar_ok=False),
                      dict(quote_reason=MARK), dict(checked_at=DAY+"T14:55:00"),
                      poll(DAY+"T14:59:52"), poll(PRIOR+"T15:00:00"), poll(DAY+"T20:00:00"),
                      dict(triggered=[999])):
            with self.subTest(changes=list(edits)):
                self.heartbeat(dict(poll(), **edits))
                self.grey(ALERTS)
        self.monitor_sql("DELETE FROM alert_runtime")
        self.grey(ALERTS)

    def test_poll_requires_coverage_of_active_rules(self):
        for states in ({}, {ETF: {"state": "delayed", "reason": MARK}},
                       {ETF: {"state": "ok", "quote_time": DAY+"T14:57:00"}}):
            self.heartbeat(dict(poll(), code_states=states))
            self.grey(ALERTS, "partial")
        self.heartbeat(poll())
        self.monitor_sql("UPDATE alert_rules SET last_triggered_day=? WHERE id=1", (DAY,))
        self.grey(ALERTS, "partial")

    def test_intraday_heartbeat_has_30_second_deadline(self):
        self.heartbeat(poll(DAY+"T10:05:01"))
        for seconds, state in ((31, "complete"), (32, "error")):
            packet = self.export(observed_at=DAY+f"T10:05:{seconds}+08:00", session="intraday")
            h = head(packet, ALERTS)
            self.assertEqual(h["state"], state)
            self.assertEqual(h["valid_until"], DAY+"T10:05:31+08:00")
            self.assertNotEqual(head(packet, PAPER)["state"], "complete")

    def test_alert_modes_merge_no_deleted_test_prior_or_cancelled(self):
        with closing(sqlite3.connect(self.alerts)) as db:
            event(db)
            event(db, mode="qq", state="accepted")
            event(db, 2)
            event(db, 3, mode="test")
            event(db, 3, mode="qq", state="cancelled")
            event(db, 3, day=PRIOR)
            db.commit()
        packet = self.export()
        row, = packet["signals"]
        self.assertEqual((row["source"], row["symbol"], row["stage"], row["direction"]),
                         (ALERTS, ETF, "triggered", "watch"))
        self.assertEqual(head(packet, ALERTS)["updated_at"], HB+"+08:00")
        self.assertEqual(self.brief(packet).status, "RED")
        self.assertNotIn("9900", row["summary"])

    def test_once_alert_cross_mode_and_price_consistency(self):
        with closing(sqlite3.connect(self.alerts)) as db:
            event(db)
            event(db, mode="qq", state="rejected")
            db.execute("UPDATE alert_events SET frequency='once',dedup_period='ONCE',direction='gte',"
                       "quote_price=10000")
            db.execute("UPDATE alert_rules SET frequency='once',status='triggered',direction='gte' WHERE id=1")
            db.commit()
        self.assertEqual(head(self.export(), ALERTS)["row_count"], 1)
        self.monitor_sql("UPDATE alert_events SET quote_price=9999")
        self.grey(ALERTS)

    def test_orphan_alert_is_not_a_deleted_rule(self):
        with closing(sqlite3.connect(self.alerts)) as db:
            event(db, 9)
            db.commit()
        self.grey(ALERTS)

    def test_trigger_preserved_with_unrelated_gap(self):
        with closing(sqlite3.connect(self.alerts)) as db:
            event(db)
            db.commit()
        packet = self.export(radar_json=None)
        b = self.brief(packet)
        self.assertEqual(b.status, "RED")
        self.assertIn("雷达", "".join(b.unknown_scope))
        self.assertIn("未核范围", render_markdown(b))

    def test_sqlite_read_only_no_private_columns_and_byte_identical(self):
        files = (self.db, self.alerts, self.nav, self.radar, self.paper/"paper-forward.json")
        def hashes():
            return [hashlib.sha256(p.read_bytes()).hexdigest() for p in files]
        before = hashes()
        opened, controls, columns = [], [], []
        connect = sqlite3.connect
        def inspect(uri, /, **kwargs):
            self.assertTrue(kwargs["uri"])
            self.assertIn("?mode=ro", uri)
            opened.append(uri)
            db = connect(uri, **kwargs)
            def audit(op, table, field, *unused):
                if op == sqlite3.SQLITE_READ and table.startswith("alert_"):
                    columns.append(field)
                if op == sqlite3.SQLITE_PRAGMA and table == "query_only" and field == "ON":
                    controls.append(uri)
                return sqlite3.SQLITE_OK
            db.set_authorizer(audit)
            return db
        with patch.object(sqlite3, "connect", side_effect=inspect):
            packet = self.export()
            self.assertTrue(complete(verify(packet)[0]), packet["diagnostics"])
        self.assertEqual(len(opened), 2)
        self.assertEqual(opened, controls)
        self.assertIn("quote_price", columns)
        self.assertFalse({"message", "note", "short_code", "detail", "name"} & set(columns))
        self.assertEqual(hashes(), before)

    def test_both_databases_reject_all_three_sidecars(self):
        for file, source in ((self.db, PAPER), (self.alerts, ALERTS)):
            for suffix in ("-wal", "-shm", "-journal"):
                with self.subTest(source=source, suffix=suffix):
                    sidecar = file.with_name(file.name+suffix)
                    sidecar.touch()
                    try:
                        packet = self.grey(source)
                        self.assertIn("live_database", [r["reason"] for r in packet["diagnostics"]])
                    finally:
                        sidecar.unlink()

    def test_offline_imports_and_runtime_guards(self):
        files = list((Path(__file__).resolve().parents[1]/"tools").glob("cio_signal*.py"))
        self.assertGreaterEqual(len(files), 4)
        for path in files:
            tree = ast.parse(path.read_text(encoding="utf8"))
            modules = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
            modules.update(a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names)
            self.assertFalse({m.split(".")[0] for m in modules} &
                             {"requests", "urllib", "http", "socket", "subprocess", "httpx"})
        with (patch.object(fund_review, "_fetch_all", side_effect=AssertionError),
              patch("requests.sessions.Session.request", side_effect=AssertionError),
              patch("socket.socket.connect", side_effect=AssertionError)):
            self.assertTrue(complete(verify(self.export())[0]))

    def cli(self, *args):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = export.main(list(args))
        text = stdout.getvalue()+stderr.getvalue()
        self.assertNotIn(self.root.name, text)
        self.assertNotIn(MARK, text)
        return code, json.loads(stdout.getvalue()) if stdout.getvalue() else None

    def test_cli_status_and_no_default_discovery(self):
        args = ["--as-of", DAY, "--observed-at", SEEN, "--session", "post_close"]
        with patch("tools.cio_signal_inputs._regular", side_effect=AssertionError):
            code, packet = self.cli(*args)
        self.assertEqual(code, 1)
        self.assertEqual(len(packet["signal_receipts"]), 4)
        for h in packet["signal_receipts"]:
            self.assertEqual(h["state"], "error")
            self.assertIsNone(h["updated_at"])
        self.assertEqual(self.brief(packet).status, "GREY")
        for name, path in self.paths.items():
            args.extend(("--"+name.replace("_", "-"), str(path)))
        self.assertEqual(self.cli(*args), (0, self.export()))
        self.nav.write_text('{"bad": "'+MARK, encoding="utf8")
        status, packet = self.cli(*args)
        self.assertEqual((status, head(packet, FUNDS)["state"]), (1, "error"))
        self.assertEqual(self.cli(*args, "--bad", MARK), (2, None))

    def test_unsafe_paths_and_bad_time_fail_before_access(self):
        for value in ("//invalid/share/fixture", "https://invalid", "data/PeRsOnAl/"+MARK,
                      "data/../"+MARK, "data/PERSON~1/"+MARK, "file:fixture", "data./personal/file"):
            with self.subTest(kind=value.split("/")[0]):
                with self.assertRaises(InvalidPath):
                    local_input(value)
                self.assertEqual(self.cli("--as-of", DAY, "--observed-at", SEEN, "--session",
                                          "post_close", "--alerts-db", value), (2, None))
        for value in (SEEN[:-6], SEEN[:-6]+"Z", MARK, demo.stamp(PRIOR)):
            self.assertEqual(self.cli("--as-of", DAY, "--observed-at", value,
                                      "--session", "post_close"), (2, None))

    def test_bad_inputs_do_not_leak_or_erase_other_feeds(self):
        self.radar.write_text('{"stale":false,"stale":false}', encoding="utf8")
        self.grey(RADAR)
        missing = self.root/MARK
        self.assertEqual(head(self.export(alerts_db=missing), ALERTS)["state"], "error")
        self.assertFalse(missing.exists())

    def test_unclocked_error_is_a_verified_gap_only_and_keeps_prior_cursor(self):
        previous = self.brief(self.export())
        packet = self.export(alerts_db=None)
        b = self.brief(packet, previous=previous)
        old, current = previous.source_checks[-1], b.source_checks[-1]
        self.assertEqual((current.state, current.last_version), ("error", old.last_version))
        self.assertIn("价格预警来源失败", render_markdown(b))
        h = head(packet, ALERTS)
        h["digest"] = "0"*64
        self.assertEqual(verify(packet)[0][-1].state, "invalid")
        for change in (dict(state="complete"), dict(state="partial"),
                       dict(state="error", valid_until=SEEN)):
            h.update(change)
            h.pop("digest")
            h["digest"] = receipt_digest(h, [])
            self.assertEqual(verify(packet)[0][-1].state, "invalid")


if __name__ == "__main__":
    unittest.main()
