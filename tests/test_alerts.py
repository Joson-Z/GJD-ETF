from __future__ import annotations

import json
import tempfile
import threading
import time
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from etf_monitor import alerts, alerts_api, push, quotes
from etf_monitor.core import Settings, connect
from etf_monitor.push import PushError, Rejected


def make_settings(db_path: Path) -> Settings:
    return Settings(
        db_path=db_path,
        groups={"半导体设备材料": ("588170",)},
        provider="sina",
        workers=2,
        threshold=2.0,
        history_days=20,
        min_samples=10,
        settle_seconds=8,
        notice_days=30,
        notice_pages=2,
        extra_closed=frozenset(),
        extra_open=frozenset(),
    )


class FakeQuoteProvider:
    name = "fake"

    def __init__(self) -> None:
        self.snapshots: dict[str, quotes.QuoteSnapshot] = {}
        self.error: Exception | None = None
        self.calls: int = 0

    def set(
        self,
        code: str,
        price: str,
        quote_time: datetime,
        sample_time: datetime,
        *,
        name: str | None = None,
        status: str = "trading",
        prev_close: str = "0.760",
        override_code: str | None = None,
    ) -> None:
        meta = quotes.classify_security(code)
        self.snapshots[code] = quotes.QuoteSnapshot(
            code=override_code or meta.code,
            market=meta.market,
            name=name or ("科创半导体 ETF 华夏" if code == "588170" else "台海核电"),
            kind=meta.kind,
            decimals=meta.decimals,
            last_price=quotes.price_from_quote(price, allow_zero=True),
            prev_close=quotes.price_from_quote(prev_close, allow_zero=True),
            quote_time=quote_time,
            sample_time=sample_time,
            status=status,
            source="fake",
        )

    def fetch_snapshots(self, codes, *, now=None):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return {c: self.snapshots[c] for c in codes if c in self.snapshots}


class FakeQQSender:
    channel = "qq"

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.behavior: list[object] = []  # str | Exception

    def send(self, title: str, content: str) -> str | None:
        if self.behavior:
            action = self.behavior.pop(0)
            if isinstance(action, Exception):
                raise action
            self.sent.append((title, content))
            return str(action)
        self.sent.append((title, content))
        return f"qqmsg-{len(self.sent)}"


class QuoteParsingAndValidationTests(unittest.TestCase):
    def test_classification_precision_and_feeder_hint(self):
        etf = quotes.classify_security("588170")
        self.assertEqual((etf.market, etf.kind, etf.decimals), ("sh", "etf", 3))
        stock = quotes.classify_security("002366")
        self.assertEqual((stock.market, stock.kind, stock.decimals), ("sz", "stock", 2))

        self.assertEqual(quotes.parse_price_int("0.750", 3), 7500)
        self.assertEqual(quotes.parse_price_int("5.84", 2), 58400)
        with self.assertRaises(ValueError):
            quotes.parse_price_int("0.7505", 3)
        with self.assertRaises(ValueError):
            quotes.parse_price_int("5.845", 2)
        with self.assertRaises(ValueError):
            quotes.parse_price_int("-1", 2)

        with self.assertRaises(quotes.UnsupportedSecurityError) as ctx:
            quotes.classify_security("024418")
        self.assertIsNotNone(ctx.exception.suggestion)
        self.assertEqual(ctx.exception.suggestion["etf_code"], "588170")

        with self.assertRaises(quotes.UnsupportedSecurityError):
            quotes.classify_security("999999")

    def test_tencent_and_sina_parsers(self):
        now = datetime(2026, 12, 22, 14, 46, 12)
        t_fields = ["1"] * 82
        t_fields[1] = "科创半导体ETF华夏"
        t_fields[2] = "588170"
        t_fields[3] = "0.749"
        t_fields[4] = "0.760"
        t_fields[5] = "0.758"
        t_fields[6] = "12345"
        t_fields[9] = "0.748"
        t_fields[19] = "0.749"
        t_fields[30] = "20261222144610"
        t_fields[33] = "0.761"
        t_fields[34] = "0.745"
        t_fields[35] = "0.749/12345/924640"
        t_fields[40] = ""
        t_fields[72] = "93879447000"
        t_fields[78] = "0.7485"
        t_payload = f'v_sh588170="{"~".join(t_fields)}";'
        res_t = quotes.parse_tencent_payload(t_payload, [quotes.classify_security("588170")], now)
        self.assertIn("588170", res_t)
        self.assertEqual(res_t["588170"].last_price, 7490)
        self.assertEqual(res_t["588170"].high_price, 7610)
        self.assertEqual(res_t["588170"].low_price, 7450)
        self.assertEqual(res_t["588170"].volume, 1234500.0)
        self.assertEqual(res_t["588170"].iopv, 7485)
        self.assertEqual(res_t["588170"].total_shares, 93879447000)
        self.assertEqual(res_t["588170"].quote_time, datetime(2026, 12, 22, 14, 46, 10))

        s_fields = ["0"] * 33
        s_fields[0] = "融发核电"
        s_fields[1] = "5.80"
        s_fields[2] = "5.81"
        s_fields[3] = "5.85"
        s_fields[8] = "9999"
        s_fields[30] = "2026-12-22"
        s_fields[31] = "14:46:10"
        s_fields[32] = "00"
        s_payload = f'var hq_str_sz002366="{",".join(s_fields)}";'
        res_s = quotes.parse_sina_payload(s_payload, [quotes.classify_security("002366")], now)
        self.assertIn("002366", res_s)
        self.assertEqual(res_s["002366"].last_price, 58500)
        self.assertEqual(res_s["002366"].decimals, 2)


class AlertEngineAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "monitor.sqlite"
        self.settings = make_settings(self.db_path)
        self.config = alerts.AlertConfig(enabled=True, push_mode="push", poll_seconds=10, ttl_seconds=60)
        self.provider = FakeQuoteProvider()
        self.sender = FakeQQSender()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_588170_sequence_triggers_each_rule_once(self):
        clock = [datetime(2026, 12, 22, 10, 0, 0)]
        monitor = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=clock[0])
            alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="gte", target_price="0.770", frequency="daily", push_authorized=True, now=clock[0])

            prices = ["0.762", "0.750", "0.749", "0.751", "0.770", "0.771"]
            for idx, price in enumerate(prices):
                t = datetime(2026, 12, 22, 10, 1, idx * 10)
                clock[0] = t + timedelta(seconds=1)
                self.provider.set("588170", price, t, clock[0])
                monitor.step(db)

            self.assertEqual(len(self.sender.sent), 2)
            self.assertIn("最新价 0.750 元，已达到你设置的 0.750 元", self.sender.sent[0][1])
            self.assertIn("最新价 0.770 元，已达到你设置的 0.770 元", self.sender.sent[1][1])
            self.assertIn("本条今天不再重复提醒", self.sender.sent[0][1])

            _, events = alerts.list_rules_and_events(db, today=date(2026, 12, 22), monitoring_open=True)
            self.assertEqual(len(events), 2)
            for ev in events:
                self.assertEqual(ev["state"], "accepted")
                self.assertIsNotNone(ev["quote_time"])
                self.assertIsNotNone(ev["sample_time"])
                self.assertIsNotNone(ev["submitted_at"])
                self.assertIsNotNone(ev["responded_at"])
                latency = (datetime.fromisoformat(ev["submitted_at"]) - datetime.fromisoformat(ev["sample_time"])).total_seconds()
                self.assertLessEqual(latency, 2.0)

    def test_gap_open_next_day_daily_vs_once_and_lunch_no_reset(self):
        clock = [datetime(2026, 12, 22, 9, 30, 5)]
        monitor = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            created_at = datetime(2026, 12, 22, 9, 29, 0)
            alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=created_at)
            alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", frequency="once", push_authorized=True, now=created_at)

            # Day 1 open gap down to 0.748 -> both daily and once trigger
            self.provider.set("588170", "0.748", datetime(2026, 12, 22, 9, 30, 3), clock[0])
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 2)
            self.assertIn("已跌至你设置的 0.750 元以下", self.sender.sent[0][1])
            self.assertIn("本条仅提醒一次，已停止监控", self.sender.sent[1][1])

            # Afternoon after lunch break -> MUST NOT reset daily or once
            clock[0] = datetime(2026, 12, 22, 13, 0, 5)
            self.provider.set("588170", "0.748", datetime(2026, 12, 22, 13, 0, 3), clock[0])
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 2)

            # Next trading day (2026-12-23) open 0.748 -> daily triggers again, once stays stopped
            clock[0] = datetime(2026, 12, 23, 9, 30, 5)
            self.provider.set("588170", "0.748", datetime(2026, 12, 23, 9, 30, 3), clock[0])
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 3)

    def test_stock_002366_gap_up_two_decimals(self):
        clock = [datetime(2026, 12, 22, 14, 10, 5)]
        monitor = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            alerts.create_rule(db, code="002366", name="融发核电", direction="gte", target_price="5.84", frequency="daily", push_authorized=True, now=datetime(2026, 12, 22, 14, 9, 0))
            self.provider.set("002366", "5.83", datetime(2026, 12, 22, 14, 10, 3), clock[0], name="融发核电")
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            clock[0] = datetime(2026, 12, 22, 14, 10, 15)
            self.provider.set("002366", "5.85", datetime(2026, 12, 22, 14, 10, 13), clock[0], name="融发核电")
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 1)
            self.assertIn("最新价 5.85 元，已涨至你设置的 5.84 元以上", self.sender.sent[0][1])

    def test_stale_old_lunch_suspended_closed_closing_tick_and_network_recovery(self):
        clock = [datetime(2026, 12, 22, 10, 30, 0)]
        monitor = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=clock[0])

            # 1. Stale (>30s)
            self.provider.set("588170", "0.740", datetime(2026, 12, 22, 10, 29, 20), clock[0])
            monitor.step(db)
            # 2. Previous day
            self.provider.set("588170", "0.740", datetime(2026, 12, 21, 10, 29, 55), clock[0])
            monitor.step(db)
            # 3. Suspended
            self.provider.set("588170", "0.740", datetime(2026, 12, 22, 10, 29, 58), clock[0], status="suspended")
            monitor.step(db)
            # 4. Zero price
            self.provider.set("588170", "0.000", datetime(2026, 12, 22, 10, 29, 59), clock[0])
            monitor.step(db)
            # 5. Wrong code
            self.provider.set("588170", "0.740", datetime(2026, 12, 22, 10, 29, 59), clock[0], override_code="510300")
            monitor.step(db)
            # 6. Lunch break (12:00)
            clock[0] = datetime(2026, 12, 22, 12, 0, 5)
            self.provider.set("588170", "0.740", datetime(2026, 12, 22, 12, 0, 0), clock[0])
            monitor.step(db)
            # 7. Closed weekend (2026-12-26 Saturday)
            clock[0] = datetime(2026, 12, 26, 10, 0, 5)
            self.provider.set("588170", "0.740", datetime(2026, 12, 26, 10, 0, 0), clock[0])
            monitor.step(db)
            # 8. Network outage then recovery at non-triggering price (missed touch is NOT backfilled)
            clock[0] = datetime(2026, 12, 22, 14, 0, 5)
            self.provider.error = quotes.QuoteError("模拟断网")
            monitor.step(db)
            self.provider.error = None
            clock[0] = datetime(2026, 12, 22, 14, 2, 5)
            self.provider.set("588170", "0.760", datetime(2026, 12, 22, 14, 2, 0), clock[0])
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            # 9. Closing valid last tick within 30s grace window (15:00:10 polling 15:00:00 tick) -> MUST trigger
            clock[0] = datetime(2026, 12, 22, 15, 0, 10)
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 15, 0, 0), clock[0])
            monitor.step(db)
            self.assertEqual(len(self.sender.sent), 1)

    def test_concurrency_restart_edit_pause_delete_and_expiry(self):
        clock = [datetime(2026, 12, 22, 10, 0, 0)]
        with connect(self.db_path) as db:
            r1 = alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=clock[0])
            snap = quotes.QuoteSnapshot(
                code="588170", market="sh", name="科创半导体 ETF 华夏", kind="etf", decimals=3,
                last_price=7490, prev_close=7600,
                quote_time=datetime(2026, 12, 22, 10, 1, 0), sample_time=datetime(2026, 12, 22, 10, 1, 2),
                status="trading", source="fake",
            )
            # Simulate concurrent evaluation threads -> only 1 event created
            created_all = []
            def worker():
                with connect(self.db_path) as cdb:
                    created_all.extend(alerts.evaluate_snapshot(cdb, snap, date(2026, 12, 22), delivery_mode="qq", now=snap.sample_time))
            threads = [threading.Thread(target=worker) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(len(created_all), 1)

            # Pause rule BEFORE dispatch -> pending event must be cancelled, zero sends
            alerts.update_rule(db, int(r1["id"]), action="pause", now=datetime(2026, 12, 22, 10, 1, 3))
            res = alerts.dispatch_pending_events(db, self.sender, now_fn=lambda: datetime(2026, 12, 22, 10, 1, 4))
            self.assertEqual(len(self.sender.sent), 0)
            ev = db.execute("SELECT state FROM alert_events WHERE id=?", (created_all[0],)).fetchone()
            self.assertEqual(ev["state"], "cancelled")

            # Resume does NOT reset version; edit price DOES increment version and recount
            resumed = alerts.update_rule(db, int(r1["id"]), action="resume", now=datetime(2026, 12, 22, 10, 2, 0))
            self.assertEqual(resumed["version"], 1)
            edited = alerts.update_rule(db, int(r1["id"]), target_price="0.755", now=datetime(2026, 12, 22, 10, 3, 0))
            self.assertEqual(edited["version"], 2)
            self.assertTrue(edited["recounted"])

            # New version triggers and simulates crash mid-send ('sending' -> restart -> 'unknown', no resend)
            snap2 = quotes.QuoteSnapshot(
                code="588170", market="sh", name="科创半导体 ETF 华夏", kind="etf", decimals=3,
                last_price=7540, prev_close=7600,
                quote_time=datetime(2026, 12, 22, 10, 4, 0), sample_time=datetime(2026, 12, 22, 10, 4, 2),
                status="trading", source="fake",
            )
            ids2 = alerts.evaluate_snapshot(db, snap2, date(2026, 12, 22), delivery_mode="qq", now=snap2.sample_time)
            self.assertEqual(len(ids2), 1)
            with db:
                db.execute("UPDATE alert_events SET state='sending', submitted_at=? WHERE id=?", (snap2.sample_time.isoformat(), ids2[0]))
            recovered = alerts.recover_inflight_events(db, force_all=True, now=datetime(2026, 12, 22, 10, 4, 10))
            self.assertEqual(recovered, 1)
            ev2 = db.execute("SELECT state FROM alert_events WHERE id=?", (ids2[0],)).fetchone()
            self.assertEqual(ev2["state"], "unknown")
            alerts.dispatch_pending_events(db, self.sender, now_fn=lambda: datetime(2026, 12, 22, 10, 4, 12))
            self.assertEqual(len(self.sender.sent), 0)

            # Soft delete keeps history queryable
            alerts.delete_rule(db, int(r1["id"]), now=datetime(2026, 12, 22, 10, 5, 0))
            rules_left, events_hist = alerts.list_rules_and_events(db, today=date(2026, 12, 22))
            self.assertEqual(len(rules_left), 0)
            self.assertEqual(len(events_hist), 2)

    def test_qq_outcomes_record_mode_and_briefing_isolation(self):
        t0 = datetime(2026, 12, 22, 14, 30, 5)
        with connect(self.db_path) as db:
            # 14:30 briefing delivery in deliveries table
            brief_sender = FakeQQSender()
            brief_state = push.send(db, brief_sender, date(2026, 12, 22), "14:30", "国家队 ETF 简报｜2026-12-22 14:30", "正文")
            self.assertEqual(brief_state, "accepted")

            # Record-only mode: zero outbound QQ calls; submitted_at & responded_at MUST be None
            r_rec = alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", now=t0 - timedelta(minutes=1))
            snap = quotes.QuoteSnapshot(
                code="588170", market="sh", name="科创半导体 ETF 华夏", kind="etf", decimals=3,
                last_price=7490, prev_close=7600, quote_time=datetime(2026, 12, 22, 14, 30, 2),
                sample_time=t0, status="trading", source="fake",
            )
            ids = alerts.evaluate_snapshot(db, snap, date(2026, 12, 22), delivery_mode="record", now=t0)
            self.assertEqual(len(ids), 1)
            self.assertEqual(len(self.sender.sent), 0)
            rec_ev = db.execute("SELECT state, quote_time, sample_time, submitted_at, responded_at FROM alert_events WHERE id=?", (ids[0],)).fetchone()
            self.assertEqual(rec_ev["state"], "recorded")
            self.assertIsNotNone(rec_ev["quote_time"])
            self.assertIsNotNone(rec_ev["sample_time"])
            self.assertIsNone(rec_ev["submitted_at"])
            self.assertIsNone(rec_ev["responded_at"])

            # Retryable rate-limit -> succeeds on attempt 2
            r_rl = alerts.create_rule(db, code="002366", name="融发核电", direction="gte", target_price="5.84", push_authorized=True, now=t0 - timedelta(minutes=1))
            snap_s = quotes.QuoteSnapshot(
                code="002366", market="sz", name="融发核电", kind="stock", decimals=2,
                last_price=58500, prev_close=58000, quote_time=datetime(2026, 12, 22, 14, 30, 3),
                sample_time=t0, status="trading", source="fake",
            )
            id_rl = alerts.evaluate_snapshot(db, snap_s, date(2026, 12, 22), delivery_mode="qq", now=t0)[0]
            self.sender.behavior = [Rejected("QQ 返回 429 限流"), "qq-ok-2"]
            res1 = alerts.dispatch_pending_events(db, self.sender, now_fn=lambda: t0 + timedelta(seconds=1))
            self.assertEqual(res1[0][1], "pending")
            res2 = alerts.dispatch_pending_events(db, self.sender, now_fn=lambda: t0 + timedelta(seconds=5))
            self.assertEqual(res2[0][1], "accepted")

            # Hard rejection & timeout unknown & 60s expiry
            r_rej = alerts.create_rule(db, code="510300", name="沪深300ETF", direction="lte", target_price="4.000", push_authorized=True, now=t0 - timedelta(minutes=1))
            r_unk = alerts.create_rule(db, code="510500", name="中证500ETF", direction="lte", target_price="6.000", push_authorized=True, now=t0 - timedelta(minutes=1))
            r_exp = alerts.create_rule(db, code="512100", name="中证1000ETF", direction="lte", target_price="2.500", push_authorized=True, now=t0 - timedelta(minutes=1))
            for code, name, px in [("510300", "沪深300ETF", 39000), ("510500", "中证500ETF", 59000), ("512100", "中证1000ETF", 24000)]:
                s = quotes.QuoteSnapshot(code=code, market="sh", name=name, kind="etf", decimals=3, last_price=px, prev_close=px,
                                         quote_time=datetime(2026, 12, 22, 14, 30, 3), sample_time=t0, status="trading", source="fake")
                alerts.evaluate_snapshot(db, s, date(2026, 12, 22), delivery_mode="qq", now=t0)
            self.sender.behavior = [Rejected("QQ 返回 11251 权限不足"), PushError("QQ 请求结果未知 (ReadTimeout)")]
            res3 = alerts.dispatch_pending_events(db, self.sender, now_fn=lambda: t0 + timedelta(seconds=2))
            states_by_rule = {row["rule_id"]: row["state"] for row in db.execute("SELECT rule_id, state FROM alert_events")}
            self.assertEqual(states_by_rule[int(r_rej["id"])], "rejected")
            self.assertEqual(states_by_rule[int(r_unk["id"])], "unknown")

            # Expire remaining pending event after >60s
            with db:
                db.execute("UPDATE alert_events SET state='pending' WHERE rule_id=?", (int(r_exp["id"]),))
            res4 = alerts.dispatch_pending_events(db, self.sender, now_fn=lambda: t0 + timedelta(seconds=65), ttl_seconds=60)
            self.assertEqual(res4[0][1], "expired")

            # Verify deliveries table untouched by alert events
            deliv_count = db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]
            self.assertEqual(deliv_count, 1)

    def test_p0_1_once_rule_retries_and_expires_with_no_active_rules_or_quote_error(self):
        clock = [datetime(2026, 12, 22, 10, 0, 5)]
        cfg = alerts.AlertConfig(enabled=True, push_mode="push", poll_seconds=10, ttl_seconds=60, max_attempts=2)
        monitor = alerts.AlertMonitor(
            self.settings, cfg, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            r_once = alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="once", push_authorized=True, now=clock[0] - timedelta(minutes=1),
            )
            # First attempt rate-limited; once rule immediately leaves active set
            self.sender.behavior = [Rejected("QQ 返回 429 限流"), "qq-retry-ok"]
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 10, 0, 2), clock[0])
            monitor.step(db)
            ev = db.execute("SELECT state, attempts FROM alert_events WHERE rule_id=?", (r_once["id"],)).fetchone()
            self.assertEqual((ev["state"], ev["attempts"]), ("pending", 1))
            self.assertEqual(db.execute("SELECT status FROM alert_rules WHERE id=?", (r_once["id"],)).fetchone()["status"], "triggered")

            # 10s later: zero active rules AND even quote provider error -> MUST still retry pending event!
            clock[0] = datetime(2026, 12, 22, 10, 0, 15)
            self.provider.error = quotes.QuoteError("行情源故障")
            monitor.step(db)
            ev2 = db.execute("SELECT state, attempts, short_code FROM alert_events WHERE rule_id=?", (r_once["id"],)).fetchone()
            self.assertEqual((ev2["state"], ev2["attempts"], ev2["short_code"]), ("accepted", 2, "qq-retry-ok"))

            # Expiry case: once rule repeatedly rate-limited past 60s TTL with zero active rules
            self.provider.error = None
            cfg3 = alerts.AlertConfig(enabled=True, push_mode="push", poll_seconds=10, ttl_seconds=60, max_attempts=5)
            monitor3 = alerts.AlertMonitor(
                self.settings, cfg3, self.provider,
                sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
            )
            clock[0] = datetime(2026, 12, 22, 10, 5, 5)
            r_exp = alerts.create_rule(
                db, code="002366", name="融发核电",
                direction="gte", target_price="5.84", frequency="once", push_authorized=True, now=clock[0] - timedelta(minutes=1),
            )
            self.sender.behavior = [Rejected("QQ 返回 429 限流")]
            self.provider.set("002366", "5.85", datetime(2026, 12, 22, 10, 5, 2), clock[0], name="融发核电")
            monitor3.step(db)
            clock[0] = datetime(2026, 12, 22, 10, 6, 15)  # 70s later
            monitor3.step(db)
            ev3 = db.execute("SELECT state FROM alert_events WHERE rule_id=?", (r_exp["id"],)).fetchone()
            self.assertEqual(ev3["state"], "expired")

    def test_p0_2_slow_quote_response_freshness_rechecked_after_arrival(self):
        clock = [datetime(2026, 12, 22, 10, 0, 29)]

        class SlowProvider(FakeQuoteProvider):
            def __init__(self, delay_sec: int):
                super().__init__()
                self.delay_sec = delay_sec

            def fetch_snapshots(self, codes, *, now=None):
                clock[0] = clock[0] + timedelta(seconds=self.delay_sec)
                return super().fetch_snapshots(codes, now=now)

        slow_provider = SlowProvider(delay_sec=5)
        monitor = alerts.AlertMonitor(
            self.settings, self.config, slow_provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="daily", now=clock[0],
            )
            # Quote is 29s old at request start, 34s old on response arrival -> MUST reject!
            slow_provider.set("588170", "0.745", datetime(2026, 12, 22, 10, 0, 0), datetime(2026, 12, 22, 10, 0, 29))
            summary = monitor.step(db)
            self.assertEqual(len(self.sender.sent), 0)
            self.assertFalse(summary["quote_ok"])
            self.assertEqual(summary["code_states"]["588170"]["state"], "delayed")
            self.assertIn("34s", summary["code_states"]["588170"]["reason"])

            # Slow response crossing session grace window (11:30:28 -> arrives 11:30:35) -> MUST reject!
            clock[0] = datetime(2026, 12, 22, 11, 30, 28)
            slow_provider.delay_sec = 7
            slow_provider.set("588170", "0.745", datetime(2026, 12, 22, 11, 30, 0), datetime(2026, 12, 22, 11, 30, 28))
            summary2 = monitor.step(db)
            self.assertEqual(len(self.sender.sent), 0)
            self.assertFalse(summary2["monitoring_open"])

        # Also verify TencentQuoteProvider stamps sample_time AFTER HTTP response returns
        t_clock = [datetime(2026, 12, 22, 10, 0, 29)]
        t_fields = ["1"] * 45
        t_fields[1], t_fields[2], t_fields[3], t_fields[4], t_fields[5], t_fields[6], t_fields[30], t_fields[40] = (
            "科创半导体ETF华夏", "588170", "0.749", "0.760", "0.758", "100", "20261222100000", ""
        )
        raw_bytes = f'v_sh588170="{"~".join(t_fields)}";'.encode("gbk")

        class FakeResp:
            content = raw_bytes
            def raise_for_status(self): pass

        def slow_get(*args, **kwargs):
            t_clock[0] = t_clock[0] + timedelta(seconds=5)
            return FakeResp()

        class FakeSession:
            def __init__(self, fn):
                self._fn = fn
                self.closed = False
            def get(self, *args, **kwargs):
                return self._fn(*args, **kwargs)
            def close(self):
                self.closed = True

        with patch("etf_monitor.quotes.local_now", side_effect=lambda: t_clock[0]):
            prov = quotes.TencentQuoteProvider(session=FakeSession(slow_get))
            snaps = prov.fetch_snapshots(["588170"])
            self.assertEqual(snaps["588170"].sample_time, datetime(2026, 12, 22, 10, 0, 34))

        # S5: Verify idle keep-alive ConnectionError reconnects once immediately before backoff
        attempts = [0]
        class FlakyOwnedSession:
            def __init__(self):
                self.closed = False
            def get(self, *args, **kwargs):
                attempts[0] += 1
                if attempts[0] == 1:
                    raise quotes.requests.ConnectionError("idle lunch socket reset")
                return FakeResp()
            def close(self):
                self.closed = True

        with patch("etf_monitor.quotes._build_pooled_session", side_effect=FlakyOwnedSession):
            with quotes.TencentQuoteProvider() as prov_reconnect:
                snaps2 = prov_reconnect.fetch_snapshots(["588170"], now=datetime(2026, 12, 22, 13, 0, 5))
                self.assertEqual(attempts[0], 2)
                self.assertEqual(snaps2["588170"].last_price, 7490)
                self.assertEqual(prov_reconnect.backoff.cooldown, 0)

        # S5 follow-up: ConnectTimeout MUST NOT trigger reconnect double-wait
        timeout_attempts = [0]
        class TimeoutOwnedSession:
            def get(self, *args, **kwargs):
                timeout_attempts[0] += 1
                raise quotes.requests.ConnectTimeout("network down")
            def close(self):
                pass

        with patch("etf_monitor.quotes._build_pooled_session", side_effect=TimeoutOwnedSession):
            with quotes.TencentQuoteProvider() as prov_timeout:
                with self.assertRaises(quotes.QuoteError):
                    prov_timeout.fetch_snapshots(["588170"])
                self.assertEqual(timeout_attempts[0], 1)
                self.assertGreater(prov_timeout.backoff.cooldown, 0)

    def test_p1_1_record_to_push_isolation_and_no_auto_backfill(self):
        clock = [datetime(2026, 12, 22, 10, 0, 5)]
        record_monitor = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="record", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            r_daily = alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=clock[0] - timedelta(minutes=1),
            )
            r_once = alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="once", push_authorized=True, now=clock[0] - timedelta(minutes=1),
            )
            # Trigger in record mode: recorded once, zero QQ sends, once rule stays active for future push
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 10, 0, 2), clock[0])
            record_monitor.step(db)
            self.assertEqual(len(self.sender.sent), 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM alert_events WHERE delivery_mode='record'").fetchone()[0], 2)

            # Switch to push mode: historical record events MUST NOT auto-backfill!
            push_monitor = alerts.AlertMonitor(
                self.settings, self.config, self.provider,
                sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
            )
            clock[0] = datetime(2026, 12, 22, 10, 5, 5)
            self.provider.set("588170", "0.760", datetime(2026, 12, 22, 10, 5, 2), clock[0])
            push_monitor.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            # Fresh real-time trigger after switching to push -> both daily and once send formally once
            clock[0] = datetime(2026, 12, 22, 10, 6, 5)
            self.provider.set("588170", "0.748", datetime(2026, 12, 22, 10, 6, 2), clock[0])
            push_monitor.step(db)
            self.assertEqual(len(self.sender.sent), 2)
            self.assertEqual(db.execute("SELECT status FROM alert_rules WHERE id=?", (r_once["id"],)).fetchone()["status"], "triggered")
            self.assertEqual(db.execute("SELECT status FROM alert_rules WHERE id=?", (r_daily["id"],)).fetchone()["status"], "active")

    def test_real_wall_clock_latency_and_nonblocking_briefing_concurrency(self):
        # 1. Measure real wall-clock latency from sample receipt to mock QQ send invocation
        real_now = datetime(2026, 12, 22, 14, 30, 5)
        send_timestamps: list[float] = []

        class TimedSender:
            channel = "qq"
            def send(self, title: str, content: str) -> str:
                send_timestamps.append(time.perf_counter())
                return "timed-qq-1"

        with connect(self.db_path) as db:
            alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=real_now - timedelta(minutes=1),
            )
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 14, 30, 2), real_now)
            monitor = alerts.AlertMonitor(
                self.settings, self.config, self.provider,
                sender_factory=lambda: TimedSender(), delivery_mode="qq", now_fn=lambda: real_now,
            )
            t_start = time.perf_counter()
            monitor.step(db)
            self.assertEqual(len(send_timestamps), 1)
            elapsed_ms = (send_timestamps[0] - t_start) * 1000.0
            self.assertLess(elapsed_ms, 2000.0)

        # 2. Real concurrency: slow alert QQ send (350ms) MUST NOT block 14:30 briefing push.send()
        entered_alert_send = threading.Event()

        class SlowAlertSender:
            channel = "qq"
            def send(self, title: str, content: str) -> str:
                entered_alert_send.set()
                time.sleep(0.35)
                return "slow-alert-1"

        with connect(self.db_path) as db:
            r2 = alerts.create_rule(
                db, code="002366", name="融发核电",
                direction="gte", target_price="5.84", frequency="daily", push_authorized=True, now=real_now - timedelta(minutes=1),
            )
            snap = quotes.QuoteSnapshot(
                code="002366", market="sz", name="融发核电", kind="stock", decimals=2,
                last_price=58500, prev_close=58000, quote_time=datetime(2026, 12, 22, 14, 30, 3),
                sample_time=real_now, status="trading", source="fake",
            )
            alerts.evaluate_snapshot(db, snap, date(2026, 12, 22), delivery_mode="qq", now=real_now)

        alert_done: list[object] = []
        def run_slow_alert():
            with connect(self.db_path) as adb:
                alert_done.extend(alerts.dispatch_pending_events(adb, SlowAlertSender(), now_fn=lambda: real_now))

        t = threading.Thread(target=run_slow_alert)
        t.start()
        self.assertTrue(entered_alert_send.wait(timeout=2.0))

        # Run 14:30 briefing concurrently while alert thread is blocked in network send
        brief_start = time.perf_counter()
        brief_sender = FakeQQSender()
        with connect(self.db_path) as bdb:
            brief_state = push.send(bdb, brief_sender, date(2026, 12, 22), "14:30", "国家队 ETF 简报｜2026-12-22 14:30", "正文")
        brief_elapsed = time.perf_counter() - brief_start
        t.join(timeout=3.0)

        self.assertEqual(brief_state, "accepted")
        self.assertLess(brief_elapsed, 0.20)
        self.assertEqual(alert_done[0][1], "accepted")
        with connect(self.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT state FROM alert_events WHERE rule_id=?", (r2["id"],)).fetchone()["state"], "accepted")

    def test_migration_atomicity_interrupted_recovery_and_legacy_once_restore(self):
        legacy_now = datetime(2026, 12, 22, 10, 0, 0)
        ts = legacy_now.isoformat()
        with connect(self.db_path) as db:
            # Create old v1 schema (no push_authorized column, 3-column UNIQUE)
            db.execute("""
                CREATE TABLE alert_rules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    code TEXT NOT NULL, market TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL,
                    decimals INTEGER NOT NULL, direction TEXT NOT NULL, target_price INTEGER NOT NULL,
                    frequency TEXT NOT NULL, expires_on TEXT, note TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 1,
                    last_triggered_at TEXT, last_triggered_day TEXT,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE alert_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rule_id INTEGER NOT NULL REFERENCES alert_rules(id),
                    rule_version INTEGER NOT NULL, dedup_period TEXT NOT NULL,
                    code TEXT NOT NULL, name TEXT NOT NULL, decimals INTEGER NOT NULL,
                    direction TEXT NOT NULL, target_price INTEGER NOT NULL, quote_price INTEGER NOT NULL,
                    frequency TEXT NOT NULL, quote_time TEXT NOT NULL, sample_time TEXT NOT NULL,
                    submitted_at TEXT, responded_at TEXT, delivery_mode TEXT NOT NULL,
                    state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    short_code TEXT, detail TEXT, message TEXT NOT NULL,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                    UNIQUE (rule_id, rule_version, dedup_period)
                )
            """)
            # Rule 1: once rule triggered ONLY in record mode -> MUST restore to active
            db.execute(
                "INSERT INTO alert_rules (id,code,market,name,kind,decimals,direction,target_price,frequency,status,version,created_at,updated_at) "
                "VALUES (1,'588170','sh','科创半导体 ETF 华夏','etf',3,'lte',7500,'once','triggered',1,?,?)",
                (ts, ts),
            )
            db.execute(
                "INSERT INTO alert_events (id,rule_id,rule_version,dedup_period,code,name,decimals,direction,target_price,quote_price,frequency,"
                "quote_time,sample_time,delivery_mode,state,attempts,message,created_at,updated_at) "
                "VALUES (1,1,1,'ONCE','588170','科创半导体 ETF 华夏',3,'lte',7500,7490,'once',?,?,'record','recorded',0,'m',?,?)",
                (ts, ts, ts, ts),
            )
            # Rule 2: once rule already triggered in qq mode -> MUST stay triggered
            db.execute(
                "INSERT INTO alert_rules (id,code,market,name,kind,decimals,direction,target_price,frequency,status,version,created_at,updated_at) "
                "VALUES (2,'002366','sz','融发核电','stock',2,'gte',58400,'once','triggered',1,?,?)",
                (ts, ts),
            )
            db.execute(
                "INSERT INTO alert_events (id,rule_id,rule_version,dedup_period,code,name,decimals,direction,target_price,quote_price,frequency,"
                "quote_time,sample_time,delivery_mode,state,attempts,message,created_at,updated_at) "
                "VALUES (2,2,1,'ONCE','002366','融发核电',2,'gte',58400,58500,'once',?,?,'qq','accepted',1,'m',?,?)",
                (ts, ts, ts, ts),
            )
            db.commit()

            alerts.initialize(db, now=legacy_now)
            sql = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='alert_events'").fetchone()["sql"]
            self.assertIn("delivery_mode, dedup_period", sql)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM alert_events").fetchone()[0], 2)
            r1_row = db.execute("SELECT status, push_authorized FROM alert_rules WHERE id=1").fetchone()
            r2_row = db.execute("SELECT status, push_authorized FROM alert_rules WHERE id=2").fetchone()
            self.assertEqual((r1_row["status"], r1_row["push_authorized"]), ("active", 0))
            self.assertEqual((r2_row["status"], r2_row["push_authorized"]), ("triggered", 0))

            # Simulate interrupted prior migration (legacy_alert_events orphaned, alert_events dropped)
            db.execute("ALTER TABLE alert_events RENAME TO legacy_alert_events")
            db.execute("UPDATE alert_rules SET status='triggered' WHERE id=1")
            db.commit()

            alerts.initialize(db, now=legacy_now)
            self.assertIsNone(db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='legacy_alert_events'").fetchone())
            self.assertEqual(db.execute("SELECT COUNT(*) FROM alert_events").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT status FROM alert_rules WHERE id=1").fetchone()["status"], "active")

    def test_same_quote_cross_mode_switch_does_not_retrigger(self):
        clock = [datetime(2026, 12, 22, 10, 0, 5)]
        rec_mon = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="record", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="daily", push_authorized=True, now=clock[0] - timedelta(minutes=1),
            )
            same_qt = datetime(2026, 12, 22, 10, 0, 2)
            self.provider.set("588170", "0.749", same_qt, clock[0])
            rec_mon.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            # Fresh AlertMonitor in push mode (empty _last_seen) polls the EXACT SAME quote 8s later
            clock[0] = datetime(2026, 12, 22, 10, 0, 10)
            push_mon = alerts.AlertMonitor(
                self.settings, self.config, self.provider,
                sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
            )
            self.provider.set("588170", "0.749", same_qt, clock[0])
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            # Strictly newer quote arrives -> triggers formal QQ once
            clock[0] = datetime(2026, 12, 22, 10, 0, 15)
            self.provider.set("588170", "0.748", datetime(2026, 12, 22, 10, 0, 12), clock[0])
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 1)

    def test_observation_rule_requires_formal_push_authorization(self):
        clock = [datetime(2026, 12, 22, 10, 10, 5)]
        push_mon = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            # Default push_authorized=False (observation rule)
            r_obs = alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="daily", now=clock[0],
            )
            self.assertFalse(r_obs["push_authorized"])
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 10, 10, 2), clock[0])
            push_mon.step(db)
            # Even in push mode, unauthorized observation rule MUST NOT send QQ
            self.assertEqual(len(self.sender.sent), 0)
            ev = db.execute("SELECT state, delivery_mode, detail FROM alert_events WHERE rule_id=?", (r_obs["id"],)).fetchone()
            self.assertEqual((ev["state"], ev["delivery_mode"]), ("recorded", "record"))
            self.assertIn("未授权", ev["detail"])

            # Explicitly authorize -> still no backfill on old quote, triggers on next new quote
            auth = alerts.update_rule(db, int(r_obs["id"]), action="authorize_push", now=datetime(2026, 12, 22, 10, 10, 8))
            self.assertTrue(auth["push_authorized"])
            clock[0] = datetime(2026, 12, 22, 10, 10, 12)
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 10, 10, 2), clock[0])
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            clock[0] = datetime(2026, 12, 22, 10, 10, 20)
            self.provider.set("588170", "0.748", datetime(2026, 12, 22, 10, 10, 18), clock[0])
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 1)

    def test_p1_5_persisted_push_authorized_at_blocks_pre_auth_quotes(self):
        clock = [datetime(2026, 12, 22, 10, 0, 12)]
        push_mon = alerts.AlertMonitor(
            self.settings, self.config, self.provider,
            sender_factory=lambda: self.sender, delivery_mode="qq", now_fn=lambda: clock[0],
        )
        with connect(self.db_path) as db:
            # 1. Observation rule NEVER triggered in record mode, authorized at 10:00:10
            r_obs = alerts.create_rule(
                db, code="588170", name="科创半导体 ETF 华夏",
                direction="lte", target_price="0.750", frequency="daily",
                now=datetime(2026, 12, 22, 10, 0, 0),
            )
            self.assertIsNone(r_obs["push_authorized_at"])
            auth = alerts.update_rule(
                db, int(r_obs["id"]), action="authorize_push",
                now=datetime(2026, 12, 22, 10, 0, 10),
            )
            self.assertEqual(auth["push_authorized_at"], "2026-12-22T10:00:10")

            # Quote stamped 10:00:05 (5s BEFORE push_authorized_at, still fresh at 10:00:12) -> MUST NOT fire!
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 10, 0, 5), clock[0])
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 0)

            # Quote stamped 10:00:11 (>= push_authorized_at) -> triggers formal QQ once!
            clock[0] = datetime(2026, 12, 22, 10, 0, 15)
            self.provider.set("588170", "0.749", datetime(2026, 12, 22, 10, 0, 11), clock[0])
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 1)

            # 2. Newly created authorized rule at 10:05:10 blocks 10:05:08 quote, triggers at 10:05:10
            r_new = alerts.create_rule(
                db, code="002366", name="融发核电",
                direction="gte", target_price="0.01", frequency="once", push_authorized=True,
                now=datetime(2026, 12, 22, 10, 5, 10),
            )
            self.assertEqual(r_new["push_authorized_at"], "2026-12-22T10:05:10")
            clock[0] = datetime(2026, 12, 22, 10, 5, 12)
            self.provider.set("002366", "5.47", datetime(2026, 12, 22, 10, 5, 8), clock[0], name="融发核电")
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 1)

            clock[0] = datetime(2026, 12, 22, 10, 5, 16)
            self.provider.set("002366", "5.47", datetime(2026, 12, 22, 10, 5, 12), clock[0], name="融发核电")
            push_mon.step(db)
            self.assertEqual(len(self.sender.sent), 2)
            self.assertEqual(db.execute("SELECT status FROM alert_rules WHERE id=?", (r_new["id"],)).fetchone()["status"], "triggered")


class AlertsHTTPAPITests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "monitor.sqlite"
        self.settings = make_settings(self.db_path)
        self.provider = FakeQuoteProvider()
        self.now = datetime(2026, 12, 22, 14, 46, 10)
        self.provider.set("588170", "0.755", self.now, self.now, name="科创半导体 ETF 华夏")
        self.provider.set("002366", "5.80", self.now, self.now, name="融发核电")
        self.config = alerts.AlertConfig(
            enabled=True,
            push_mode="record",
            poll_seconds=10,
            api_bind="127.0.0.1:0",
            proxy_token="secret-proxy-token",
            allowed_origins=("https://tt-insight.com",),
        )
        ctx = alerts_api.AlertsAPIContext(
            self.settings, self.config, self.provider,
            qq_bound_fn=lambda: True, delivery_mode="record", now_fn=lambda: self.now,
        )
        self.server, self.thread = alerts_api.start_api_server(ctx)
        self.base = f"http://127.0.0.1:{self.server.server_port}/guanchao/api/alerts"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def _call(self, method: str, suffix: str = "", body: dict | None = None, headers: dict | None = None):
        hdrs = {
            "X-Internal-Proxy-Token": "secret-proxy-token",
            "Origin": "https://tt-insight.com",
            "Sec-Fetch-Site": "same-origin",
        }
        if method != "GET":
            hdrs["Content-Type"] = "application/json"
            hdrs["X-Guanchao-Action"] = "1"
        if headers is not None:
            hdrs.update(headers)
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = Request(self.base + suffix, data=data, headers=hdrs, method=method)
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_auth_csrf_lookup_and_crud(self):
        # Anonymous rejected 401
        code, _ = self._call("GET", headers={"X-Internal-Proxy-Token": ""})
        self.assertEqual(code, 401)

        # Missing CSRF header rejected 403
        code, _ = self._call("POST", body={"code": "588170", "direction": "lte", "target_price": "0.750"}, headers={"X-Guanchao-Action": ""})
        self.assertEqual(code, 403)

        # Cross-origin rejected 403
        code, _ = self._call("POST", body={"code": "588170", "direction": "lte", "target_price": "0.750"}, headers={"Origin": "https://evil.example"})
        self.assertEqual(code, 403)

        # Lookup feeder fund 024418 suggests 588170
        code, data = self._call("GET", "/lookup?code=024418")
        self.assertEqual(code, 400)
        self.assertEqual(data["suggestion"]["etf_code"], "588170")

        # Lookup valid ETF & stock
        code, data = self._call("GET", "/lookup?code=588170")
        self.assertEqual(code, 200)
        self.assertEqual(data["security"]["decimals"], 3)

        # Create rule + duplicate rejected 409
        code, created = self._call("POST", body={"code": "588170", "direction": "lte", "target_price": "0.750", "frequency": "daily"})
        self.assertEqual(code, 201)
        rule_id = created["rule"]["id"]

        code, _ = self._call("POST", body={"code": "588170", "direction": "lte", "target_price": "0.750", "frequency": "daily"})
        self.assertEqual(code, 409)

        # Service status in record mode MUST NOT report qq_alert_active=True
        code, listing = self._call("GET")
        self.assertEqual(code, 200)
        self.assertFalse(listing["service"]["qq_alert_active"])
        self.assertEqual(len(listing["rules"]), 1)

        # Patch pause, resume, edit price, delete
        code, p = self._call("PATCH", f"/{rule_id}", body={"action": "pause"})
        self.assertEqual(code, 200)
        self.assertEqual(p["rule"]["status"], "paused")

        code, e = self._call("PATCH", f"/{rule_id}", body={"target_price": "0.745"})
        self.assertEqual(code, 200)
        self.assertEqual(e["rule"]["version"], 2)

        code, d = self._call("DELETE", f"/{rule_id}")
        self.assertEqual(code, 200)
        self.assertEqual(d["deleted"], rule_id)

    def test_app_html_contains_alerts_ui_and_guards(self):
        html = Path("tools/app.html").read_text(encoding="utf-8")
        for token in (
            "价格预警",
            "./api/alerts",
            "X-Guanchao-Action",
            "两次采样间短暂触价可能漏报",
            "离线快照不支持云端预警",
            "后台监控无心跳",
            "代码未核验或已变更",
        ):
            self.assertIn(token, html)

    def test_p0_3_empty_proxy_token_and_disabled_writes(self):
        # 1. Empty proxy token MUST fail-closed with 401
        empty_cfg = alerts.AlertConfig(
            enabled=True, push_mode="record", poll_seconds=10,
            api_bind="127.0.0.1:0", proxy_token="", allowed_origins=("https://tt-insight.com",),
        )
        ctx_empty = alerts_api.AlertsAPIContext(
            self.settings, empty_cfg, self.provider,
            qq_bound_fn=lambda: True, delivery_mode="record", now_fn=lambda: self.now,
        )
        srv_e, _ = alerts_api.start_api_server(ctx_empty)
        try:
            req = Request(f"http://127.0.0.1:{srv_e.server_port}/guanchao/api/alerts", method="GET")
            with self.assertRaises(HTTPError) as err:
                urlopen(req, timeout=5)
            self.assertEqual(err.exception.code, 401)
        finally:
            srv_e.shutdown()
            srv_e.server_close()

        # 2. Disabled service (ALERT_ENABLED=0): GET history allowed (200), POST/PATCH/DELETE/lookup rejected (503)
        # Stale pre-shutdown runtime MUST NOT show '监控中' or stale '行情延迟' (P2)
        with connect(self.db_path) as db:
            r = alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", now=self.now)
            alerts.set_runtime(db, "status", {
                "checked_at": self.now.isoformat(),
                "heartbeat_at": self.now.isoformat(),
                "monitoring_open": True,
                "calendar_ok": True,
                "quote_ok": False,
                "quote_reason": "588170:行情延迟(35s)",
                "code_states": {"588170": {"state": "delayed", "reason": "行情延迟(35s)"}},
            }, now=self.now)
        dis_cfg = alerts.AlertConfig(
            enabled=False, push_mode="record", poll_seconds=10,
            api_bind="127.0.0.1:0", proxy_token="secret-proxy-token", allowed_origins=("https://tt-insight.com",),
        )
        ctx_dis = alerts_api.AlertsAPIContext(
            self.settings, dis_cfg, self.provider,
            qq_bound_fn=lambda: True, delivery_mode="record", now_fn=lambda: self.now,
        )
        srv_d, _ = alerts_api.start_api_server(ctx_dis)
        old_base = self.base
        self.base = f"http://127.0.0.1:{srv_d.server_port}/guanchao/api/alerts"
        try:
            code, listing = self._call("GET")
            self.assertEqual(code, 200)
            self.assertFalse(listing["service"]["writes_enabled"])
            self.assertFalse(listing["service"]["qq_alert_active"])
            self.assertFalse(listing["service"]["monitor_alive"])
            self.assertFalse(listing["service"]["monitoring_open"])
            self.assertTrue(listing["service"]["quote_ok"])
            self.assertEqual(listing["service"]["quote_reason"], "")
            self.assertEqual(len(listing["rules"]), 1)
            self.assertEqual(listing["rules"][0]["display_status"], "已停用")

            c_lookup, _ = self._call("GET", "/lookup?code=588170")
            c_post, _ = self._call("POST", body={"code": "002366", "direction": "gte", "target_price": "5.84"})
            c_patch, _ = self._call("PATCH", f"/{r['id']}", body={"action": "pause"})
            c_del, _ = self._call("DELETE", f"/{r['id']}")
            self.assertEqual((c_lookup, c_post, c_patch, c_del), (503, 503, 503, 503))
        finally:
            self.base = old_base
            srv_d.shutdown()
            srv_d.server_close()

        # 3. Record mode rejects authorize_push via API (400)
        with connect(self.db_path) as db:
            r_rec = alerts.create_rule(db, code="002366", name="融发核电", direction="gte", target_price="5.84", now=self.now)
        c_auth, _ = self._call("PATCH", f"/{r_rec['id']}", body={"action": "authorize_push"})
        self.assertEqual(c_auth, 400)

    def test_p1_2_per_code_delay_and_heartbeat_gate(self):
        with connect(self.db_path) as db:
            alerts.create_rule(db, code="588170", name="科创半导体 ETF 华夏", direction="lte", target_price="0.750", now=self.now)
            alerts.create_rule(db, code="002366", name="融发核电", direction="gte", target_price="5.84", now=self.now)
            # 588170 delayed 35s, 002366 fresh 2s, fresh heartbeat
            alerts.set_runtime(db, "status", {
                "checked_at": self.now.isoformat(),
                "heartbeat_at": (self.now - timedelta(seconds=5)).isoformat(),
                "monitoring_open": True,
                "calendar_ok": True,
                "quote_ok": False,
                "quote_reason": "588170:行情延迟(35s)",
                "code_states": {
                    "588170": {"state": "delayed", "reason": "行情延迟(35s)"},
                    "002366": {"state": "ok", "reason": ""},
                },
            }, now=self.now)

        push_cfg = alerts.AlertConfig(
            enabled=True, push_mode="push", poll_seconds=10,
            api_bind="127.0.0.1:0", proxy_token="secret-proxy-token", allowed_origins=("https://tt-insight.com",),
        )
        ctx_push = alerts_api.AlertsAPIContext(
            self.settings, push_cfg, self.provider,
            qq_bound_fn=lambda: True, delivery_mode="qq", now_fn=lambda: self.now,
        )
        srv_p, _ = alerts_api.start_api_server(ctx_push)
        old_base = self.base
        self.base = f"http://127.0.0.1:{srv_p.server_port}/guanchao/api/alerts"
        try:
            code, data = self._call("GET")
            self.assertEqual(code, 200)
            self.assertTrue(data["service"]["monitor_alive"])
            self.assertTrue(data["service"]["qq_alert_active"])
            self.assertFalse(data["service"]["quote_ok"])
            by_code = {r["code"]: r["display_status"] for r in data["rules"]}
            self.assertEqual(by_code["588170"], "行情延迟")
            self.assertEqual(by_code["002366"], "监控中")

            # Stale heartbeat (45s ago) -> monitor_alive=False and qq_alert_active MUST be False!
            with connect(self.db_path) as db:
                alerts.set_runtime(db, "status", {
                    "checked_at": (self.now - timedelta(seconds=45)).isoformat(),
                    "heartbeat_at": (self.now - timedelta(seconds=45)).isoformat(),
                    "monitoring_open": True,
                    "calendar_ok": True,
                    "quote_ok": True,
                    "code_states": {},
                }, now=self.now)
            code2, data2 = self._call("GET")
            self.assertEqual(code2, 200)
            self.assertFalse(data2["service"]["monitor_alive"])
            self.assertFalse(data2["service"]["qq_alert_active"])
            self.assertFalse(data2["service"]["monitoring_open"])
            self.assertEqual(data2["rules"][0]["display_status"], "服务离线")

            # Push mode API supports explicit observation rule (push_authorized=False) alongside authorized rule
            c_obs, d_obs = self._call(
                "POST",
                body={"code": "588170", "direction": "gte", "target_price": "0.770", "frequency": "daily", "push_authorized": False},
            )
            self.assertEqual(c_obs, 201)
            self.assertFalse(d_obs["rule"]["push_authorized"])
            self.assertIsNone(d_obs["rule"]["push_authorized_at"])
            c_pub, d_pub = self._call(
                "POST",
                body={"code": "002366", "direction": "gte", "target_price": "0.01", "frequency": "once", "push_authorized": True},
            )
            self.assertEqual(c_pub, 201)
            self.assertTrue(d_pub["rule"]["push_authorized"])
            self.assertIsNotNone(d_pub["rule"]["push_authorized_at"])
        finally:
            self.base = old_base
            srv_p.shutdown()
            srv_p.server_close()


if __name__ == "__main__":
    unittest.main()
