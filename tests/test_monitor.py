from __future__ import annotations

import json
import os
import unittest
from concurrent.futures import Future
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch
from uuid import uuid4

from etf_monitor import market, notices, push, qq, report
from etf_monitor.__main__ import due_slots, generate_live, serve
from etf_monitor.calendar import CalendarUnavailable, TradingCalendar
from etf_monitor.core import WINDOWS, Settings, at, bar_ends, connect, session_ends

DAY = date(2026, 11, 27)
NOW = at(DAY, "15:05")


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path.cwd() / f".etf-test-{uuid4().hex}"
        self.directory.mkdir()
        self.addCleanup(self.directory.rmdir)
        self.addCleanup(lambda: [file.unlink() for file in self.directory.iterdir()])
        self.settings = Settings.load("monitor.toml", str(self.directory / "etf.sqlite"))

    def test_schedule_and_market_calendar(self):
        with connect(self.settings.db_path) as db:
            calendar = TradingCalendar(db, self.settings)
            self.assertTrue(calendar.is_open(DAY))
            self.assertFalse(calendar.is_open(date(2026, 9, 20)))
            self.assertFalse(calendar.is_open(date(2026, 10, 7)))
            self.assertTrue(calendar.is_open(date(2026, 10, 8)))
            self.assertEqual(calendar.previous(date(2026, 10, 8), 1), [date(2026, 9, 30)])
            # 2027 official SSE/SZSE holidays (Section 4.1 checklist):
            # Open: 2027-01-04; Closed: 01-01, 02-05, 02-14(Sun), 05-08(Sat), 06-09, 09-15, 09-26(Sun), 10-01, 10-09(Sat)
            self.assertTrue(calendar.is_open(date(2027, 1, 4)))
            self.assertEqual(calendar.previous(date(2027, 1, 4), 1), [date(2026, 12, 31)])
            for closed_d in (
                date(2027, 1, 1), date(2027, 2, 5), date(2027, 2, 14), date(2027, 5, 8),
                date(2027, 6, 9), date(2027, 9, 15), date(2027, 9, 26), date(2027, 10, 1),
                date(2027, 10, 7), date(2027, 10, 9),
            ):
                self.assertFalse(calendar.is_open(closed_d), f"{closed_d} 应为休市")
            for open_d in (date(2027, 2, 15), date(2027, 6, 10), date(2027, 9, 16), date(2027, 10, 8)):
                self.assertTrue(calendar.is_open(open_d), f"{open_d} 应为开市")
            # Single-day entries in OFFICIAL[2027] must not be redundant weekends
            from etf_monitor.calendar import OFFICIAL
            for entry in OFFICIAL[2027]:
                if "/" not in entry:
                    self.assertLess(date.fromisoformat(f"2027-{entry}").weekday(), 5)
            with patch.object(calendar, "refresh"):
                with self.assertRaises(CalendarUnavailable):
                    calendar.is_open(date(2028, 1, 4))
        # S6 & S7: Bar high/low consistency check and market._exchange_prefix strict classification
        with self.assertRaises(ValueError):
            market.Bar("588170", NOW, 1.00, 1.02, 10.0, 100.0, high=1.01, low=1.00)
        with self.assertRaises(ValueError):
            market._exchange_prefix("012345")
        self.assertEqual(list(WINDOWS), ["09:00", "11:00", "13:00", "14:30", "15:00"])
        self.assertEqual([len(bar_ends(DAY, slot)) for slot in WINDOWS], [0, 18, 6, 18, 6])
        self.assertEqual(len(session_ends(DAY)), 48)
        self.assertEqual(session_ends(DAY)[23:25], [at(DAY, "11:30"), at(DAY, "13:05")])
        self.assertEqual(due_slots(at(DAY, "09:00:08"), 8), ["09:00"])
        self.assertEqual(due_slots(at(DAY, "10:00:08"), 8), [])
        self.assertEqual(due_slots(at(DAY, "15:00"), 8), [])
        self.assertEqual(due_slots(at(DAY, "15:00:08"), 8), ["15:00"])
        self.assertEqual(due_slots(at(DAY, "15:16"), 8), [])

    def test_qq_pairing_and_active_send_preserve_delivery_record(self):
        binding = self.directory / "qq-recipient.json"
        client = qq.QQBot("1234567890", "fixture-secret", binding)
        code = "ETF-1234ABCD"
        openid = "A" * 32
        event = {"op": 0, "t": "C2C_MESSAGE_CREATE",
                 "d": {"content": code, "author": {"user_openid": openid}}}
        self.assertIsNone(qq.pairing_recipient(event, "ETF-00000000"))
        self.assertIsNone(qq.pairing_recipient({**event, "t": "GROUP_AT_MESSAGE_CREATE"}, code))
        self.assertEqual(qq.pairing_recipient(event, code), openid)
        lowercase = {**event, "d": {**event["d"], "content": code.lower()}}
        self.assertEqual(qq.pairing_recipient(lowercase, code), openid)
        client.save_recipient(openid)
        with self.assertRaises(push.Rejected):
            qq.QQBot("1234567891", "fixture-secret", binding).recipient()
        with patch.object(client, "_request", side_effect=[
            {"access_token": "fixture-token", "expires_in": "7200"}, {"id": "ROBOT1.0_test"},
        ]) as api, connect(self.settings.db_path) as db:
            state = push.send(db, client, DAY, "10:00", "测试",
                              "公告标题 · https://example.com/a")
            self.assertEqual(state, "accepted")
            args, options = api.call_args
            self.assertEqual(args, ("POST", f"/v2/users/{openid}/messages"))
            self.assertEqual(options["headers"], {"Authorization": "QQBot fixture-token"})
            self.assertNotIn("msg_id", options["json"])
            self.assertNotIn("https://", options["json"]["content"])
            row = db.execute("SELECT channel, state, short_code FROM deliveries").fetchone()
            self.assertEqual(tuple(row), ("qq", "accepted", "ROBOT1.0_test"))
            self.assertEqual(push.reconcile(db, push.PushPlus("fixture", ""), force=True), 0)
            self.assertEqual(push.send(db, client, DAY, "10:00", "测试", "内容"), "accepted")
            self.assertEqual(api.call_count, 2)

    def test_dashboard_link_is_opt_in_for_qq_reports_only(self):
        for links, enabled, title, expected in (
            (False, "1", "国家队 ETF 简报｜收盘", False),
            (True, "0", "国家队 ETF 简报｜收盘", False),
            (True, "1", "测试", False),
            (True, "1", "国家队 ETF 简报｜收盘", True),
        ):
            client = qq.QQBot("1234567890", "fixture", self.directory / "binding.json", show_links=links)
            with patch.object(os, "environ", dict(os.environ, QQ_DASHBOARD_LINK=enabled)), patch.object(
                client, "recipient", return_value="A" * 32
            ), patch.object(client, "authorization", return_value="fixture"), patch.object(
                client, "_request", return_value={"id": "fixture"}
            ) as api:
                client.send(title, "内容")
                content = api.call_args.kwargs["json"]["content"]
                self.assertEqual("https://tt-insight.com/guanchao/" in content, expected)

    def test_service_runs_all_report_slots_and_does_not_resend_after_restart(self):
        settings = replace(self.settings, groups={"宽基": ("510300",), "行业": ("512480",)})
        with connect(settings.db_path) as db:
            history = TradingCalendar(db, settings).previous(DAY, settings.history_days + 1)
            archived = notices.Article("https://www.huijin-inv.cn/archived.shtml", "中央汇金",
                                       "此前落库的公告", "2026-11-26T11:00", at(DAY, "09:00"),
                                       "近期，中央汇金公司已增持沪深300ETF。")
            notices.save_article(db, archived, notices.extract_events(archived))
        ends = session_ends(DAY)
        market_calls = []
        notice_checks = []
        sent = []
        receipt_started, receipt_released = Event(), Event()

        class FakeMarket:
            def fetch(self, code, start, end):
                market_calls.append((code, end))
                if code == "512480" and end.time() == at(DAY, "11:00").time():
                    raise ConnectionError("模拟行情中断")
                for date_ in [*history, DAY]:
                    for timestamp in ends:
                        ended = datetime.combine(date_, timestamp.time())
                        if start <= ended <= end:
                            # Place the strongest anomaly outside the closing window.
                            amount = 500 if code == "510300" and ended in {
                                at(history[0], "10:05"), at(DAY, "10:05"),
                            } else 100
                            yield market.Bar(code, ended, 1, 1, 10, amount)

        class FakeWechat:
            secret_key = "fixture"

            def send(self, title, content):
                if not sent:
                    if not receipt_started.wait(5):
                        raise AssertionError("回执任务未启动")
                    receipt_released.set()
                sent.append((title, content))
                return f"receipt{len(sent)}"

        def fake_receipts(settings, client):
            receipt_started.set()
            if not receipt_released.wait(5):
                raise AssertionError("回执查询阻塞了简报")

        def fake_notices(settings, checked_at):
            notice_checks.append(checked_at)
            if checked_at != at(DAY, "15:00:08"):
                return []
            near_close = notices.Article("https://www.huijin-inv.cn/near-close.shtml",
                                         "中央汇金", "增持公告", "2026-11-27T14:59:30", checked_at,
                                         "近期，中央汇金公司已经增持了ETF。")
            after_close = replace(near_close, url="https://www.huijin-inv.cn/after-close.shtml",
                                  title="当日公告", published=DAY.isoformat(),
                                  body="中央汇金公司拟减持沪深300ETF。")
            with connect(settings.db_path) as db:
                for article in (near_close, after_close):
                    notices.save_article(db, article, notices.extract_events(article))
            return []

        def run(timeline, mode="push"):
            times = iter(timeline)
            now = next(times)

            def advance(_):
                nonlocal now
                try:
                    now = next(times)
                except StopIteration:
                    raise KeyboardInterrupt from None

            with (
                patch.object(os, "environ", dict(os.environ, MONITOR_MODE=mode, PUSH_CHANNEL="pushplus")),
                patch("etf_monitor.__main__.local_now", side_effect=lambda: now),
                patch("etf_monitor.__main__.time.sleep", side_effect=advance),
                patch("etf_monitor.__main__.check_notices", side_effect=fake_notices),
                patch("etf_monitor.__main__.check_nav", return_value=[]),
                patch("etf_monitor.__main__.check_units", return_value=[]),
                patch("etf_monitor.__main__.check_delivery_receipts", side_effect=fake_receipts),
                patch.object(market, "make_provider", return_value=FakeMarket()),
                patch.object(push.PushPlus, "from_env", return_value=FakeWechat()),
                patch.object(push, "local_now", side_effect=lambda: now),
                connect(settings.db_path) as db,
                self.assertRaises(KeyboardInterrupt),
            ):
                serve(db, settings)

        first_slot = at(DAY, "09:00:08")
        run([first_slot], mode="record")
        self.assertFalse(sent)
        self.assertTrue(market_calls)
        self.assertEqual({end for _, end in market_calls}, {at(history[0], "15:00")})
        with connect(settings.db_path) as db:
            record = report.stored(db, DAY, "09:00", mode="record")
            self.assertIn("此前落库的公告", record["content"])
        run([timestamp for slot in WINDOWS for timestamp in (
            at(DAY, slot) - timedelta(seconds=30), at(DAY, slot) + timedelta(seconds=8),
        )])
        original_calls = len(market_calls)
        run([at(DAY, "15:01")])

        self.assertEqual([title[-5:] for title, _ in sent], list(WINDOWS))
        self.assertEqual(len(market_calls), original_calls)
        self.assertTrue(all(at(DAY, slot) + timedelta(seconds=8) in notice_checks for slot in WINDOWS))
        self.assertIn("历史回顾", sent[0][1])
        self.assertIn("此前落库的公告", sent[0][1])
        self.assertIn(f"上一交易日 {history[0]}｜实际最新 15:00", sent[0][1])
        self.assertIn("10:00–10:05", sent[0][1])
        self.assertNotIn("此前落库的公告", sent[1][1])
        self.assertIn("行情采集异常涉及 1 只 ETF", sent[1][1])
        self.assertIn("实际最新 11:30", sent[2][1])
        self.assertIn("实际最新 15:00", sent[-1][1])
        closing, daily = sent[-1][1].split("全天 ETF 五分钟重点")
        self.assertNotIn("10:00–10:05", closing)
        self.assertIn("10:00–10:05", daily)
        self.assertIn("操作时间 近期", sent[-1][1])
        self.assertNotIn("拟减持", sent[-1][1])
        with connect(settings.db_path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM reports WHERE mode='push'").fetchone()[0], 5)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM reports WHERE mode='record'").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0], 5)
            after_close = report.available_events(db, date(2026, 11, 30), "09:00", 30, True, mode="push")
            self.assertEqual([event["status"] for event in after_close], ["拟减持"])

    def test_existing_database_migration_keeps_queued_and_record_only_reports(self):
        with connect(self.settings.db_path) as db:
            archive = notices.Article("https://www.huijin-inv.cn/legacy.shtml", "中央汇金",
                                       "旧公告", DAY.isoformat(), at(DAY, "09:00"),
                                       "中央汇金公司拟增持沪深300ETF。")
            notices.save_article(db, archive, notices.extract_events(archive))
            event_id = db.execute("SELECT event_id FROM notice_events").fetchone()[0]
            db.executescript("""
                DROP TABLE report_events;
                DROP TABLE reports;
                CREATE TABLE reports (
                    day TEXT, slot TEXT, title TEXT, content TEXT, built_at TEXT,
                    PRIMARY KEY (day, slot)
                );
                CREATE TABLE report_events (
                    event_id TEXT PRIMARY KEY REFERENCES notice_events, day TEXT, slot TEXT,
                    FOREIGN KEY (day, slot) REFERENCES reports(day, slot)
                );
            """)
            for slot in ("10:00", "11:00"):
                db.execute("INSERT INTO reports VALUES (?, ?, ?, ?, ?)",
                           (DAY.isoformat(), slot, f"旧简报 {slot}", "正文", NOW.isoformat()))
            db.execute("INSERT INTO report_events VALUES (?, ?, ?)", (event_id, DAY.isoformat(), "10:00"))
            db.execute("INSERT INTO deliveries (day, slot, title, content, state, short_code, detail, updated_at) "
                       "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                       (DAY.isoformat(), "10:00", "旧简报 10:00", "正文", "accepted", "receipt1", None,
                        NOW.isoformat()))
        with connect(self.settings.db_path) as db:
            self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(report.stored(db, DAY, "10:00", mode="push")["title"], "旧简报 10:00")
            self.assertEqual(report.stored(db, DAY, "11:00", mode="record")["title"], "旧简报 11:00")
            self.assertEqual([event["event_id"] for event in
                              report.available_events(db, DAY, "12:00", 30, True, mode="record")], [event_id])
            self.assertFalse(report.available_events(db, DAY, "12:00", 30, True, mode="push"))
            self.assertEqual(db.execute("SELECT short_code FROM deliveries").fetchone()[0], "receipt1")

    def test_close_retries_a_delayed_final_bar(self):
        settings = replace(self.settings, groups={"宽基": ("510300",)})
        earlier = market.Bar("510300", at(DAY, "14:55"), 1, 1, 10, 100)
        closing = replace(earlier, ended=at(DAY, "15:00"))
        provider = Mock(spec=market.MarketProvider)
        provider.fetch.side_effect = [[earlier], [closing]]
        notice_job = Future()
        notice_job.set_result([])
        with connect(settings.db_path) as db:
            history = TradingCalendar(db, settings).previous(DAY, settings.history_days + 1)
            with (
                patch("etf_monitor.__main__.time.sleep") as wait,
                patch("etf_monitor.__main__.local_now", return_value=at(DAY, "15:00:08")),
            ):
                _, content = generate_live(db, settings, provider,
                                           DAY, "15:00", notice_job, history, mode="record")
        wait.assert_called_once_with(22)
        self.assertEqual(provider.fetch.call_count, 2)
        self.assertIn("实际最新 15:00", content)
        self.assertNotIn("窗口末线暂缺", content)

    def test_sina_uses_reported_amount_and_completed_session_bars(self):
        row = {"day": "2026-11-27 15:00:00", "open": "4", "close": "4.1",
               "volume": "12000", "amount": "48723.45"}
        rows = [row, dict(row, day="2026-11-27 15:05:00"), dict(row, day="2026-11-27 11:35:00")]
        response = Mock()
        response.json.return_value = {"result": {"status": {"code": 0}, "data": rows}}
        session = Mock()
        session.get.return_value = response
        with market.Sina(session=session) as provider:
            bars = list(provider.fetch("159919", at(DAY, "09:30"), at(DAY, "15:00")))
        self.assertEqual(session.get.call_args.kwargs["params"]["symbol"], "sz159919")
        self.assertEqual(bars, [market.Bar("159919", at(DAY, "15:00"), 4, 4.1, 120, 48723.45)])

    def test_akshare_rate_limit_pauses_requests_for_all_codes(self):
        provider = market.Akshare()
        start, end = at(DAY, "09:30"), at(DAY, "11:00")
        empty = Mock(empty=True)
        with (
            patch.object(provider.ak, "fund_etf_hist_min_em", side_effect=[
                provider.rate_limit_error("fixture"), provider.rate_limit_error("fixture"), empty, empty,
            ]) as fetch,
            patch.object(market, "monotonic") as clock,
        ):
            for now, error in ((10, provider.rate_limit_error), (11, market.MarketCoolingDown),
                               (70, provider.rate_limit_error), (189, market.MarketCoolingDown)):
                clock.return_value = now
                with self.assertRaises(error):
                    list(provider.fetch("510300" if now == 10 else "159919", start, end))
            self.assertEqual(fetch.call_count, 2)
            clock.return_value = 190
            self.assertEqual(list(provider.fetch("159919", start, end)), [])
            self.assertEqual(list(provider.fetch("510300", start, end)), [])
            self.assertEqual(fetch.call_count, 4)

    def test_backup_fills_missing_bars_and_preserves_primary_priority(self):
        settings = replace(self.settings, provider="akshare", groups={"宽基": ("510300", "159919")},
                           fallback_provider="tushare", min_samples=1)
        ends = bar_ends(DAY, "11:00")
        previous_day = date(2026, 11, 26)
        primary = Mock(spec=market.MarketProvider)

        def primary_bars(code, start, end):
            for when in ends:
                if code == "159919":
                    yield market.Bar(code, datetime.combine(previous_day, when.time()), 1, 1, 10, 100)
                if code == "510300" and when == ends[-1]:
                    continue
                yield market.Bar(code, when, 1, 1, 10, 300)

        primary.fetch.side_effect = primary_bars

        def mock_response(url, *, json, **kwargs):
            fields = json["fields"].split(",")
            day = DAY if json["api_name"] == "rt_etf_min_daily" else previous_day
            response = Mock()
            response.json.return_value = {"code": 0, "data": {"fields": fields, "items": [
                ["510300.SH", datetime.combine(day, when.time()).isoformat(sep=" "), 1, 1, 10, 100]
                for when in ends
            ]}}
            return response

        with (
            patch.object(os, "environ", dict(os.environ, TUSHARE_TOKEN="fixture")),
            patch.object(market, "local_now", return_value=NOW),
            patch.object(market.requests, "post", side_effect=mock_response) as post,
            connect(settings.db_path) as db,
        ):
            fallback = market.make_provider("tushare")
            problems = market.collect(db, settings, primary, DAY, "11:00", [previous_day], fallback=fallback)
            self.assertEqual(problems, [])
            self.assertEqual(market.missing_end_codes(db, settings, DAY, "11:00"), ())
            summary = market.summarize(db, settings, DAY, "11:00", [previous_day])
            self.assertTrue(summary.used_fallback)
            self.assertEqual(summary.missing, {})
            self.assertEqual(summary.spikes[0].multiple, 3)
            for when, amounts in ((ends[0], {("akshare", 300), ("tushare", 100)}),
                                  (ends[-1], {("tushare", 100)})):
                rows = db.execute("SELECT provider, amount FROM bars WHERE code=? AND ended=?",
                                  ("510300", when.isoformat()))
                self.assertEqual({tuple(row) for row in rows}, amounts)
        self.assertEqual([call.kwargs["json"]["api_name"] for call in post.call_args_list],
                         ["rt_etf_min_daily", "etf_mins"])

    def test_replay_uses_only_full_groups_and_twenty_same_time_samples(self):
        settings = replace(self.settings, groups={"宽基": ("510300",), "主题": ("512480", "159995"),
                                                   "短历史": ("159919",)})
        with connect(settings.db_path) as db:
            history = TradingCalendar(db, settings).previous(DAY, 20)
            ends = bar_ends(DAY, "15:00")
            bars = []
            for when in ends:
                for position, prior in enumerate(history):
                    previous_end = datetime.combine(prior, when.time())
                    for code in settings.codes:
                        if code == "159919" and position >= 9:
                            continue
                        bars.append(market.Bar(code, previous_end, 1, 1, 10, 100))
                for code in settings.codes:
                    if code == "159995" and when == ends[-1]:
                        continue
                    closing = 0.9 if code == "510300" else 1.1
                    bars.append(market.Bar(code, when, 1, closing, 10, 300))
            market.put_bars(db, settings.provider, bars)
            market.put_bars(db, "another_provider",
                            [market.Bar("159995", ends[-1], 1, 9, 999, 9_999)])
            result = market.summarize(db, settings, DAY, "15:00", history)
            self.assertEqual(result.latest, ends[-1])
            self.assertEqual(result.late, ["主题"])
            self.assertEqual(result.missing["主题"], 1)
            self.assertEqual(result.short_history["短历史"], 6)
            self.assertEqual({spike.group for spike in result.spikes}, {"宽基", "主题"})
            self.assertTrue(all(spike.multiple == 3 and spike.samples == 20 for spike in result.spikes))
            _, content = report.render(DAY, "15:00", result, [], None, [], [])
            self.assertIn("价格下跌", content)
            self.assertIn("价格上涨", content)
            self.assertIn("实际最新 15:00", content)
            self.assertIn("基准样本不足", content)
            empty = market.summarize(db, settings, DAY, "13:00", history)
            self.assertIsNone(empty.latest)
            self.assertEqual(empty.missing["宽基"], 6)

    def test_notice_direction_time_and_deduplication_survive_restart(self):
        settings = self.settings
        first_url = "https://www.huijin-inv.cn/a.shtml"
        article = notices.Article(first_url, "中央汇金", "增持公告", "2026-11-26T15:10", NOW,
                                  "近期，中央汇金公司已经增持了ETF，未来将继续增持。")
        events = notices.extract_events(article)
        self.assertEqual([(e.status, e.operation_time, e.funds) for e in events],
                         [("已增持", "近期", "未披露"), ("拟增持", "未来", "未披露")])
        after_close = replace(article, url="https://www.huijin-inv.cn/c.shtml",
                              published="2026-11-27T15:10", body="中央汇金公司拟减持沪深300ETF。")
        with connect(settings.db_path) as db:
            notices.save_article(db, article, events)
            notices.save_article(db, replace(article, url="https://www.huijin-inv.cn/b.shtml"), events)
            notices.save_article(db, after_close, notices.extract_events(after_close))
            pending = report.available_events(db, DAY, "10:00", 30, True)
            self.assertEqual(len(pending), 2)
            self.assertEqual(pending[0]["url"], first_url)
            report.persist(db, DAY, "10:00", NOW, "标题", "内容", pending)
        with connect(settings.db_path) as db:
            self.assertEqual(tuple(report.stored(db, DAY, "10:00")), ("标题", "内容"))
            self.assertFalse(report.available_events(db, DAY, "15:00", 30, True))
            next_day = date(2026, 11, 30)
            next_events = report.available_events(db, next_day, "10:00", 30, True)
            self.assertEqual([(e["status"], e["funds"]) for e in next_events], [("拟减持", "沪深300ETF")])

    def test_date_only_notice_uses_observed_time_and_holdings_stay_undirected(self):
        article = notices.Article("https://www.crhc.cn/a.htm", "中国国新", "公告", DAY.isoformat(),
                                  at(DAY, "14:50"), "中国国新旗下国新投资拟减持半导体ETF。")
        rejected = replace(article, body="中国国新未曾增持半导体ETF。")
        self.assertFalse(notices.extract_events(rejected))
        related = replace(article, body="中国国新旗下子公司示例资产管理有限公司已增持沪深300ETF。")
        self.assertEqual([event.subject for event in notices.extract_events(related)], ["示例资产管理有限公司"])
        with connect(self.settings.db_path) as db:
            notices.save_article(db, article, notices.extract_events(article))
            self.assertFalse(report.available_events(db, DAY, "14:00", 30, True))
            self.assertEqual(len(report.available_events(db, DAY, "15:00", 30, True)), 1)
            self.assertFalse(report.available_events(db, DAY, "15:00", 30, False))
            record = self.directory / "holdings.json"
            record.write_text(json.dumps([{
                "issuer": "中央汇金", "subject": "中央汇金资产", "title": "季度报告",
                "source_url": "https://example.com/report.pdf", "published": "2026-11-26",
                "as_of": "2026-09-30", "shares": "12345", "fund": "沪深300ETF",
                "original": "中央汇金资产期末持有 12345 份。",
            }]), encoding="utf-8")
            notices.import_holding(db, str(record), NOW)
            holding = report.available_events(db, DAY, "14:00", 30, True)[0]
            self.assertEqual(holding["status"], "期末持仓")
            self.assertEqual(holding["direction"], "未知")
            self.assertEqual(holding["holding_shares"], "12345")
            self.assertIn("买卖时点未知", holding["operation_time"])

    def test_notice_scan_records_time_when_listing_was_seen(self):
        url = "https://www.crhc.cn/notice.htm"
        source = notices.Source("中国国新", "公司新闻", "https://www.crhc.cn",
                                "", "#body", "", feed=("news", "channel", DAY.year))
        observed_at = at(DAY, "15:00:05")

        def article_from_listing(source, url, title, published, observed):
            return notices.Article(url, source.issuer, title, published, observed,
                                   "中国国新旗下国新投资拟增持沪深300ETF。")

        with (
            patch.object(notices, "sources", return_value=[source]),
            patch.object(notices, "feed_entries", return_value=({url: ("公告", DAY.isoformat())}, False)),
            patch.object(notices, "read_article", side_effect=article_from_listing),
            patch.object(notices, "local_now", return_value=observed_at),
            connect(self.settings.db_path) as db,
        ):
            notices.collect(db, at(DAY, "14:59:59"), 30, 1)
            self.assertEqual(db.execute("SELECT first_seen FROM notice_articles").fetchone()[0],
                             observed_at.isoformat())
            self.assertFalse(report.available_events(db, DAY, "15:00", 30, True))
            self.assertEqual(len(report.available_events(db, date(2026, 11, 30), "10:00", 30, True)), 1)

    def test_ambiguous_push_timeout_waits_for_receipt_and_never_sends_twice(self):
        class FakePush:
            sends = 0

            def send(self, *_):
                self.sends += 1
                raise TimeoutError("模拟超时")

            def find(self, title):
                return "receipt123" if title == "唯一标题" else None

            def status(self, code):
                return "delivered" if code == "receipt123" else "accepted"

        client = FakePush()
        with patch.object(push, "local_now", return_value=NOW):
            with connect(self.settings.db_path) as db:
                self.assertEqual(push.send(db, client, DAY, "15:00", "唯一标题", "正文"), "unknown")
            with connect(self.settings.db_path) as db:
                self.assertEqual(push.send(db, client, DAY, "15:00", "唯一标题", "正文"), "unknown")
                push.reconcile(db, client, force=True)
                row = db.execute("SELECT state, short_code FROM deliveries").fetchone()
                self.assertEqual(tuple(row), ("delivered", "receipt123"))
                with self.assertRaises(push.PushError):
                    push.retry(db, client, DAY, "15:00", True)
        self.assertEqual(client.sends, 1)


if __name__ == "__main__":
    unittest.main()
