import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch

from etf_monitor import fund_review as review
from etf_monitor.push import Rejected


DAY = date(2026, 12, 23)
FLAT = [100] * 11
REBOUND_MA = [102, 100, 100] + [100] * 8
REBOUND_TWO_DAY = [95, 93, 91, 100, 100, 100, 100, 100, 100, 100, 100]
LOW = [97] + [100] * 10
RISK = [91, 95] + [100] * 9


def rows(values, start_day=DAY):
    day = start_day
    out = []
    for i, value in enumerate(values):
        while day.weekday() >= 5:
            day -= timedelta(days=1)
        change = 100 * (value / values[i + 1] - 1) if i + 1 < len(values) else 0
        out.append(dict(FSRQ=str(day), DWJZ=str(value), JZZZL=f"{change:.2f}",
                        SGZT="开放申购", SHZT="开放赎回", FHSP=""))
        day -= timedelta(days=1)
    return out


def bundle(a=FLAT, b=FLAT, c=FLAT, d=FLAT):
    return {
        "025500": rows(a),
        "011840": rows(b),
        "014320": rows(c),
        "016708": rows(d),
    }


def review_env(**settings):
    # Overlay only the review configuration. Clearing the live process mapping
    # drops empty inherited values on Windows, even on mock teardown.
    env = os.environ.copy()
    for key in ("MONITOR_MODE", "PUSH_CHANNEL", "FUND_REVIEW_PUSH_MODE", "ALERT_PUSH_MODE", "MONITOR_DB"):
        env.pop(key, None)
    return patch.object(os, "environ", {**env, **settings})


class FundReviewTests(unittest.TestCase):
    def test_review_env_restores_host_after_exception(self):
        host = {"MONITOR_MODE": "push", "PUSH_CHANNEL": "qq", "FUND_REVIEW_PUSH_MODE": "push",
                "ALERT_PUSH_MODE": "push", "EMPTY": ""}
        with patch.object(os, "environ", host):
            with self.assertRaisesRegex(RuntimeError, "test exit"):
                with review_env(MONITOR_DB="test"):
                    self.assertEqual(os.environ, {"EMPTY": "", "MONITOR_DB": "test"})
                    raise RuntimeError("test exit")
            self.assertIs(os.environ, host)
            self.assertNotIn("MONITOR_DB", os.environ)
            self.assertEqual(os.environ["EMPTY"], "")

    def test_exit_only_rebound_windows_and_never_buy(self):
        text_ma = review.review(bundle(REBOUND_MA), DAY)
        self.assertIsNotNone(text_ma)
        self.assertIn("反弹减仓窗口", text_ma)
        self.assertIn("【提示】", text_ma)
        self.assertNotIn("加仓复核", text_ma)
        self.assertIn("【其余标的】", text_ma)
        self.assertIn(review.SEP, text_ma)
        self.assertIn("逐批核对份额类别、确认日及适用费率", text_ma)
        self.assertNotRegex(text_ma, r"满\s*[七7]\s*天.*免赎回费")
        self.assertIn("014320", text_ma)
        self.assertIn("016708", text_ma)

        # Two-day rebound >= 3% from 10-day low even while still below MA10
        text_two = review.review(bundle(REBOUND_TWO_DAY), DAY)
        self.assertIsNotNone(text_two)
        self.assertIn("反弹减仓窗口", text_two)
        self.assertNotIn("加仓复核", text_two)

        # Option B: continuous rebound window -> Day 2 without new 10d high is quiet;
        # Day 2 with strict new 10d high triggers 【续窗提示】; Day 3 (every 2 trading days) triggers 【续窗提示】
        self.assertIsNone(review.review(bundle([102] + REBOUND_MA), DAY))
        text_high = review.review(bundle([103] + REBOUND_MA), DAY)
        self.assertIsNotNone(text_high)
        self.assertIn("【续窗提示】", text_high)
        self.assertIn("创近10日净值新高", text_high)

        text_day3 = review.review(bundle([102, 102] + REBOUND_MA), DAY)
        self.assertIsNotNone(text_day3)
        self.assertIn("【续窗提示】", text_day3)
        self.assertIn("连续第3个交易日", text_day3)

        # Day 4 without new high is quiet again
        self.assertIsNone(review.review(bundle([102, 102, 102] + REBOUND_MA), DAY))
        self.assertIsNone(review.review(bundle(), DAY))

    def test_long_rebound_streak_and_truncation_guard(self):
        # Construct 14 consecutive rebound-window days where Days 12/13/14 are NOT new 10d highs
        # Chronological (oldest -> newest): 10 flat base days (90), Day 1 spike 120, Days 2..10 climb 112..120,
        # Day 11 spike 130, Day 12=125, Day 13=126, Day 14=127 (all <= 130, all > MA5 & MA10 with >=1% buffer)
        base = [90] * 10
        days_1_to_11 = [120, 112, 113, 114, 115, 116, 117, 118, 119, 120, 130]
        day12_newest = list(reversed(base + days_1_to_11 + [125]))
        day13_newest = list(reversed(base + days_1_to_11 + [125, 126]))
        day14_newest = list(reversed(base + days_1_to_11 + [125, 126, 127]))

        # Day 12 (even): quiet; Day 13 (odd, every 2 days): triggers; Day 14 (even): quiet
        self.assertEqual(review._rebound_streak(rows(day12_newest), DAY), (12, False))
        self.assertIsNone(review.review(bundle(day12_newest), DAY))

        self.assertEqual(review._rebound_streak(rows(day13_newest), DAY), (13, False))
        text_d13 = review.review(bundle(day13_newest), DAY)
        self.assertIsNotNone(text_d13)
        self.assertIn("【续窗提示】", text_d13)
        self.assertIn("连续第13个交易日", text_d13)

        self.assertEqual(review._rebound_streak(rows(day14_newest), DAY), (14, False))
        self.assertIsNone(review.review(bundle(day14_newest), DAY))

        # Truncated sample (only 12 rows left, all 3 offsets in rebound window -> streak=3, truncated=True):
        # parity reminder MUST be suppressed when not hitting a new 10d high
        truncated_day13 = day13_newest[:12]
        self.assertEqual(review._rebound_streak(rows(truncated_day13), DAY), (3, True))
        self.assertIsNone(review.review(bundle(truncated_day13), DAY))

    def test_compare_two_two_date_split_fails_closed(self):
        # P2: 2-2 split across 4 funds has no strict majority and must raise ValueError
        data = bundle()
        data["014320"].pop(4)
        data["016708"].pop(4)
        with self.assertRaises(ValueError):
            review.compare(data, DAY)

    def test_narrow_range_whipsaw_buffer(self):
        # P1-1/P1-2: tiny +0.3% / +0.4% micro-cross above MA5 & MA10 must NOT trigger rebound exit
        self.assertEqual(
            review.classify(list(map(Decimal, ["100.3"] + ["100"] * 9))).label,
            "观察不动",
        )
        self.assertIsNone(review.review(bundle([100.3] + [100] * 10), DAY))
        whipsaw = [100.4, 100.0, 100.4, 100.0, 100.4, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0]
        self.assertIsNone(review.review(bundle(whipsaw), DAY))
        # Meeting >= 1% above MA10 (or >= 2% rebound from 10d low) does trigger
        self.assertEqual(
            review.classify(list(map(Decimal, ["101.2"] + ["100"] * 9))).label,
            "反弹减仓窗口",
        )

    def test_breakdown_weakness_and_next_day_overview(self):
        text = review.review(bundle(RISK, LOW), DAY)
        self.assertIsNotNone(text)
        self.assertIn("破位控险复核", text)
        self.assertIn("弱势禁买", text)
        self.assertIn("只退不进原则", text)
        self.assertNotIn("加仓复核", text)
        # Already in breakdown state yesterday -> quiet
        self.assertIsNone(review.review(bundle([90] + RISK), DAY))

    def test_suspended_redemption_downgrade_and_recovery(self):
        data = bundle(REBOUND_MA)
        data["025500"][0]["SHZT"] = "暂停赎回"
        self.assertIsNone(review.review(data, DAY))

        data_risk = bundle(RISK)
        data_risk["025500"][0]["SHZT"] = "暂停赎回"
        signals = review.compare(data_risk, DAY)
        self.assertEqual(signals["025500"].label, "弱势禁买")

        # Yesterday downgraded by suspended redemption -> today resumed open redemption triggers upgrade
        data_recover = bundle([90] + RISK)
        data_recover["025500"][1]["SHZT"] = "暂停赎回"
        data_recover["025500"][0]["SHZT"] = "开放赎回"
        text = review.review(data_recover, DAY)
        self.assertIsNotNone(text)
        self.assertIn("破位控险复核", text)

    def test_single_fund_anomaly_isolated_without_blocking_others(self):
        # P0-1/P1-1: single-fund dividend, empty JZZZL, bad NAV, or misaligned date only marks that fund
        for field, value in (
            ("FHSP", "分红"),
            ("DWJZ", "NaN"),
            ("DWJZ", "0"),
            ("FSRQ", "2026-12-20"),
            ("JZZZL", "3.0"),
            ("JZZZL", ""),
        ):
            data = bundle(RISK, FLAT, FLAT, FLAT)
            data["016708"][0][field] = value
            with self.subTest(field=field, value=value):
                text = review.review(data, DAY)
                self.assertIsNotNone(text)
                self.assertIn("▸ 东方阿尔法科技智选C 025500\n  【提示】破位控险复核", text)
                self.assertTrue("人工核对" in text or "数据未到" in text)

        # Dividend rolled onto day 11 (rows[10]) must NOT block other 3 funds or crash recovery
        data_day11 = bundle(RISK, FLAT, FLAT, FLAT)
        data_day11["016708"][10]["FHSP"] = "分红"
        text_day11 = review.review(data_day11, DAY)
        self.assertIsNotNone(text_day11)
        self.assertIn("破位控险复核", text_day11)
        self.assertEqual(review.compare(data_day11, DAY)["016708"].label, "观察不动")

        # Single fund with missing internal trading day is isolated via majority date consensus
        data_gap = bundle(RISK, FLAT, FLAT, FLAT)
        data_gap["016708"].pop(4)
        signals = review.compare(data_gap, DAY)
        self.assertEqual(signals["025500"].label, "破位控险复核")
        self.assertEqual(signals["016708"].label, "人工核对")

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_bad_first_row_never_blocks_healthy_notification_or_leaks_raw_values(self, fetch, bot):
        data = bundle(RISK)
        del data["011840"][0]["DWJZ"]
        data["014320"][0]["DWJZ"] = "invalid-nav"
        data["016708"][0]["JZZZL"] = "invalid-change"
        fetch.side_effect = data.__getitem__
        with tempfile.TemporaryDirectory() as folder, review_env(
            MONITOR_MODE="push", PUSH_CHANNEL="qq", FUND_REVIEW_PUSH_MODE="push",
            MONITOR_DB=folder + "/monitor.sqlite",
        ):
            self.assertEqual(review.run(datetime(2026, 12, 23, 21), DAY), "accepted")
        bot.from_env.return_value.send.assert_called_once()
        _, body = bot.from_env.return_value.send.call_args.args
        self.assertIn("▸ 东方阿尔法科技智选C 025500\n  【提示】破位控险复核", body)
        for code in ("011840", "014320", "016708"):
            self.assertIn(f"{code}\n  人工核对（", body)
        self.assertNotIn("invalid-", body)

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_quiet_preview_hides_missing_and_invalid_first_row_values(self, fetch, bot):
        data = bundle()
        del data["011840"][0]["DWJZ"]
        del data["014320"][0]["JZZZL"]
        data["016708"][0]["DWJZ"] = "NaN"
        fetch.side_effect = data.__getitem__
        preview = review.run(datetime(2026, 12, 23, 21))
        self.assertIn("无新增触发", preview)
        self.assertIn("025500\n  净值 100（0.00%）｜观察不动", preview)
        for code in ("011840", "014320", "016708"):
            self.assertIn(f"{code}\n  人工核对（", preview)
        self.assertNotIn("NaN", preview)
        bot.from_env.assert_not_called()

    def test_all_funds_invalid_still_fails_closed(self):
        bad_all = bundle()
        for code in review.FUNDS:
            bad_all[code][0]["FHSP"] = "分红"
        with self.assertRaises(ValueError):
            review.review(bad_all, DAY)

        short_all = {code: rows(FLAT[:9]) for code in review.FUNDS}
        with self.assertRaises(ValueError):
            review.review(short_all, DAY)

        stale_all = {code: rows(FLAT)[1:] for code in review.FUNDS}
        with self.assertRaises(ValueError):
            review.review(stale_all, DAY)

    def test_realistic_reversal(self):
        a = [0.9630, 1.0203, 1.0274, 1.0437, 1.0393, 1.0369, 1.0207, 1.0315, 1.0733, 1.0466, 1.0510]
        b = [1.3645, 1.4198, 1.4086, 1.4259, 1.4139, 1.3892, 1.3815, 1.3862, 1.4195, 1.4196, 1.4172]
        self.assertEqual(review.classify(list(map(Decimal, map(str, a)))).label, "破位控险复核")
        text = review.review(bundle(a, b), DAY)
        self.assertIsNotNone(text)
        self.assertIn("弱势禁买", text)
        self.assertNotIn("加仓复核", text)

    def test_one_message_per_day_and_no_unknown_replay(self):
        for error, state in [(None, "accepted"), (TimeoutError(), "unknown"), (Rejected(), "rejected")]:
            db = sqlite3.connect(":memory:")
            self.addCleanup(db.close)
            sender = Mock()
            sender.send.side_effect = error
            self.assertEqual(review.deliver(db, DAY, "四只合并", sender), state)
            self.assertEqual(review.deliver(db, DAY, "四只合并", sender), "duplicate")
            self.assertEqual(review.deliver(db, DAY + timedelta(days=1), None, sender), "quiet")
            sender.send.assert_called_once_with("观潮｜场外退出复核", "四只合并")

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_no_send_preview_stale_and_disabled(self, fetch, bot):
        now = datetime(2026, 12, 23, 21)
        fetch.side_effect = lambda code: bundle(LOW)[code]
        self.assertIn("preview", review.run(now))

        # Quiet preview still renders full 4-fund snapshot for next-day planning
        fetch.side_effect = lambda code: bundle()[code]
        quiet_preview = review.run(now)
        self.assertIn("无新增触发", quiet_preview)
        self.assertIn("016708", quiet_preview)

        # P2: staggered evening publish in preview picks latest common FSRQ instead of crashing
        def staggered(code):
            if code == "025500":
                return rows(FLAT, start_day=date(2026, 12, 24))
            return rows(FLAT, start_day=DAY)

        fetch.side_effect = staggered
        staggered_preview = review.run(datetime(2026, 12, 24, 20, 30))
        self.assertIn(f"preview {DAY}", staggered_preview)

        fetch.side_effect = lambda code: bundle(LOW)[code]
        with review_env():
            self.assertEqual(review.run(now, DAY), "disabled")
        with review_env(MONITOR_MODE="push", PUSH_CHANNEL="qq", ALERT_PUSH_MODE="push"):
            self.assertEqual(review.run(now.replace(hour=15), DAY), "outside_window")
            self.assertEqual(review.run(now.replace(hour=8), DAY), "outside_window")
            self.assertEqual(review.run(now.replace(day=24), DAY), "waiting")
        # Dedicated FUND_REVIEW_PUSH_MODE decouples off-exchange review from intraday ALERT_PUSH_MODE
        with review_env(
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="record",
            FUND_REVIEW_PUSH_MODE="push",
        ):
            self.assertEqual(review.run(now.replace(day=24), DAY), "waiting")
        with review_env(
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="push",
            FUND_REVIEW_PUSH_MODE="off",
        ):
            self.assertEqual(review.run(now, DAY), "disabled")
        bot.from_env.assert_not_called()

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_single_fund_delay_or_fetch_error_waits_evening_and_degrades_morning(self, fetch, bot):
        def fetch_with_failure(code):
            if code == "016708":
                raise TimeoutError("eastmoney timeout")
            return bundle(RISK, LOW)[code]

        fetch.side_effect = fetch_with_failure
        with tempfile.TemporaryDirectory() as folder, review_env(
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="push",
            MONITOR_DB=folder + "/monitor.sqlite",
        ):
            # Evening window waits for the delayed/timed-out fund
            self.assertEqual(review.run(datetime(2026, 12, 23, 21), DAY), "waiting")
            bot.from_env.assert_not_called()
            # Morning final window degrades gracefully and notifies healthy funds with explicit note
            self.assertEqual(review.run(datetime(2026, 12, 24, 8), DAY), "accepted")
            title, body = bot.from_env.return_value.send.call_args[0]
            self.assertEqual(title, "观潮｜场外退出复核")
            self.assertIn("破位控险复核", body)
            self.assertIn("数据未到", body)
            self.assertIn("后续补出不再补发", body)

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_evening_and_morning_share_one_claim_and_legacy_db_compat(self, fetch, bot):
        fetch.side_effect = lambda code: bundle(RISK, LOW)[code]
        with tempfile.TemporaryDirectory() as folder, review_env(
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="push",
            MONITOR_DB=folder + "/monitor.sqlite",
        ):
            self.assertEqual(review.run(datetime(2026, 12, 23, 21), DAY), "accepted")
            self.assertEqual(review.run(datetime(2026, 12, 24, 8), DAY), "duplicate")
            bot.from_env.return_value.send.assert_called_once()

        # Pre-populated row written by legacy 2-fund script returns duplicate without sending
        bot.reset_mock()
        with tempfile.TemporaryDirectory() as folder, review_env(
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="push",
            MONITOR_DB=folder + "/monitor.sqlite",
        ):
            db_path = folder + "/fund-review.sqlite"
            with closing(sqlite3.connect(db_path)) as db:
                with db:
                    db.execute("CREATE TABLE reviews (day TEXT PRIMARY KEY, state TEXT NOT NULL, checked_at TEXT NOT NULL)")
                    db.execute("INSERT INTO reviews VALUES (?,?,?)", (str(DAY), "quiet", "2026-12-23T20:15:00+08:00"))
            self.assertEqual(review.run(datetime(2026, 12, 23, 21), DAY), "duplicate")
            bot.from_env.return_value.send.assert_not_called()
