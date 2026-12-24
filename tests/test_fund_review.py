import sqlite3
import tempfile
import unittest
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch

from etf_monitor import fund_review as review
from etf_monitor.push import Rejected


DAY = date(2026, 12, 23)
FLAT = [100] * 11
TURN = [102, 101, 101] + [100] * 8
LOW = [97] + [100] * 10
RISK = [90, 94] + [100] * 9


def rows(values):
    day = DAY
    out = []
    for i, value in enumerate(values):
        while day.weekday() >= 5:
            day -= timedelta(days=1)
        change = 100 * (value / values[i + 1] - 1) if i + 1 < len(values) else 0
        out.append(dict(FSRQ=str(day), DWJZ=str(value), JZZZL=f"{change:.2f}",
                        SGZT="开放申购", SHZT="开放赎回", FHSP=""))
        day -= timedelta(days=1)
    return out


def pair(a=FLAT, b=FLAT):
    return {"025500": rows(a), "011840": rows(b)}


class FundReviewTests(unittest.TestCase):
    def test_trend_entry_and_no_chase(self):
        self.assertIn("加仓复核", review.review(pair(TURN), DAY))
        self.assertIsNone(review.review(pair([108] + TURN[1:]), DAY))
        self.assertIsNone(review.review(pair([102] + TURN), DAY))
        self.assertIsNone(review.review(pair(), DAY))

    def test_reduction_pause_and_cross_fund_veto(self):
        text = review.review(pair(RISK, LOW), DAY)
        self.assertIn("减仓复核", text)
        self.assertIn("暂停加仓", text)
        self.assertNotIn("加仓复核", review.review(pair(TURN, LOW), DAY))
        self.assertIsNone(review.review(pair([91] + RISK[1:]), DAY))  # 昨日已提示暂停

    def test_suspended_purchase(self):
        data = pair(TURN)
        data["025500"][0]["SGZT"] = "暂停申购"
        self.assertIsNone(review.review(data, DAY))

    def test_invalid_data(self):
        for field, value in (("FHSP", "分红"), ("DWJZ", "NaN"), ("DWJZ", "0"),
                             ("FSRQ", "2026-12-20"), ("JZZZL", "3.0")):
            data = pair()
            data["025500"][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                review.review(data, DAY)
        for data in [pair(FLAT[:9]), pair(FLAT[1:]), {"025500": rows(TURN)}]:
            with self.assertRaises(ValueError):
                review.review(data, DAY)
        data = pair()
        data["011840"].pop(4)
        with self.assertRaises(ValueError):
            review.review(data, DAY)

    def test_realistic_reversal(self):
        a = [0.9630, 1.0203, 1.0274, 1.0437, 1.0393, 1.0369, 1.0207, 1.0315, 1.0733, 1.0466, 1.0510]
        b = [1.3645, 1.4198, 1.4086, 1.4259, 1.4139, 1.3892, 1.3815, 1.3862, 1.4195, 1.4196, 1.4172]
        self.assertEqual(review.classify(list(map(Decimal, map(str, a)))).label, "减仓复核")
        self.assertIn("暂停加仓", review.review(pair(a, b), DAY))

    def test_one_message_per_day_and_no_unknown_replay(self):
        for error, state in [(None, "accepted"), (TimeoutError(), "unknown"), (Rejected(), "rejected")]:
            db = sqlite3.connect(":memory:")
            self.addCleanup(db.close)
            sender = Mock()
            sender.send.side_effect = error
            self.assertEqual(review.deliver(db, DAY, "两只合并", sender), state)
            self.assertEqual(review.deliver(db, DAY, "两只合并", sender), "duplicate")
            self.assertEqual(review.deliver(db, DAY + timedelta(days=1), None, sender), "quiet")
            sender.send.assert_called_once()

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_no_send_preview_stale_and_disabled(self, fetch, bot):
        now = datetime(2026, 12, 23, 21)
        fetch.side_effect = lambda code: pair(LOW)[code]
        self.assertIn("preview", review.run(now))
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual(review.run(now, DAY), "disabled")
        with patch.dict("os.environ", MONITOR_MODE="push", PUSH_CHANNEL="qq", ALERT_PUSH_MODE="push"):
            self.assertEqual(review.run(now.replace(hour=15), DAY), "outside_window")
            self.assertEqual(review.run(now.replace(hour=8), DAY), "outside_window")
            self.assertEqual(review.run(now.replace(day=24), DAY), "waiting")
        # Dedicated FUND_REVIEW_PUSH_MODE decouples off-exchange review from intraday ALERT_PUSH_MODE
        with patch.dict(
            "os.environ",
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="record",
            FUND_REVIEW_PUSH_MODE="push",
        ):
            self.assertEqual(review.run(now.replace(day=24), DAY), "waiting")
        with patch.dict(
            "os.environ",
            MONITOR_MODE="push",
            PUSH_CHANNEL="qq",
            ALERT_PUSH_MODE="push",
            FUND_REVIEW_PUSH_MODE="off",
        ):
            self.assertEqual(review.run(now, DAY), "disabled")
        bot.from_env.assert_not_called()

    @patch.object(review, "QQBot")
    @patch.object(review, "fetch")
    def test_evening_and_morning_share_one_claim(self, fetch, bot):
        fetch.side_effect = lambda code: pair(RISK, LOW)[code]
        with tempfile.TemporaryDirectory(dir=".") as folder, patch.dict(
            "os.environ", MONITOR_MODE="push", PUSH_CHANNEL="qq", ALERT_PUSH_MODE="push",
            MONITOR_DB=folder + "/monitor.sqlite"
        ):
            self.assertEqual(review.run(datetime(2026, 12, 23, 21), DAY), "accepted")
            self.assertEqual(review.run(datetime(2026, 12, 24, 8), DAY), "duplicate")
            bot.from_env.return_value.send.assert_called_once()
