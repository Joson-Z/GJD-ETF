import hashlib
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import strategy_qq as qq
import strategy_brief as brief


class SimulationQQ(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 31, 10, 5, tzinfo=brief.BJ)
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        qq.init(self.db)
        self.plans = {(i, c): {"orders_json": '[{"action":"hold_flat"}]', "ma40": 1.0}
                      for i in range(5) for c in brief.CODES}
        self.code = "562500"
        self.q = SimpleNamespace(status="trading", low_price=10010, high_price=11000,
                                 last_price=10050, volume=100, quote_time=self.now.replace(tzinfo=None))
        self.buy = {"action": "limit_buy", "price": 1.0}

    def test_calendar(self):
        self.assertEqual(qq.slot(self.now), "watch")
        self.assertFalse(qq.slot(self.now + timedelta(days=1)))
        self.assertFalse(qq.slot(self.now.replace(hour=12)))
        self.assertEqual(qq.slot(self.now.replace(hour=21, minute=11)), "final")
        for hm in qq.SLOTS:
            h, m = map(int, hm.split(":"))
            self.assertEqual(qq.slot(self.now.replace(hour=h, minute=m)), hm)

    def test_no_backfill(self):
        self.assertIsNone(qq.produce(self.db, None, self.now, self.now + timedelta(seconds=1)))
        self.assertIsNone(qq.produce(self.db, None, self.now, self.now.replace(second=1)))
        self.assertFalse(qq.slot(self.now.replace(hour=17)))

    def test_boundaries(self):
        state = lambda: brief.quote_state(self.buy, self.q)
        self.assertEqual(state(), "接近")
        self.q.last_price += 1
        self.assertEqual(state(), "未到")
        self.q.low_price = 10000
        self.assertEqual(state(), "触价")
        self.assertEqual(brief.quote_state({"action":"limit_sell","price":1.1}, self.q), "触价")
        self.assertEqual(brief.quote_state({"action":"stop_sell","price":1}, self.q), "触价")
        self.assertEqual(brief.quote_state({"action":"open_buy"}, self.q), "开盘待核")

    def test_fresh_and_independent(self):
        def check():
            return brief.observe(self.plans, {self.code: self.q}, self.now)
        self.q.low_price = 9990
        for i in (0, 1):
            self.plans[i, self.code]["orders_json"] = json.dumps([self.buy])
        self.assertNotIn("多类同向", check()[0])
        self.plans[3, self.code]["orders_json"] = json.dumps([self.buy])
        self.assertIn("多类同向买", check()[0])
        self.plans[4, self.code]["orders_json"] = '[{"action":"open_sell"}]'
        self.assertIn("买卖并存", check()[0])
        self.q.quote_time -= timedelta(minutes=3)
        self.assertEqual(check()[1], {})

    def test_dedup_claim_before_delivery(self):
        def fire(kind, stage):
            return qq.claim(self.db, self.now, kind, "msg", {"k": (stage, "a")})
        self.assertTrue(fire("09:40", "接近"))
        self.assertFalse(fire("watch", "接近"))
        self.assertTrue(fire("watch", "触价"))
        self.assertFalse(fire("watch", "触价"))
        self.assertFalse(fire("watch", "接近"))
        self.assertTrue(qq.claim(self.db, self.now, "test", "预览", {}))
        self.assertFalse(qq.claim(self.db, self.now + timedelta(days=1), "test", "预览", {}))

    def test_no_legacy_or_missing(self):
        self.db.execute("CREATE TABLE forward_plans(plan_key TEXT,target_day TEXT)")
        self.db.execute("INSERT INTO forward_plans VALUES('legacy','2026-12-31')")
        with self.assertRaises(ValueError):
            brief.rows(self.db, "plans", "2026-12-31")

    def test_watch_same_minute_does_not_consume_an_unsent_trigger(self):
        events = {"first": ("接近", "562500\n  动量 接近 限买 1.000")}
        self.assertTrue(qq.claim(self.db, self.now, "watch", "", events))
        events["second"] = ("触价", "510300\n  护盾 触价 止损 1.000")
        self.assertIsNone(qq.claim(self.db, self.now, "watch", "", events))
        later = qq.claim(self.db, self.now + timedelta(minutes=1), "watch", "", events)
        self.assertIn("止损 1.000", later["body"])
        self.assertNotIn("562500", later["body"])

    def test_phone_plan_preserves_all_codes_states_and_multiple_prices(self):
        self.plans[0, self.code]["orders_json"] = json.dumps(
            [self.buy, {"action":"stop_sell","price":0.905}])
        self.plans[0, "588170"]["orders_json"] = '[{"action":"hold_position"}]'
        rendered = brief.plan_text(self.plans)
        self.assertIn(brief.SEP, rendered)
        self.assertIn("限买 1.000", rendered)
        self.assertIn("止损 0.905", rendered)
        self.assertIn("持有：半导设备 588170", rendered)
        for c in brief.CODES:
            self.assertIn(brief.etf_label(c), rendered)
        for _, _, name in brief.RULES:
            self.assertIn(name, rendered)
        self.assertLessEqual(max(map(brief.width, rendered.splitlines())), brief.WIDTH)

    def test_watch_ranks_stops_and_identifies_unconfirmed_quotes(self):
        self.q.low_price = 9990
        self.plans[3,self.code]["orders_json"] = json.dumps([self.buy])
        self.plans[4,self.code]["orders_json"] = '[{"action":"stop_sell","price":1}]'
        text, events = brief.observe(self.plans, {self.code:self.q}, self.now)
        self.assertIn("行情 1/5", text)
        self.assertIn("缺失或过期", text)
        self.assertIn("买卖并存", text)
        msg = qq.claim(self.db, self.now, "watch", text, events)
        self.assertLess(msg["body"].index("止损"), msg["body"].index("限买"))
        self.assertIn("触价不等于成交", msg["body"])
        self.assertEqual(msg["body"].count(self.code), 1)
        self.assertNotIn("成交确认", msg["body"])

    def test_header_short_and_long_payload_keeps_disclaimer(self):
        summary = "\n".join(sid[:4]+" "+name for sid, _, name in brief.RULES)
        payload = summary+("\n\n【明细】\n  588170 限买 1.000"*100)
        msg = qq.claim(self.db, self.now, "09:00", payload, {})
        self.assertLessEqual(len(msg["body"]), 1450)
        self.assertTrue(msg["body"].endswith(qq.NOTE))
        self.assertIn("部分明细省略", msg["body"])
        self.assertLessEqual(max(map(brief.width, msg["title"].splitlines())), brief.WIDTH)
        self.assertTrue(msg["body"].startswith(summary))
        self.assertEqual(msg["body"].count("【明细】"), msg["body"].count("1.000"))

    def test_baseline_is_quote_based_and_late_first_sample_is_silent(self):
        self.plans[3, self.code]["orders_json"] = json.dumps([self.buy])
        since = self.now - timedelta(minutes=5)
        with patch.object(qq, "read_batch", return_value=(self.plans, None)), \
                patch.object(qq, "make_quote_provider") as provider:
            provider.return_value.fetch_snapshots.side_effect = [{}, {self.code:self.q}, {self.code:self.q}]
            self.assertIsNone(qq.produce(self.db, None, self.now, since))
            self.assertIsNone(qq.produce(self.db, None, self.now+timedelta(minutes=1), since))
            self.q.low_price = 9990
            msg = qq.produce(self.db, None, self.now+timedelta(minutes=2), since)
            self.assertIn("触价 1 项", msg["body"])

    def test_lunch_and_stale_snapshot_separated(self):
        now = self.now.replace(hour=13, minute=0)
        self.q.quote_time = now.replace(tzinfo=None, hour=11, minute=30)
        self.assertTrue(brief.valid_quote(self.q, now))
        self.assertFalse(brief.valid_quote(self.q, now+timedelta(minutes=1)))
        self.q.quote_time -= timedelta(days=1)
        self.assertFalse(brief.valid_quote(self.q, now))

    def build_ledger(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        db = sqlite3.connect(root/"paper_forward.sqlite")
        self.addCleanup(db.close)
        day, prior = "2026-12-31", "2026-12-30"
        db.executescript("""
            CREATE TABLE forward_plans (plan_key,target_day,strategy_id,rule_version,code,
                protocol_sha256,signal_day,signal_close,orders_json,plan_digest,created_at);
            CREATE TABLE forward_settlements (settle_key,target_day,strategy_id,rule_version,code,
                protocol_sha256,signal_day,settled_at,fill_count,fills_json,end_equity);
            CREATE TABLE forward_states (state_key,as_of_day,strategy_id,rule_version,code,
                equity,recorded_at);
            CREATE TABLE forward_reconciliations (batch_id,checked_at,due_day,status,exit_code,
                settled_count,trade_fill_count,next_plan_actual,expected_count,next_plan_expected,
                latest_complete_day,issues_json);
        """)
        before = prior + "T21:10:00+08:00"
        after = day + "T21:10:00+08:00"
        for i, (sid, ver, _) in enumerate(brief.RULES):
            for c in brief.CODES:
                key = f"{brief.BATCH}:{day}:{sid}:v{ver}:{c}"
                actual = i == 3 and c == self.code
                orders = json.dumps([self.buy if actual else {"action": "hold_flat"}])
                raw = f"{prior}|{day}|{sid}|{c}|1.000000|{orders}"
                digest = hashlib.sha256(raw.encode()).hexdigest()[:16]
                head = key, day, sid, ver, c, brief.PROTOCOLS[int(i>=3)], prior
                db.execute("INSERT INTO forward_plans VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                           (*head, 1., orders, digest, before))
                fills = [dict(side="buy", price=1., shares=100)] if actual else []
                db.execute("INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                           (*head, after, len(fills), json.dumps(fills), 1.))
                db.execute("INSERT INTO forward_states VALUES (?,?,?,?,?,?,?)",
                           (key.replace(day, prior), prior, sid, ver, c, 1., before))
        batch = dict(batch_id=brief.BATCH, checked_at=after, due_day=day, status="complete", exit_code=0,
                     settled_count=25, trade_fill_count=1, next_plan_actual=25, expected_count=25,
                     next_plan_expected=25, latest_complete_day=day)
        db.execute("INSERT INTO forward_reconciliations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                   (*batch.values(), "[]"))
        batch.update(next_plan_day=brief.next_official_session(day), missing_keys=[], extra_keys=[], issues=[])
        report = {"zero_real_capital": True, "batch_reports": {brief.BATCH: batch}}
        (root/"paper-forward.json").write_text(json.dumps(report), encoding="utf8")
        db.commit()
        return root, db

    def test_verified_close_emits_once_and_ledger_is_read_only(self):
        root, _ = self.build_ledger()
        now = self.now.replace(hour=21, minute=11)
        before = (root/"paper_forward.sqlite").read_bytes()
        msg = qq.produce(self.db, root, now, self.now)
        self.assertIn("模拟结算 25/25", msg["body"])
        self.assertIn("▸ D左侧 机器人 562500", msg["body"])
        self.assertIn("买 100份 @1.000", msg["body"])
        self.assertIsNone(qq.produce(self.db, root, now+timedelta(minutes=5), self.now))
        self.assertEqual(before, (root/"paper_forward.sqlite").read_bytes())

    def test_reject_bad_time_reconciliation_direction_and_fractional_shares(self):
        statements = [
            "UPDATE forward_plans SET created_at='2026-12-30T14:59:59+08:00'",
            "UPDATE forward_plans SET created_at='2026-12-31T09:25:00+08:00'",
            "UPDATE forward_settlements SET settled_at='2026-12-31T14:55:00+08:00'",
            "UPDATE forward_settlements SET settled_at='2026-12-31T21:10:01+08:00'",
            "UPDATE forward_states SET recorded_at='2027-01-01T08:30:00+08:00'",
            "UPDATE forward_reconciliations SET next_plan_expected=15",
            "UPDATE forward_settlements SET fills_json=replace(fills_json,'buy','sell')",
            "UPDATE forward_settlements SET fills_json=replace(fills_json,'100','1.5')",
            "UPDATE forward_settlements SET fills_json='{}' WHERE fill_count=0",
            "UPDATE forward_plans SET plan_digest='different'",
        ]
        for statement in statements:
            with self.subTest(statement=statement):
                root, db = self.build_ledger()
                db.execute(statement)
                db.commit()
                with self.assertRaises(ValueError):
                    brief.read_batch(root, self.now.replace(hour=21, minute=11), True)
                self.assertIsNone(qq.produce(self.db, root, self.now.replace(hour=21, minute=11), self.now))
        self.assertEqual(self.db.execute("SELECT count(*) FROM claims").fetchone()[0], 0)

    def test_daily_result(self):
        states = {k: dict(equity=10000) for k in self.plans}
        settled = {k: dict(end_equity=10000, fill_count=0, fills_json="[]") for k in self.plans}
        settled[0,self.code].update(end_equity=10500, fill_count=1,
                                    fills_json='[{"side":"buy","price":1,"shares":100}]')
        self.plans[3,self.code]["orders_json"] = json.dumps([self.buy])
        text = brief.settlement_text(self.plans, (settled, states))
        self.assertIn("· 护盾 +1.00%｜成交1笔", text)
        self.assertIn("▸ 护盾 机器人 562500\n  买 100份 @1.000", text)
        self.assertIn("【有单零成交】\n▸ D左侧\n  机器人 562500", text)

    @patch.object(qq, "read_batch", side_effect=ValueError())
    def test_blocked(self, _):
        now = self.now.replace(hour=21, minute=11)
        self.assertIsNone(qq.produce(self.db, None, now, self.now))
        with self.assertRaises(ValueError):
            qq.produce(self.db, None, now, self.now, True)
        msg = qq.produce(self.db, None, now.replace(hour=23), self.now)
        self.assertIn("对账延迟", msg["title"])
