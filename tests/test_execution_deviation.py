"""Offline unit tests for `tools/execution_deviation.py` (including Codex P0-03 regressions)."""
from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from tools import execution_deviation as ed

REPO_ROOT = Path(__file__).resolve().parents[1]


class ExecutionDeviationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def _run_cli(self, *args: str) -> str:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = ed.main(list(args))
        self.assertEqual(rc, 0)
        return buf.getvalue()

    def test_duplicate_wrong_and_ambiguous_reference_never_reassigned(self):
        from dataclasses import replace
        base = ("2026-12-28", "Q006", "512480", "buy", "open_buy", 1.25, 100)
        refs = [ed.PaperReferenceOrder(k, *base, origin_order_key=k) for k in ("A", "B")]
        rec = ed.ExecutionRecord(*base, "filled", 1.25, 100, ref_import_key="A",
                                 origin_order_key="A", fill_seq=0)
        for bad in (rec, replace(rec, code="510300"), replace(rec, ref_import_key="C"),
                    replace(rec, origin_order_key="B"), replace(rec, paper_shares=200)):
            with self.assertRaises(ValueError):
                ed.match_paper_references(refs, [rec, bad])
        legacy = replace(rec, ref_import_key="", origin_order_key="", fill_seq=None)
        self.assertEqual(ed.match_paper_references(refs, [legacy]), ({}, refs))
        self.assertEqual(ed.match_paper_references(refs[:1], [legacy])[1], [])

    def test_buy_sell_slippage_sign_convention(self) -> None:
        self.assertAlmostEqual(ed.directional_slippage_bps("buy", 1.000, 1.005), 50.0, places=6)
        self.assertAlmostEqual(ed.directional_slippage_bps("buy", 1.000, 0.997), -30.0, places=6)
        self.assertAlmostEqual(ed.directional_slippage_bps("sell", 1.000, 0.995), 50.0, places=6)
        self.assertAlmostEqual(ed.directional_slippage_bps("sell", 1.000, 1.004), -40.0, places=6)
        self.assertIsNone(ed.directional_slippage_bps("buy", 1.000, None))

    def test_validation_and_note_sanitization(self) -> None:
        rec = ed.ExecutionRecord(
            trade_day="2026-12-28",
            strategy_id="Q003_NAIVE_MA40_CAP",
            code="588170",
            side="buy",
            paper_action="open_buy",
            paper_price=1.200,
            paper_shares=3000,
            actual_status="filled",
            actual_price=1.202,
            actual_shares=3000,
            actual_fee=5.0,
            note='资金账号: 8888123456 总资产 120万元 {"token": "secret99"} C:\\Users\\me\\personal.txt 开盘稍晚下单',
        ).normalized()
        self.assertNotIn("8888123456", rec.note)
        self.assertNotIn("120万", rec.note)
        self.assertNotIn("secret99", rec.note)
        self.assertNotIn("C:\\Users", rec.note)
        self.assertIn("开盘稍晚下单", rec.note)

        with self.assertRaises(ValueError):
            ed.ExecutionRecord(
                trade_day="2026-12-28",
                strategy_id="Q003",
                code="588170",
                side="buy",
                paper_action="limit_buy",
                paper_price=1.200,
                paper_shares=1000,
                actual_status="partial",
                actual_price=1.200,
                actual_shares=1000,
            ).normalized()

        with self.assertRaises(ValueError):
            ed.ExecutionRecord(
                trade_day="2026-12-28",
                strategy_id="Q003",
                code="588170",
                side="buy",
                paper_action="limit_buy",
                paper_price=1.200,
                paper_shares=1000,
                actual_status="missed",
                actual_price=1.200,
                actual_shares=0,
            ).normalized()

        with self.assertRaises(ValueError):
            ed.ExecutionRecord(
                trade_day="2026-12-28",
                strategy_id="Q003",
                code="588170",
                side="buy",
                paper_action="limit_buy",
                paper_price=1.200,
                paper_shares=1000,
                actual_status="missed",
                actual_price=None,
                actual_shares=0,
                actual_fee=1.0,
            ).normalized()

    def test_missed_partial_chased_skipped_and_unrecorded_four_states(self) -> None:
        # Codex P0-03 #4: Explicitly distinguish unrecorded, missed, skipped_by_user, and partial!
        records = [
            ed.ExecutionRecord("2026-12-21", "Q003", "588170", "buy", "open_buy", 1.0, 1000, "filled", 1.001, 1000, 0.5),
            ed.ExecutionRecord("2026-12-22", "Q003", "588170", "sell", "open_sell", 1.0, 1000, "filled", 0.999, 1000, 0.5),
            ed.ExecutionRecord("2026-12-23", "Q005", "515980", "buy", "open_buy", 1.0, 1000, "filled", 1.000, 1000, 0.5),
            ed.ExecutionRecord("2026-12-24", "Q005", "515980", "buy", "limit_buy", 1.0, 1000, "chased", 1.003, 1000, 0.5),
            ed.ExecutionRecord("2026-12-25", "Q004", "512480", "buy", "limit_buy", 1.0, 1000, "partial", 1.001, 600, 0.3),
            ed.ExecutionRecord("2026-12-28", "Q004", "512480", "buy", "limit_buy", 1.0, 1000, "missed", None, 0, 0.0),
            ed.ExecutionRecord("2026-12-29", "Q003", "562500", "buy", "open_buy", 1.0, 1000, "skipped_by_user", None, 0, 0.0),
            ed.ExecutionRecord("2026-12-30", "Q003", "562500", "sell", "open_sell", 1.0, 1000, "skipped_by_user", None, 0, 0.0),
        ]
        # Plus 2 imported paper reference orders still unrecorded!
        refs = [
            ed.PaperReferenceOrder("k-u1", "2026-12-31", "Q003", "588170", "buy", "open_buy", 1.0, 1000, fill_seq=0),
            ed.PaperReferenceOrder("k-u2", "2026-12-31", "Q004", "512480", "buy", "limit_buy", 1.0, 1000, fill_seq=0),
        ]
        m = ed.compute_metrics(records, paper_references=refs)
        self.assertEqual(m["summary"]["total_records"], 8)
        self.assertEqual(m["summary"]["actionable_count"], 6)
        self.assertEqual(m["summary"]["executed_count"], 5)
        self.assertEqual(m["summary"]["unrecorded_count"], 2)

        # Verify 4-state distinction in status_breakdown & Markdown output
        sb = m["status_breakdown"]
        self.assertEqual(sb["unrecorded"]["count"], 2)
        self.assertEqual(sb["missed"]["count"], 1)
        self.assertEqual(sb["skipped_by_user"]["count"], 2)
        self.assertEqual(sb["partial"]["count"], 1)
        self.assertEqual(sb["filled"]["count"], 3)
        self.assertEqual(sb["chased"]["count"], 1)

        er = m["execution_rates"]
        # Unrecorded does NOT inflate missed_order_rate!
        self.assertAlmostEqual(er["fill_rate"], 5 / 6, places=4)
        self.assertAlmostEqual(er["full_fill_rate"], 4 / 6, places=4)
        self.assertAlmostEqual(er["missed_order_rate"], 1 / 6, places=4)
        self.assertAlmostEqual(er["partial_fill_ratio"], 1 / 6, places=4)
        self.assertAlmostEqual(er["partial_among_executed_ratio"], 1 / 5, places=4)
        self.assertAlmostEqual(er["avg_partial_share_ratio"], 0.6, places=4)
        self.assertAlmostEqual(er["chased_order_rate"], 1 / 6, places=4)
        self.assertAlmostEqual(er["skipped_by_user_rate"], 2 / 8, places=4)
        self.assertAlmostEqual(er["share_fill_rate"], 4600 / 6000, places=4)

        md = ed.render_markdown_report(m)
        for label in ("未补录", "明确漏单", "主动放弃", "部分成交"):
            self.assertIn(label, md)

    def test_p0_03_import_q006_plans_and_fills_inherits_strategy_and_is_idempotent(self) -> None:
        # Codex P0-03 #1 & #3: Importing `data/q006-v1/plans-and-fills.json` (if present) or synthetic identical schema
        real_q006 = REPO_ROOT / "data/q006-v1/plans-and-fills.json"
        if real_q006.is_file():
            ledger = self.root / "q006_real.sqlite"
            st1 = ed.import_paper_orders(ledger, real_q006)
            self.assertEqual(st1["parsed"], 53)
            self.assertEqual(st1["inserted"], 53)
            self.assertEqual(st1["skipped_duplicate"], 0)

            refs = ed.load_paper_references(ledger)
            self.assertEqual(len(refs), 53)
            self.assertEqual({r.strategy_id for r in refs}, {"Q006_COMBINED_V1"})
            self.assertEqual({r.rule_version for r in refs}, {1})
            self.assertNotIn("UNKNOWN", {r.strategy_id for r in refs})

            # Record one manual fill, then re-import same file -> 0 duplicates & manual record preserved!
            first = refs[0]
            saved = ed.append_record(
                ledger,
                ed.ExecutionRecord(
                    trade_day=first.trade_day,
                    batch_id=first.batch_id,
                    strategy_id=first.strategy_id,
                    rule_version=first.rule_version,
                    code=first.code,
                    side=first.side,
                    paper_action=first.paper_action,
                    origin_order_key=first.origin_order_key,
                    fill_seq=first.fill_seq,
                    ref_import_key=first.import_key,
                    paper_price=first.paper_price,
                    paper_shares=first.paper_shares,
                    actual_status="filled",
                    actual_price=round(first.paper_price + 0.002, 4),
                    actual_shares=first.paper_shares,
                    actual_fee=1.0,
                ),
            )
            with self.assertRaises(ValueError):
                ed.append_record(ledger, saved)
            self.assertIsNone(ed.lookup_paper_reference(
                ledger, trade_day=first.trade_day, strategy_id=first.strategy_id,
                code="999999", side=first.side, ref_import_key=first.import_key,
                prefer_unmatched=False))
            st2 = ed.import_paper_orders(ledger, real_q006)
            self.assertEqual(st2, {"parsed": 53, "inserted": 0, "skipped_duplicate": 53})
            recs_after = ed.load_records(ledger)
            self.assertEqual(len(recs_after), 1)
            self.assertEqual(recs_after[0].record_id, saved.record_id)
            self.assertEqual(ed.count_unmatched_paper_references(ledger, recs_after), 52)

        # Synthetic top-level inheritance test (runs even without data/q006-v1)
        syn = self.root / "syn-q006.json"
        syn.write_text(
            json.dumps(
                {
                    "strategy_id": "Q006_COMBINED_V1",
                    "rule_version": 1,
                    "batch_id": "study-2026",
                    "fills": [
                        {"day": "2025-12-29", "signal_day": "2025-12-26", "code": "588170", "side": "buy", "order_kind": "open_strong", "price": 1.523, "shares": 5100, "fee": 0.7767},
                        {"day": "2025-12-29", "signal_day": "2025-12-26", "code": "588170", "side": "buy", "order_kind": "dip_tier1", "price": 1.410, "shares": 1400, "fee": 0.1974},
                    ],
                }
            ),
            encoding="utf-8",
        )
        orders = ed.parse_paper_orders_from_source(syn)
        self.assertEqual(len(orders), 2)
        self.assertEqual({o.strategy_id for o in orders}, {"Q006_COMBINED_V1"})
        self.assertEqual({o.rule_version for o in orders}, {1})
        self.assertEqual({o.batch_id for o in orders}, {"study-2026"})
        self.assertEqual(len({o.import_key for o in orders}), 2)

    def test_p0_03_same_day_multi_order_identity_no_collision_and_filter_consistency(self) -> None:
        # Codex P0-03 #2, #3, #5: Multiple orders on SAME (day, strategy, code, side) NEVER collide;
        # date range & strategy filters apply consistently to BOTH matched records AND unrecorded orders!
        src = self.root / "multi_same_day.json"
        src.write_text(
            json.dumps(
                {
                    "batch_id": "cmp-2026-12-25",
                    "strategies": {
                        "Q004_LEFT_D_BATCH": {
                            "version": 2,
                            "fills": [
                                {"day": "2026-07-08", "signal_day": "2026-07-07", "code": "588170", "side": "sell", "price": 1.400, "shares": 1000, "fee": 0.14, "note": "限价止盈#1"},
                                {"day": "2026-07-08", "signal_day": "2026-07-07", "code": "588170", "side": "sell", "price": 1.420, "shares": 1000, "fee": 0.142, "note": "限价止盈#2"},
                                {"day": "2026-07-08", "signal_day": "2026-07-07", "code": "588170", "side": "sell", "price": 1.440, "shares": 1000, "fee": 0.144, "note": "限价止盈#3"},
                                {"day": "2026-07-10", "signal_day": "2026-07-09", "code": "588170", "side": "sell", "price": 1.450, "shares": 1000, "fee": 0.145, "note": "限价止盈#1"},
                            ],
                        },
                        "Q003_NAIVE_MA40_CAP": {
                            "version": 3,
                            "fills": [
                                {"day": "2026-07-08", "signal_day": "2026-07-07", "code": "515980", "side": "buy", "price": 1.200, "shares": 3000, "fee": 0.36, "note": "朴素MA40建仓"},
                            ],
                        },
                    },
                }
            ),
            encoding="utf-8",
        )

        for suffix in (".sqlite", ".jsonl"):
            ledger = self.root / f"multi_test{suffix}"
            st1 = ed.import_paper_orders(ledger, src)
            self.assertEqual(st1, {"parsed": 5, "inserted": 5, "skipped_duplicate": 0})
            # Idempotent re-import
            st2 = ed.import_paper_orders(ledger, src)
            self.assertEqual(st2, {"parsed": 5, "inserted": 0, "skipped_duplicate": 5})

            refs_0708 = ed.load_paper_references(
                ledger, strategy_id="Q004_LEFT_D_BATCH", from_day="2026-07-08", to_day="2026-07-08"
            )
            self.assertEqual(len(refs_0708), 3)
            self.assertEqual([r.fill_seq for r in refs_0708], [0, 1, 2])
            self.assertEqual(len({r.import_key for r in refs_0708}), 3)

            # Ambiguous backfill without --fill-seq / --ref-key must fail cleanly
            with self.assertRaises(ValueError):
                ed.lookup_paper_reference(
                    ledger,
                    trade_day="2026-07-08",
                    strategy_id="Q004_LEFT_D_BATCH",
                    code="588170",
                    side="sell",
                    raise_on_ambiguous=True,
                )

            # Record fill_seq=0 via CLI -> MUST leave fill_seq=1 and fill_seq=2 unrecorded (2 unrecorded on 07-08)!
            rec0 = json.loads(
                self._run_cli(
                    "--ledger", str(ledger), "record",
                    "--trade-day", "2026-07-08",
                    "--strategy-id", "Q004_LEFT_D_BATCH",
                    "--code", "588170",
                    "--side", "sell",
                    "--fill-seq", "0",
                    "--actual-status", "filled",
                    "--actual-price", "1.398",
                    "--actual-shares", "1000",
                    "--actual-fee", "0.5",
                )
            )
            self.assertEqual(rec0["ref_import_key"], refs_0708[0].import_key)
            self.assertEqual(rec0["fill_seq"], 0)
            self.assertEqual(rec0["rule_version"], 2)
            self.assertEqual(rec0["batch_id"], "cmp-2026-12-25")

            # Record fill_seq=1 via exact --ref-key
            rec1 = json.loads(
                self._run_cli(
                    "--ledger", str(ledger), "record",
                    "--trade-day", "2026-07-08",
                    "--strategy-id", "Q004_LEFT_D_BATCH",
                    "--code", "588170",
                    "--side", "sell",
                    "--ref-key", refs_0708[1].import_key,
                    "--actual-status", "missed",
                )
            )
            self.assertEqual(rec1["ref_import_key"], refs_0708[1].import_key)

            # Filter report to Q004 on 2026-07-08 ONLY:
            # 3 refs on 07-08 -> 2 matched (1 filled + 1 missed), EXACTLY 1 unrecorded (fill_seq=2)!
            # Must NOT include 2026-07-10 Q004 ref OR 2026-07-08 Q003 ref!
            rep_q4_0708 = json.loads(
                self._run_cli(
                    "--ledger", str(ledger), "report",
                    "--strategy-id", "Q004_LEFT_D_BATCH",
                    "--from-day", "2026-07-08",
                    "--to-day", "2026-07-08",
                    "--format", "json",
                )
            )
            self.assertEqual(rep_q4_0708["summary"]["total_records"], 2)
            self.assertEqual(rep_q4_0708["summary"]["paper_reference_count"], 3)
            self.assertEqual(rep_q4_0708["summary"]["matched_paper_reference_count"], 2)
            self.assertEqual(rep_q4_0708["summary"]["unrecorded_count"], 1)
            self.assertEqual(rep_q4_0708["unrecorded_orders"][0]["import_key"], refs_0708[2].import_key)
            self.assertEqual(list(rep_q4_0708["by_strategy"].keys()), ["Q004_LEFT_D_BATCH"])

            # Filter report to Q003 on 2026-07-08 ONLY: 0 recorded, 1 unrecorded (515980)
            rep_q3_0708 = json.loads(
                self._run_cli(
                    "--ledger", str(ledger), "report",
                    "--strategy-id", "Q003_NAIVE_MA40_CAP",
                    "--from-day", "2026-07-08",
                    "--to-day", "2026-07-08",
                    "--format", "json",
                )
            )
            self.assertEqual(rep_q3_0708["summary"]["total_records"], 0)
            self.assertEqual(rep_q3_0708["summary"]["paper_reference_count"], 1)
            self.assertEqual(rep_q3_0708["summary"]["unrecorded_count"], 1)
            self.assertEqual(list(rep_q3_0708["by_strategy"].keys()), ["Q003_NAIVE_MA40_CAP"])

            # Filter report to Q004 on 2026-07-10 ONLY: 0 recorded, 1 unrecorded (07-10)
            rep_q4_0710 = json.loads(
                self._run_cli(
                    "--ledger", str(ledger), "report",
                    "--strategy-id", "Q004_LEFT_D_BATCH",
                    "--from-day", "2026-07-10",
                    "--to-day", "2026-07-10",
                    "--format", "json",
                )
            )
            self.assertEqual(rep_q4_0710["summary"]["total_records"], 0)
            self.assertEqual(rep_q4_0710["summary"]["unrecorded_count"], 1)
            self.assertEqual(rep_q4_0710["unrecorded_orders"][0]["trade_day"], "2026-07-10")

            # Re-importing source after manual records preserves manual records untouched
            st3 = ed.import_paper_orders(ledger, src)
            self.assertEqual(st3["inserted"], 0)
            self.assertEqual(len(ed.load_records(ledger)), 2)

    def test_drag_aggregation_actual_and_normalized_slot(self) -> None:
        recs = [
            ed.ExecutionRecord("2026-12-01", "Q003", "588170", "buy", "open_buy", 1.000, 4000, "filled", 1.002, 4000, 5.00),
            ed.ExecutionRecord("2026-12-30", "Q003", "588170", "sell", "open_sell", 1.000, 4000, "filled", 0.999, 4000, 5.00),
        ]
        m = ed.compute_metrics(recs, slot_capital=10_000.0, span_trading_days=22)
        self.assertFalse(m["summary"]["annualization_low_sample_warning"])
        self.assertAlmostEqual(m["summary"]["annualization_factor"], 11.0, places=4)
        self.assertAlmostEqual(m["slippage"]["median_bps"], 15.0, places=2)
        self.assertAlmostEqual(m["slippage"]["notional_weighted_bps"], 15.0, places=2)

        da = m["drag"]["actual_trade_basis"]
        self.assertAlmostEqual(da["executed_paper_notional_rmb"], 8000.0, places=2)
        self.assertAlmostEqual(da["slippage_drag_rmb"], 12.0, places=4)
        self.assertAlmostEqual(da["actual_fee_rmb"], 10.0, places=4)
        self.assertAlmostEqual(da["modeled_paper_fee_rmb"], 0.8, places=4)
        self.assertAlmostEqual(da["excess_fee_rmb"], 9.2, places=4)
        self.assertAlmostEqual(da["cumulative_excess_drag_rmb"], 21.2, places=4)
        self.assertAlmostEqual(da["cumulative_excess_drag_bps"], 26.5, places=2)

        ds = m["drag"]["normalized_slot_basis"]
        self.assertEqual(ds["distinct_slots"], 1)
        self.assertAlmostEqual(ds["cumulative_excess_drag_rmb_per_slot"], 21.2, places=4)
        self.assertAlmostEqual(ds["cumulative_excess_drag_bps_per_slot"], 21.2, places=2)
        self.assertAlmostEqual(ds["annualized_excess_drag_rmb_per_slot"], 233.2, places=2)
        self.assertAlmostEqual(ds["annualized_excess_drag_bps_per_slot"], 233.2, places=2)

        tiny = [
            ed.ExecutionRecord("2026-12-01", "Q003", "588170", "buy", "open_buy", 1.000, 4000, "filled", 1.002, 400, 0.20),
        ]
        m_tiny = ed.compute_metrics(tiny, slot_capital=10_000.0, span_trading_days=10)
        self.assertTrue(m_tiny["summary"]["annualization_low_sample_warning"])
        self.assertAlmostEqual(m_tiny["drag"]["actual_trade_basis"]["slippage_drag_rmb"], 0.8, places=4)
        self.assertAlmostEqual(m_tiny["drag"]["normalized_slot_basis"]["cumulative_slippage_drag_rmb_per_slot"], 8.0, places=4)

    def test_alert_threshold_flags(self) -> None:
        clean = [
            ed.ExecutionRecord("2026-12-01", "Q003", "588170", "buy", "open_buy", 1.0, 2000, "filled", 1.001, 2000, 0.2),
            ed.ExecutionRecord("2026-12-28", "Q003", "588170", "sell", "open_sell", 1.0, 2000, "filled", 0.999, 2000, 0.2),
        ]
        m_green = ed.compute_metrics(clean, span_trading_days=242)
        self.assertEqual(m_green["alerts"]["alert_level"], "green")
        self.assertEqual(m_green["alerts"]["flags"], [])

        high_slip = [
            ed.ExecutionRecord("2026-12-01", "Q003", "588170", "buy", "open_buy", 1.0, 2000, "filled", 1.004, 2000, 0.2),
            ed.ExecutionRecord("2026-12-02", "Q003", "588170", "sell", "open_sell", 1.0, 2000, "filled", 0.995, 2000, 0.2),
        ]
        m_slip = ed.compute_metrics(high_slip, span_trading_days=242)
        self.assertEqual(m_slip["alerts"]["alert_level"], "red")
        self.assertIn("HIGH_MEDIAN_SLIPPAGE", {f["code"] for f in m_slip["alerts"]["flags"]})

        high_miss = [
            ed.ExecutionRecord("2026-12-01", "Q003", "588170", "buy", "open_buy", 1.0, 2000, "filled", 1.0005, 2000, 0.2),
            ed.ExecutionRecord("2026-12-02", "Q003", "588170", "buy", "limit_buy", 1.0, 2000, "filled", 1.0005, 2000, 0.2),
            ed.ExecutionRecord("2026-12-03", "Q003", "588170", "buy", "limit_buy", 1.0, 2000, "filled", 1.0005, 2000, 0.2),
            ed.ExecutionRecord("2026-12-04", "Q003", "588170", "buy", "limit_buy", 1.0, 2000, "missed", None, 0, 0.0),
        ]
        m_miss = ed.compute_metrics(high_miss, span_trading_days=242)
        self.assertEqual(m_miss["alerts"]["alert_level"], "red")
        self.assertIn("HIGH_MISSED_ORDER_RATE", {f["code"] for f in m_miss["alerts"]["flags"]})

        high_partial = [
            ed.ExecutionRecord("2026-12-01", "Q004", "588170", "buy", "limit_buy", 1.0, 2000, "filled", 1.0005, 2000, 0.2),
            ed.ExecutionRecord("2026-12-02", "Q004", "588170", "buy", "limit_buy", 1.0, 2000, "partial", 1.0005, 1000, 0.1),
            ed.ExecutionRecord("2026-12-03", "Q004", "588170", "sell", "limit_sell", 1.0, 2000, "filled", 0.9995, 2000, 0.2),
        ]
        m_part = ed.compute_metrics(high_partial, span_trading_days=242)
        self.assertEqual(m_part["alerts"]["alert_level"], "yellow")
        self.assertIn("HIGH_PARTIAL_FILL_RATIO", {f["code"] for f in m_part["alerts"]["flags"]})

    def test_sqlite_references_reject_invalid_fees_counts_and_prices(self):
        source = self.root / "invalid.sqlite"
        ledger = self.root / "untouched.sqlite"
        with closing(sqlite3.connect(source)) as db:
            db.execute("CREATE TABLE forward_settlements(settle_key,target_day,strategy_id,code,fill_count,fills_json)")
            db.execute("CREATE TABLE forward_plans(plan_key,target_day,strategy_id,code,signal_close,orders_json)")
            for count, fee in [(2, 0), (1, -1), (1, True), (1, "NaN")]:
                fills = [dict(side="buy", price=1, shares=100, fee=fee)]
                db.execute("DELETE FROM forward_settlements")
                db.execute("INSERT INTO forward_settlements VALUES('k','2026-12-28','s','588170',?,?)",
                           (count, json.dumps(fills)))
                db.commit()
                with self.assertRaises(ValueError):
                    ed.import_paper_orders(ledger, source)
            for close, price in [("inf", None), (1, 0), (1, True), (1, "NaN")]:
                db.execute("DELETE FROM forward_plans")
                db.execute("INSERT INTO forward_plans VALUES('k','2026-12-28','s','588170',?,?)",
                           (close, json.dumps([dict(action="open_buy", price=price, shares=100)])))
                db.commit()
                with self.assertRaises(ValueError):
                    ed.import_paper_orders(ledger, source, source_kind="sqlite_plans")
        self.assertFalse(ledger.exists())

    def test_import_paper_from_sqlite_and_cli_round_trip(self) -> None:
        pf_db = self.root / "paper_forward.sqlite"
        with closing(sqlite3.connect(pf_db)) as db:
            db.execute(
                """CREATE TABLE forward_settlements (
                    settle_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, fill_count INTEGER, fills_json TEXT
                )"""
            )
            db.execute(
                """CREATE TABLE forward_plans (
                    plan_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, signal_close REAL, orders_json TEXT
                )"""
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-2026-12-25:2026-12-28:Q003_NAIVE_MA40_CAP:v3:588170",
                    "2026-12-28",
                    "Q003_NAIVE_MA40_CAP",
                    3,
                    "588170",
                    1,
                    json.dumps([{"side": "buy", "shares": 3000, "price": 1.250, "fee": 0.375, "note": "朴素MA40建仓"}]),
                ),
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-2026-12-25:2026-12-29:Q003_NAIVE_MA40_CAP:v3:588170",
                    "2026-12-29",
                    "Q003_NAIVE_MA40_CAP",
                    3,
                    "588170",
                    1,
                    json.dumps([{"side": "sell", "shares": 3000, "price": 1.300, "fee": 0.39, "note": "朴素MA40止盈"}]),
                ),
            )
            db.execute(
                "INSERT INTO forward_plans VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-2026-12-25:2026-12-30:Q004_LEFT_D_BATCH:v2:512480",
                    "2026-12-30",
                    "Q004_LEFT_D_BATCH",
                    2,
                    "512480",
                    1.000,
                    json.dumps([{"action": "limit_buy", "price": 0.920, "budget_yuan": 2000.0}]),
                ),
            )
            db.commit()

        ledger_sqlite = self.root / "exec_dev.sqlite"
        out_md = self.root / "report.md"

        imp1 = json.loads(self._run_cli("--ledger", str(ledger_sqlite), "import-paper", "--source", str(pf_db)))
        self.assertEqual(imp1, {"parsed": 2, "inserted": 2, "skipped_duplicate": 0})
        imp2 = json.loads(self._run_cli("--ledger", str(ledger_sqlite), "import-paper", "--source", str(pf_db)))
        self.assertEqual(imp2, {"parsed": 2, "inserted": 0, "skipped_duplicate": 2})

        imp_plans = json.loads(
            self._run_cli(
                "--ledger", str(ledger_sqlite), "import-paper",
                "--source", str(pf_db), "--source-kind", "sqlite_plans",
            )
        )
        self.assertEqual(imp_plans["inserted"], 1)

        rec1 = json.loads(
            self._run_cli(
                "--ledger", str(ledger_sqlite), "record",
                "--trade-day", "2026-12-28",
                "--strategy-id", "Q003_NAIVE_MA40_CAP",
                "--code", "588170",
                "--side", "buy",
                "--actual-status", "filled",
                "--actual-price", "1.255",
                "--actual-shares", "3000",
                "--actual-fee", "5.0",
                "--note", "资金账号 123456789 开盘手动买入",
            )
        )
        self.assertTrue(rec1["saved"])
        self.assertEqual(rec1["batch_id"], "cmp-2026-12-25")
        self.assertEqual(rec1["rule_version"], 3)
        self.assertAlmostEqual(rec1["slippage_bps"], 40.0, places=2)

        rec2 = json.loads(
            self._run_cli(
                "--ledger", str(ledger_sqlite), "record",
                "--trade-day", "2026-12-29",
                "--strategy-id", "Q003_NAIVE_MA40_CAP",
                "--code", "588170",
                "--side", "sell",
                "--actual-status", "filled",
                "--actual-price", "1.302",
                "--actual-shares", "3000",
                "--actual-fee", "5.0",
            )
        )
        self.assertLess(rec2["slippage_bps"], 0.0)

        rep_json = json.loads(
            self._run_cli("--ledger", str(ledger_sqlite), "report", "--format", "json")
        )
        self.assertEqual(rep_json["summary"]["total_records"], 2)
        self.assertEqual(rep_json["summary"]["unrecorded_count"], 1)
        self.assertNotIn("123456789", json.dumps(rep_json, ensure_ascii=False))

        md_out = self._run_cli(
            "--ledger", str(ledger_sqlite), "report", "--format", "markdown", "--out", str(out_md)
        )
        self.assertIn("观潮人工成交偏差统计报告", md_out)
        self.assertIn("Q003_NAIVE_MA40_CAP", md_out)
        self.assertTrue(out_md.is_file())

    def test_empty_skipped_only_multi_slot_and_filters(self) -> None:
        m_empty = ed.compute_metrics([])
        self.assertEqual(m_empty["summary"]["total_records"], 0)
        self.assertEqual(m_empty["alerts"]["alert_level"], "green")
        self.assertIsNone(m_empty["slippage"]["median_bps"])

        m_skip = ed.compute_metrics(
            [ed.ExecutionRecord("2026-12-28", "Q003", "588170", "buy", "open_buy", 1.0, 1000, "skipped_by_user", None, 0, 0.0)]
        )
        self.assertEqual(m_skip["summary"]["actionable_count"], 0)
        self.assertEqual(m_skip["execution_rates"]["skipped_by_user_rate"], 1.0)
        self.assertEqual(m_skip["alerts"]["alert_level"], "green")

        self.assertAlmostEqual(ed.estimate_paper_fee(10_000.0, "sell", "588170"), 1.0, places=4)
        self.assertAlmostEqual(ed.estimate_paper_fee(10_000.0, "sell", "600519"), 6.0, places=4)

        two_slots = [
            ed.ExecutionRecord("2026-12-01", "Q003", "588170", "buy", "open_buy", 1.0, 2000, "filled", 1.002, 2000, 0.2),
            ed.ExecutionRecord("2026-12-02", "Q005", "515980", "buy", "open_buy", 1.0, 2000, "filled", 1.004, 2000, 0.2),
        ]
        m_two = ed.compute_metrics(two_slots, slot_capital=10_000.0, span_trading_days=242)
        self.assertEqual(m_two["drag"]["normalized_slot_basis"]["distinct_slots"], 2)
        self.assertAlmostEqual(m_two["drag"]["normalized_slot_basis"]["cumulative_slippage_drag_rmb_per_slot"], 6.0, places=4)
        self.assertAlmostEqual(m_two["drag"]["normalized_slot_basis"]["cumulative_excess_drag_bps_per_slot"], 6.0, places=2)

        ledger = self.root / "filter.sqlite"
        for r in two_slots:
            ed.append_record(ledger, r)
        only_q005 = ed.load_records(ledger, strategy_id="Q005", code="515980", from_day="2026-12-02", to_day="2026-12-02")
        self.assertEqual(len(only_q005), 1)
        self.assertEqual(only_q005[0].code, "515980")

    def test_import_actuals_csv_json_dry_run_idempotent_and_fail_closed(self) -> None:
        ledger = self.root / "batch_actuals.sqlite"
        ref_src = self.root / "refs.json"
        ref_src.write_text(
            json.dumps(
                {
                    "batch_id": "cmp-test",
                    "strategy_id": "Q003_NAIVE_MA40_CAP",
                    "rule_version": 3,
                    "fills": [
                        {
                            "day": "2026-12-28",
                            "code": "588170",
                            "side": "buy",
                            "action": "open_buy",
                            "price": 0.700,
                            "shares": 3000,
                            "fee": 0.21,
                            "fill_seq": 0,
                            "order_key": "k1",
                        },
                        {
                            "day": "2026-12-28",
                            "code": "588170",
                            "side": "buy",
                            "action": "limit_buy",
                            "price": 0.685,
                            "shares": 2000,
                            "fee": 0.14,
                            "fill_seq": 1,
                            "order_key": "k2",
                        },
                    ],
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        imp = ed.import_paper_orders(ledger, ref_src)
        self.assertEqual(imp["inserted"], 2)

        csv_path = self.root / "actuals.csv"
        csv_path.write_text(
            "trade_day,strategy_id,code,side,fill_seq,actual_status,actual_price,actual_shares,actual_fee,note\n"
            "2026-12-28,Q003_NAIVE_MA40_CAP,588170,buy,0,filled,0.701,3000,0.30,开盘人工成交\n"
            "2026-12-28,Q003_NAIVE_MA40_CAP,588170,buy,1,missed,,0,0,午后未盯盘\n",
            encoding="utf-8-sig",
        )
        dry = ed.import_actual_records(ledger, csv_path, dry_run=True)
        self.assertTrue(dry["ok"])
        self.assertEqual(dry["validated"], 2)
        self.assertEqual(dry["inserted"], 0)
        self.assertEqual(len(ed.load_records(ledger)), 0)

        saved = ed.import_actual_records(ledger, csv_path)
        self.assertTrue(saved["ok"])
        self.assertEqual(saved["inserted"], 2)
        self.assertEqual(len(ed.load_records(ledger)), 2)

        # Idempotent re-import
        rerun = ed.import_actual_records(ledger, csv_path)
        self.assertTrue(rerun["ok"])
        self.assertEqual(rerun["inserted"], 0)
        self.assertEqual(rerun["skipped_duplicate"], 2)

        # Conflicting overwrite for already-claimed ref fails closed (0 inserted)
        conflict_json = self.root / "conflict.json"
        conflict_json.write_text(
            json.dumps(
                [
                    {
                        "trade_day": "2026-12-28",
                        "strategy_id": "Q003_NAIVE_MA40_CAP",
                        "code": "588170",
                        "side": "buy",
                        "fill_seq": 0,
                        "actual_status": "filled",
                        "actual_price": 0.705,
                        "actual_shares": 3000,
                        "actual_fee": 0.30,
                    }
                ],
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        conflict = ed.import_actual_records(ledger, conflict_json)
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["inserted"], 0)
        self.assertEqual(len(conflict["errors"]), 1)

        # Ambiguous row without fill_seq fails closed on whole batch (atomic 0 write)
        ledger2 = self.root / "batch_atomic.sqlite"
        ed.import_paper_orders(ledger2, ref_src)
        ambig_json = self.root / "ambig.json"
        ambig_json.write_text(
            json.dumps(
                {
                    "records": [
                        {
                            "trade_day": "2026-12-28",
                            "strategy_id": "Q003_NAIVE_MA40_CAP",
                            "code": "588170",
                            "side": "buy",
                            "fill_seq": 0,
                            "actual_status": "filled",
                            "actual_price": 0.701,
                            "actual_shares": 3000,
                            "actual_fee": 0.30,
                        },
                        {
                            "trade_day": "2026-12-28",
                            "strategy_id": "Q003_NAIVE_MA40_CAP",
                            "code": "588170",
                            "side": "buy",
                            "actual_status": "missed",
                            "actual_shares": 0,
                            "actual_fee": 0,
                        },
                    ]
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        ambig = ed.import_actual_records(ledger2, ambig_json)
        self.assertFalse(ambig["ok"])
        self.assertEqual(ambig["inserted"], 0)
        self.assertEqual(len(ed.load_records(ledger2)), 0)

    def test_strict_numeric_validation_rejects_truncation_bool_non_finite_and_overflow(self) -> None:
        bad_ints = [
            100.5,
            "100.5",
            100.0,
            "100.0",
            1e2,
            "1e2",
            True,
            False,
            "True",
            "nan",
            "inf",
            "-inf",
            float("nan"),
            float("inf"),
            float("-inf"),
            -100,
            "-100",
            10**20,
            "100000000000000000000",
            "1_000",
            "abc",
        ]
        for bad in bad_ints:
            with self.assertRaises(ValueError, msg=f"paper_shares should reject {bad!r}"):
                ed.ExecutionRecord(
                    "2026-12-28", "Q003", "588170", "buy", "open_buy",
                    1.0, bad, "filled", 1.001, 100, 0.1,  # type: ignore[arg-type]
                ).normalized()
            with self.assertRaises(ValueError, msg=f"actual_shares should reject {bad!r}"):
                ed.ExecutionRecord(
                    "2026-12-28", "Q003", "588170", "buy", "open_buy",
                    1.0, 1000, "filled", 1.001, bad, 0.1,  # type: ignore[arg-type]
                ).normalized()

        # Zero paper_shares and bool/empty/nan/inf floats are rejected
        for bad_float in (True, False, "nan", "inf", "-inf", float("nan"), float("inf"), "", " ", -0.1, 0):
            with self.assertRaises(ValueError, msg=f"paper_price should reject {bad_float!r}"):
                ed.ExecutionRecord(
                    "2026-12-28", "Q003", "588170", "buy", "open_buy",
                    bad_float, 1000, "filled", 1.0, 1000, 0.1,  # type: ignore[arg-type]
                ).normalized()
        with self.assertRaises(ValueError):
            ed.ExecutionRecord(
                "2026-12-28", "Q003", "588170", "buy", "open_buy",
                1.0, 0, "missed", None, 0, 0.0,
            ).normalized()
        with self.assertRaises(ValueError):
            ed.ExecutionRecord(
                "2026-12-28", "Q003", "588170", "buy", "open_buy",
                1.0, 1000, "missed", False, 0, 0.0,  # type: ignore[arg-type]
            ).normalized()
        with self.assertRaises(ValueError):
            ed.ExecutionRecord.from_dict(
                {
                    "trade_day": "2026-12-28",
                    "strategy_id": "Q003",
                    "code": "588170",
                    "side": "buy",
                    "paper_action": "open_buy",
                    "paper_price": 1.0,
                    "paper_shares": "100.5",
                    "actual_status": "filled",
                    "actual_price": 1.001,
                    "actual_shares": 100,
                }
            )

    def test_import_actuals_whole_batch_rollback_csv_json_jsonl(self) -> None:
        ref_src = self.root / "refs_rb.json"
        ref_src.write_text(
            json.dumps(
                {
                    "batch_id": "cmp-rb",
                    "strategy_id": "Q003_NAIVE_MA40_CAP",
                    "rule_version": 3,
                    "fills": [
                        {
                            "day": "2026-12-28", "code": "588170", "side": "buy",
                            "action": "open_buy", "price": 0.700, "shares": 3000,
                            "fee": 0.21, "fill_seq": 0, "order_key": "rb1",
                        },
                        {
                            "day": "2026-12-28", "code": "588170", "side": "buy",
                            "action": "limit_buy", "price": 0.685, "shares": 2000,
                            "fee": 0.14, "fill_seq": 1, "order_key": "rb2",
                        },
                        {
                            "day": "2026-12-29", "code": "588170", "side": "sell",
                            "action": "open_sell", "price": 0.720, "shares": 3000,
                            "fee": 0.22, "fill_seq": 0, "order_key": "rb3",
                        },
                    ],
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        for ledger_suffix in (".sqlite", ".jsonl"):
            ledger = self.root / f"rb_ledger{ledger_suffix}"
            ed.import_paper_orders(ledger, ref_src)
            # Pre-seed one valid record so we verify rollback preserves prior state
            seed_ref = ed.load_paper_references(ledger, from_day="2026-12-29")[0]
            ed.append_record(
                ledger,
                ed.ExecutionRecord(
                    trade_day=seed_ref.trade_day,
                    batch_id=seed_ref.batch_id,
                    strategy_id=seed_ref.strategy_id,
                    rule_version=seed_ref.rule_version,
                    code=seed_ref.code,
                    side=seed_ref.side,
                    paper_action=seed_ref.paper_action,
                    origin_order_key=seed_ref.origin_order_key,
                    fill_seq=seed_ref.fill_seq,
                    ref_import_key=seed_ref.import_key,
                    paper_price=seed_ref.paper_price,
                    paper_shares=seed_ref.paper_shares,
                    actual_status="filled",
                    actual_price=0.721,
                    actual_shares=3000,
                    actual_fee=0.30,
                ),
            )
            before = ed.load_records(ledger)
            self.assertEqual(len(before), 1)

            # 1) CSV batch with valid row + truncated float actual_shares -> 0 inserted
            bad_csv = self.root / f"bad_float{ledger_suffix}.csv"
            bad_csv.write_text(
                "trade_day,strategy_id,code,side,fill_seq,actual_status,actual_price,actual_shares,actual_fee\n"
                "2026-12-28,Q003_NAIVE_MA40_CAP,588170,buy,0,filled,0.701,3000,0.30\n"
                "2026-12-28,Q003_NAIVE_MA40_CAP,588170,buy,1,filled,0.686,2000.5,0.20\n",
                encoding="utf-8-sig",
            )
            res_csv = ed.import_actual_records(ledger, bad_csv)
            self.assertFalse(res_csv["ok"])
            self.assertEqual(res_csv["inserted"], 0)
            self.assertEqual(len(res_csv["errors"]), 1)
            self.assertEqual(ed.load_records(ledger), before)

            # 2) CSV batch with scientific notation / nan / inf / bool shares -> 0 inserted
            for bad_share in ("1e2", "nan", "inf", "True", "2000.0", "999999999999999999999"):
                bad_csv.write_text(
                    "trade_day,strategy_id,code,side,fill_seq,actual_status,actual_price,actual_shares,actual_fee\n"
                    "2026-12-28,Q003_NAIVE_MA40_CAP,588170,buy,0,filled,0.701,3000,0.30\n"
                    f"2026-12-28,Q003_NAIVE_MA40_CAP,588170,buy,1,filled,0.686,{bad_share},0.20\n",
                    encoding="utf-8-sig",
                )
                res = ed.import_actual_records(ledger, bad_csv)
                self.assertFalse(res["ok"], f"Expected failure for {bad_share}")
                self.assertEqual(res["inserted"], 0)
                self.assertEqual(ed.load_records(ledger), before)

            # 3) JSONL batch with valid row + conflicting duplicate claim -> 0 inserted
            bad_jsonl = self.root / f"bad_dup{ledger_suffix}.jsonl"
            bad_jsonl.write_text(
                "\n".join(
                    [
                        json.dumps({
                            "trade_day": "2026-12-28", "strategy_id": "Q003_NAIVE_MA40_CAP",
                            "code": "588170", "side": "buy", "fill_seq": 0,
                            "actual_status": "filled", "actual_price": 0.701,
                            "actual_shares": 3000, "actual_fee": 0.30,
                        }),
                        json.dumps({
                            "trade_day": "2026-12-28", "strategy_id": "Q003_NAIVE_MA40_CAP",
                            "code": "588170", "side": "buy", "fill_seq": 0,
                            "actual_status": "filled", "actual_price": 0.709,
                            "actual_shares": 3000, "actual_fee": 0.30,
                        }),
                    ]
                ) + "\n",
                encoding="utf-8",
            )
            res_jsonl = ed.import_actual_records(ledger, bad_jsonl)
            self.assertFalse(res_jsonl["ok"])
            self.assertEqual(res_jsonl["inserted"], 0)
            self.assertEqual(ed.load_records(ledger), before)

            # 4) JSONL batch with valid row + bool paper_shares -> 0 inserted
            bad_jsonl_bool = self.root / f"bad_bool{ledger_suffix}.jsonl"
            bad_jsonl_bool.write_text(
                "\n".join(
                    [
                        json.dumps({
                            "trade_day": "2026-12-28", "strategy_id": "Q003_NAIVE_MA40_CAP",
                            "code": "588170", "side": "buy", "fill_seq": 0,
                            "actual_status": "filled", "actual_price": 0.701,
                            "actual_shares": 3000, "actual_fee": 0.30,
                        }),
                        json.dumps({
                            "trade_day": "2026-12-28", "strategy_id": "Q003_NAIVE_MA40_CAP",
                            "code": "588170", "side": "buy", "fill_seq": 1,
                            "paper_shares": True,
                            "actual_status": "filled", "actual_price": 0.686,
                            "actual_shares": 2000, "actual_fee": 0.20,
                        }),
                    ]
                ) + "\n",
                encoding="utf-8",
            )
            res_bool = ed.import_actual_records(ledger, bad_jsonl_bool)
            self.assertFalse(res_bool["ok"])
            self.assertEqual(res_bool["inserted"], 0)
            self.assertEqual(ed.load_records(ledger), before)

            # 5) Clean JSONL batch with identical duplicate row is idempotent and inserts 2 distinct rows
            good_jsonl = self.root / f"good{ledger_suffix}.jsonl"
            row0 = json.dumps({
                "trade_day": "2026-12-28", "strategy_id": "Q003_NAIVE_MA40_CAP",
                "code": "588170", "side": "buy", "fill_seq": 0,
                "actual_status": "filled", "actual_price": 0.701,
                "actual_shares": " 3000 ", "actual_fee": 0.30,
            })
            row1 = json.dumps({
                "trade_day": "2026-12-28", "strategy_id": "Q003_NAIVE_MA40_CAP",
                "code": "588170", "side": "buy", "fill_seq": 1,
                "actual_status": "missed", "actual_shares": 0, "actual_fee": 0,
            })
            good_jsonl.write_text("\n".join([row0, row0, row1]) + "\n", encoding="utf-8")
            if ledger_suffix == ".jsonl":
                original = ledger.read_bytes()
                with patch.object(ed.os, "fsync", side_effect=OSError("disk full")), self.assertRaises(OSError):
                    ed.import_actual_records(ledger, good_jsonl)
                self.assertEqual(ledger.read_bytes(), original)
            res_ok = ed.import_actual_records(ledger, good_jsonl)
            self.assertTrue(res_ok["ok"])
            self.assertEqual(res_ok["inserted"], 2)
            self.assertEqual(res_ok["skipped_duplicate"], 1)
            self.assertEqual(len(ed.load_records(ledger)), 3)

    def test_weekly_report_demo_mode_and_cli_alias(self) -> None:
        out_dir_1 = self.root / "demo_subcmd"
        out_1 = self._run_cli("weekly-report", "--demo", "--out-dir", str(out_dir_1), "--format", "summary")
        summary_1 = json.loads(out_1)
        self.assertTrue(summary_1["ok"])
        self.assertEqual(summary_1["source_mode"], "demo_synthetic")
        self.assertTrue(summary_1["is_simulated"])
        self.assertTrue(summary_1["has_actual_records"])
        self.assertTrue(summary_1["has_executed_fills"])
        self.assertFalse(summary_1["has_live_fills"])
        self.assertEqual(summary_1["written"], {"json": "weekly_deviation.json", "markdown": "weekly_deviation.md"})

        wk_json = json.loads((out_dir_1 / "weekly_deviation.json").read_text(encoding="utf-8"))
        wk_md = (out_dir_1 / "weekly_deviation.md").read_text(encoding="utf-8")
        self.assertEqual(wk_json["source_mode"], "demo_synthetic")
        self.assertTrue(wk_json["is_simulated"])
        self.assertFalse(wk_json["has_live_fills"])
        self.assertTrue(wk_json["sanitized"])
        self.assertEqual(wk_json["week_range"]["weeks"], ["2027-W01", "2027-W02"])
        self.assertEqual(wk_json["summary"]["paper_reference_count"], 8)
        self.assertEqual(wk_json["summary"]["total_actual_records"], 7)
        self.assertEqual(wk_json["summary"]["unrecorded_count"], 1)
        self.assertEqual(wk_json["summary"]["missed_count"], 1)
        self.assertEqual(wk_json["summary"]["limit_breach_count"], 1)
        self.assertEqual(wk_json["summary"]["wrong_price_count"], 1)
        self.assertEqual(wk_json["summary"]["price_anomaly_count"], 1)
        self.assertEqual(len(wk_json["reconciliation"]), 8)
        self.assertIn("demo_synthetic", wk_md)
        self.assertIn("2027-W01", wk_md)
        self.assertIn("2027-W02", wk_md)
        self.assertTrue(ed.audit_sanitized_output(wk_json, wk_md)["ok"])

        # Top-level --weekly-report alias works identically
        out_dir_2 = self.root / "demo_alias"
        out_2 = self._run_cli("--weekly-report", "--demo", "--out-dir", str(out_dir_2), "--format", "summary")
        summary_2 = json.loads(out_2)
        self.assertEqual(summary_2["source_mode"], "demo_synthetic")
        self.assertTrue((out_dir_2 / "weekly_deviation.json").is_file())
        self.assertTrue((out_dir_2 / "weekly_deviation.md").is_file())

    def test_weekly_report_zero_live_fills_readonly_ledger_no_fabrication(self) -> None:
        pf_db = self.root / "pf_zero.sqlite"
        with closing(sqlite3.connect(pf_db)) as db:
            db.execute(
                """CREATE TABLE forward_settlements (
                    settle_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, fill_count INTEGER, fills_json TEXT
                )"""
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-20261228:2027-01-04:Q003_NAIVE_MA40_CAP:v3:588170",
                    "2027-01-04",
                    "Q003_NAIVE_MA40_CAP",
                    3,
                    "588170",
                    1,
                    json.dumps([{"side": "buy", "shares": 3000, "price": 1.250, "fee": 0.38}]),
                ),
            )
            db.commit()

        before_bytes = pf_db.read_bytes()
        out_dir = self.root / "zero_out"
        out = self._run_cli(
            "weekly-report",
            "--paper-ledger", str(pf_db),
            "--out-dir", str(out_dir),
            "--format", "summary",
        )
        res = json.loads(out)
        self.assertTrue(res["ok"])
        self.assertEqual(res["source_mode"], "readonly_ledger")
        self.assertFalse(res["has_live_fills"])
        self.assertEqual(res["status_banner"], "尚无实盘成交，待导入")

        wk_json = json.loads((out_dir / "weekly_deviation.json").read_text(encoding="utf-8"))
        wk_md = (out_dir / "weekly_deviation.md").read_text(encoding="utf-8")
        self.assertEqual(wk_json["summary"]["paper_reference_count"], 1)
        self.assertEqual(wk_json["summary"]["unrecorded_count"], 1)
        self.assertEqual(wk_json["summary"]["total_actual_records"], 0)
        self.assertIsNone(wk_json["summary"]["fill_rate"])
        self.assertIsNone(wk_json["summary"]["missed_order_rate"])
        self.assertIsNone(wk_json["summary"]["median_slippage_bps"])
        self.assertIn("尚无实盘成交，待导入", wk_md)
        self.assertIn("readonly_ledger", wk_md)
        self.assertTrue(ed.audit_sanitized_output(wk_json, wk_md)["ok"])

        # Strict ?mode=ro verification: source DB untouched, no WAL/SHM created
        self.assertEqual(pf_db.read_bytes(), before_bytes)
        self.assertFalse(Path(str(pf_db) + "-wal").exists())
        self.assertFalse(Path(str(pf_db) + "-shm").exists())

    def test_weekly_report_readonly_ledger_with_actuals_anomalies_and_sanitization(self) -> None:
        pf_db = self.root / "pf_multi.sqlite"
        with closing(sqlite3.connect(pf_db)) as db:
            db.execute(
                """CREATE TABLE forward_settlements (
                    settle_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, fill_count INTEGER, fills_json TEXT
                )"""
            )
            rows = [
                ("cmp-20261228:2027-01-04:Q003_NAIVE_MA40_CAP:v3:588170", "2027-01-04", "Q003_NAIVE_MA40_CAP", 3, "588170",
                 [{"side": "buy", "action": "open_buy", "shares": 3000, "price": 1.250, "fee": 0.38}]),
                ("cmp-20261228:2027-01-05:Q004_LEFT_D_BATCH:v2:512480", "2027-01-05", "Q004_LEFT_D_BATCH", 2, "512480",
                 [{"side": "buy", "action": "limit_buy", "shares": 2000, "price": 1.000, "limit_price": 1.000, "fee": 0.20}]),
                ("cmp-20261228:2027-01-06:Q004_LEFT_D_BATCH:v2:512480", "2027-01-06", "Q004_LEFT_D_BATCH", 2, "512480",
                 [{"side": "sell", "action": "limit_sell", "shares": 2000, "price": 1.050, "limit_price": 1.050, "fee": 0.21}]),
                ("cmp-20261228:2027-01-11:Q005_MOMENTUM_ROTATION:v1:515980", "2027-01-11", "Q005_MOMENTUM_ROTATION", 1, "515980",
                 [{"side": "buy", "action": "open_buy", "shares": 2500, "price": 1.200, "fee": 0.30}]),
                ("cmp-20261228:2027-01-12:Q003_NAIVE_MA40_CAP:v3:510300", "2027-01-12", "Q003_NAIVE_MA40_CAP", 3, "510300",
                 [{"side": "buy", "action": "open_buy", "shares": 1000, "price": 4.000, "fee": 0.40}]),
            ]
            for sk, td, sid, rv, cd, fills in rows:
                db.execute(
                    "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                    (sk, td, sid, rv, cd, len(fills), json.dumps(fills)),
                )
            db.commit()

        # CSV intentionally includes extra sensitive broker columns & sensitive notes
        actuals_csv = self.root / "broker_export.csv"
        actuals_csv.write_text(
            "account_no,client_name,total_equity,position_value,broker_token,"
            "trade_day,strategy_id,code,side,actual_status,actual_price,actual_shares,actual_fee,note\n"
            "8888777766,张三,5000000,3750,tok_secret_999,2027-01-04,Q003_NAIVE_MA40_CAP,588170,buy,filled,1.251,3000,0.40,资金账号:8888777766 姓名:张三 总资产500万 正常成交\n"
            "8888777766,张三,5000000,2006,tok_secret_999,2027-01-05,Q004_LEFT_D_BATCH,512480,buy,chased,1.003,2000,0.20,越限价追买 token=abc123xyz\n"
            "8888777766,张三,5000000,2088,tok_secret_999,2027-01-06,Q004_LEFT_D_BATCH,512480,sell,filled,1.044,2000,0.21,越限价且超50bps错价 持仓金额88000元\n"
            "8888777766,张三,5000000,0,tok_secret_999,2027-01-11,Q005_MOMENTUM_ROTATION,515980,buy,missed,,0,0,未盯盘漏单\n",
            encoding="utf-8-sig",
        )

        out_dir = self.root / "weekly_ro"
        out = self._run_cli(
            "weekly-report",
            "--paper-ledger", str(pf_db),
            "--actuals", str(actuals_csv),
            "--out-dir", str(out_dir),
            "--format", "summary",
        )
        res = json.loads(out)
        self.assertTrue(res["ok"])
        self.assertEqual(res["source_mode"], "readonly_ledger")
        self.assertTrue(res["has_live_fills"])

        wk_json = json.loads((out_dir / "weekly_deviation.json").read_text(encoding="utf-8"))
        wk_md = (out_dir / "weekly_deviation.md").read_text(encoding="utf-8")
        s = wk_json["summary"]
        self.assertEqual(s["paper_reference_count"], 5)
        self.assertEqual(s["matched_reference_count"], 4)
        self.assertEqual(s["unrecorded_count"], 1)
        self.assertEqual(s["missed_count"], 1)
        # 2027-01-05 limit_buy 1.003 > 1.000 (+30bps -> limit_breach)
        # 2027-01-06 limit_sell 1.044 < 1.050 (+57.14bps -> limit_breach + wrong_price)
        self.assertEqual(s["limit_breach_count"], 2)
        self.assertEqual(s["wrong_price_count"], 1)
        self.assertEqual(s["price_anomaly_count"], 2)
        self.assertEqual(sorted(wk_json["by_week"].keys()), ["2027-W01", "2027-W02"])
        self.assertEqual(sorted(wk_json["by_strategy"].keys()), ["Q003_NAIVE_MA40_CAP", "Q004_LEFT_D_BATCH", "Q005_MOMENTUM_ROTATION"])
        self.assertEqual(sorted(wk_json["by_code"].keys()), ["510300", "512480", "515980", "588170"])

        # Strict sanitization verification: zero leak of any sensitive token/amount/column
        combined = json.dumps(wk_json, ensure_ascii=False) + "\n" + wk_md
        for forbidden in (
            "8888777766", "张三", "5000000", "500万", "88000", "tok_secret_999", "abc123xyz",
            "account_no", "client_name", "total_equity", "position_value", "broker_token",
            "slippage_drag_rmb", "paper_price", "actual_shares",
        ):
            self.assertNotIn(forbidden, combined, f"Sanitization leak detected: {forbidden}")
        self.assertTrue(ed.audit_sanitized_output(wk_json, wk_md)["ok"])

    def test_weekly_report_bad_actuals_fails_closed(self) -> None:
        pf_db = self.root / "pf_bad.sqlite"
        with closing(sqlite3.connect(pf_db)) as db:
            db.execute(
                """CREATE TABLE forward_settlements (
                    settle_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, fill_count INTEGER, fills_json TEXT
                )"""
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-20261228:2027-01-04:Q003_NAIVE_MA40_CAP:v3:588170",
                    "2027-01-04",
                    "Q003_NAIVE_MA40_CAP",
                    3,
                    "588170",
                    1,
                    json.dumps([{"side": "buy", "shares": 3000, "price": 1.250, "fee": 0.38}]),
                ),
            )
            db.commit()

        bad_csv = self.root / "bad_actuals.csv"
        bad_csv.write_text(
            "trade_day,strategy_id,code,side,actual_status,actual_price,actual_shares,actual_fee\n"
            "2027-01-04,Q003_NAIVE_MA40_CAP,588170,buy,filled,1.251,3000.5,0.40\n",
            encoding="utf-8-sig",
        )
        out_dir = self.root / "bad_out"
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = ed.main(
                ["weekly-report", "--paper-ledger", str(pf_db), "--actuals", str(bad_csv), "--out-dir", str(out_dir)]
            )
        self.assertEqual(rc, 2)
        payload = json.loads(buf.getvalue())
        self.assertFalse(payload["ok"])
        self.assertFalse((out_dir / "weekly_deviation.json").exists())
        self.assertFalse((out_dir / "weekly_deviation.md").exists())

    def test_audit_sanitized_output_detects_leaks(self) -> None:
        clean = {"summary": {"median_slippage_bps": 10.0, "missed_order_rate": 0.0}}
        self.assertTrue(ed.audit_sanitized_output(clean, "# 脱敏周报\n- 滑点 +10.00 bps")["ok"])

        dirty_keys = {"summary": {"account_no": "x", "slippage_drag_rmb": 12.3, "actual_shares": 100}}
        res_k = ed.audit_sanitized_output(dirty_keys)
        self.assertFalse(res_k["ok"])
        self.assertTrue(any("forbidden_key:summary.account_no" in f for f in res_k["findings"]))
        self.assertTrue(any("forbidden_key:summary.slippage_drag_rmb" in f for f in res_k["findings"]))
        self.assertTrue(any("forbidden_key:summary.actual_shares" in f for f in res_k["findings"]))

        res_md = ed.audit_sanitized_output(
            clean,
            "资金账号: 8888123456 户名:张三 总资产 200万 token=xyz999 C:\\Users\\me\\a.csv",
        )
        self.assertFalse(res_md["ok"])
        self.assertTrue(any("pattern:markdown:account_phrase" in f for f in res_md["findings"]))
        self.assertTrue(any("pattern:markdown:person_name_phrase" in f for f in res_md["findings"]))
        self.assertTrue(any("pattern:markdown:wealth_or_holding_phrase" in f for f in res_md["findings"]))
        self.assertTrue(any("pattern:markdown:credential_kv" in f for f in res_md["findings"]))
        self.assertTrue(any("pattern:markdown:win_path" in f for f in res_md["findings"]))

    def _create_minimal_pf_sqlite(self, path: Path) -> bytes:
        with closing(sqlite3.connect(path)) as db:
            db.execute(
                """CREATE TABLE forward_settlements (
                    settle_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, fill_count INTEGER, fills_json TEXT
                )"""
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-20261228:2027-01-04:Q003_NAIVE_MA40_CAP:v3:588170",
                    "2027-01-04",
                    "Q003_NAIVE_MA40_CAP",
                    3,
                    "588170",
                    1,
                    json.dumps([{"side": "buy", "action": "open_buy", "shares": 3000, "price": 1.250, "fee": 0.38}]),
                ),
            )
            db.commit()
        return path.read_bytes()

    def test_e1_anti_overwrite_input_output_sidecars_case_symlink_and_dirs(self) -> None:
        from contextlib import redirect_stderr
        import os

        pf_db = self.root / "src_paper.sqlite"
        before_pf = self._create_minimal_pf_sqlite(pf_db)
        ledger = self.root / "blank_ledger.sqlite"

        def _run_expect_fail(argv: list[str]) -> tuple[int, str, str]:
            out_buf, err_buf = io.StringIO(), io.StringIO()
            with redirect_stdout(out_buf), redirect_stderr(err_buf):
                rc = ed.main(argv)
            self.assertNotEqual(rc, 0, f"Expected non-zero exit code for {argv}")
            return rc, out_buf.getvalue(), err_buf.getvalue()

        # 1) Exact same path as --paper-ledger (JSON or MD)
        _run_expect_fail(
            ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-json", str(pf_db), "--format", "summary"]
        )
        self.assertEqual(pf_db.read_bytes(), before_pf)
        _run_expect_fail(
            ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-md", str(pf_db), "--format", "summary"]
        )
        self.assertEqual(pf_db.read_bytes(), before_pf)

        # 2) Case-insensitive Windows alias & relative parent traversal alias
        if os.name == "nt":
            upper_alias = pf_db.parent / pf_db.name.upper()
            _run_expect_fail(
                ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-json", str(upper_alias), "--format", "summary"]
            )
            self.assertEqual(pf_db.read_bytes(), before_pf)
        sub_dir = self.root / "sub"
        sub_dir.mkdir()
        rel_alias = sub_dir / ".." / pf_db.name
        _run_expect_fail(
            ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-json", str(rel_alias), "--format", "summary"]
        )
        self.assertEqual(pf_db.read_bytes(), before_pf)

        # 3) SQLite sidecars (-wal / -shm / -journal) on --paper-ledger and --ledger
        for sfx in ("-wal", "-shm", "-journal"):
            sidecar_pf = Path(str(pf_db) + sfx)
            sidecar_pf.write_bytes(b"sidecar-sentinel-bytes")
            _run_expect_fail(
                ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-json", str(sidecar_pf), "--format", "summary"]
            )
            self.assertEqual(sidecar_pf.read_bytes(), b"sidecar-sentinel-bytes")
            sidecar_pf.unlink()

            sidecar_led = Path(str(ledger) + sfx)
            _run_expect_fail(
                ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-md", str(sidecar_led), "--format", "summary"]
            )
            self.assertFalse(sidecar_led.exists())

        # 4) Implicit default output (--out-dir/weekly_deviation.json) colliding with --actuals input
        collision_dir = self.root / "implicit_col"
        collision_dir.mkdir()
        actuals_named_weekly = collision_dir / "weekly_deviation.json"
        actuals_payload = json.dumps(
            [{"trade_day": "2027-01-04", "strategy_id": "Q003_NAIVE_MA40_CAP", "code": "588170", "side": "buy",
              "actual_status": "filled", "actual_price": 1.251, "actual_shares": 3000, "actual_fee": 0.40}]
        )
        actuals_named_weekly.write_text(actuals_payload, encoding="utf-8")
        _run_expect_fail(
            ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db),
             "--actuals", str(actuals_named_weekly), "--out-dir", str(collision_dir), "--format", "summary"]
        )
        self.assertEqual(actuals_named_weekly.read_text(encoding="utf-8"), actuals_payload)
        self.assertFalse((collision_dir / "weekly_deviation.md").exists())

        # 5) JSON & Markdown colliding with each other (explicit vs explicit, and explicit vs implicit --out-dir)
        same_target = self.root / "same_out.txt"
        _run_expect_fail(
            ["weekly-report", "--demo", "--out-json", str(same_target), "--out-md", str(same_target), "--format", "summary"]
        )
        self.assertFalse(same_target.exists())

        mix_dir = self.root / "mix_dir"
        mix_dir.mkdir()
        _run_expect_fail(
            ["weekly-report", "--demo", "--out-dir", str(mix_dir),
             "--out-json", str(mix_dir / "weekly_deviation.md"), "--format", "summary"]
        )
        self.assertFalse((mix_dir / "weekly_deviation.md").exists())
        self.assertFalse((mix_dir / "weekly_deviation.json").exists())

        # 6) Target pointing to existing directory, or --out-dir pointing to existing file
        target_dir = self.root / "a_dir"
        target_dir.mkdir()
        _run_expect_fail(["weekly-report", "--demo", "--out-json", str(target_dir), "--format", "summary"])
        existing_file = self.root / "regular_file.txt"
        existing_file.write_text("keep-me", encoding="utf-8")
        _run_expect_fail(["weekly-report", "--demo", "--out-dir", str(existing_file), "--format", "summary"])
        self.assertEqual(existing_file.read_text(encoding="utf-8"), "keep-me")

        # 7) Protected repo paths (personal dir & core SQLite DBs) rejected before any write
        with self.assertRaises(ValueError):
            ed.validate_output_paths(output_paths={"json": ed.ROOT / "data/paper_forward.sqlite"})
        with self.assertRaises(ValueError):
            ed.validate_output_paths(output_paths={"json": ed.ROOT / "data/personal/leaked.json"})
        with self.assertRaises(ValueError):
            ed.validate_output_paths(output_paths={"json": ed.DEFAULT_LEDGER_PATH})

        # 8) Unrelated existing SQLite DB file rejected as report target
        other_db = self.root / "other_unrelated.bin"
        other_bytes = self._create_minimal_pf_sqlite(other_db)
        _run_expect_fail(["weekly-report", "--demo", "--out-json", str(other_db), "--format", "summary"])
        self.assertEqual(other_db.read_bytes(), other_bytes)

        # 9) Symlink alias pointing to source SQLite DB (if symlink creation allowed on platform)
        link_path = self.root / "link_to_pf.json"
        try:
            link_path.symlink_to(pf_db)
        except OSError:
            link_path = None  # Windows without symlink privilege; verify via resolve patch below
        if link_path is not None:
            _run_expect_fail(
                ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-json", str(link_path), "--format", "summary"]
            )
            self.assertEqual(pf_db.read_bytes(), before_pf)
        else:
            fake_link = self.root / "virtual_link.json"
            orig_resolve = Path.resolve
            def _patched_resolve(self_path: Path, strict: bool = False) -> Path:
                if self_path.name == "virtual_link.json":
                    return orig_resolve(pf_db, strict=False)
                return orig_resolve(self_path, strict=strict)
            with patch.object(Path, "resolve", _patched_resolve):
                _run_expect_fail(
                    ["--ledger", str(ledger), "weekly-report", "--paper-ledger", str(pf_db), "--out-json", str(fake_link), "--format", "summary"]
                )
            self.assertEqual(pf_db.read_bytes(), before_pf)

        # 10) import-paper / import-actuals / report self-overwrite protection
        _run_expect_fail(["--ledger", str(pf_db), "import-paper", "--source", str(pf_db)])
        self.assertEqual(pf_db.read_bytes(), before_pf)
        _run_expect_fail(["--ledger", str(pf_db), "report", "--out", str(pf_db)])
        self.assertEqual(pf_db.read_bytes(), before_pf)

    def test_e2_strict_protocol_whitelist_and_zero_echo_in_errors_and_outputs(self) -> None:
        from contextlib import redirect_stderr
        from dataclasses import replace

        _, demo_orders = ed.build_demo_weekly_dataset()
        base_rec = demo_orders[0]

        # 1) Invalid strategy_id values (free text, Chinese, sensitive tags, lowercase, too short, 8+ digits)
        bad_strategies = [
            ("Q003-测试姓名", "测试姓名"),
            ("Q003_ACCOUNT_99887766", "99887766"),
            ("Q003_TOKEN_SECRET1", "SECRET1"),
            ("Q003 资金账户", "资金账户"),
            ("q003_lowercase", "q003_lowercase"),
            ("UNKNOWN", "UNKNOWN"),
            ("A", ""),
        ]
        for bad_sid, decoy in bad_strategies:
            with self.assertRaises(ValueError) as cm:
                replace(base_rec, strategy_id=bad_sid).normalized()
            if decoy:
                self.assertNotIn(decoy, str(cm.exception))

        # 2) Invalid paper_action values (free text / non-enum) & zero echo
        bad_actions = [
            ("open_buy 资金账户：DEMOXYZ", "DEMOXYZ"),
            ("追买开盘", "追买开盘"),
            ("custom_free_text", "custom_free_text"),
        ]
        for bad_act, decoy in bad_actions:
            with self.assertRaises(ValueError) as cm:
                replace(base_rec, paper_action=bad_act).normalized()
            self.assertNotIn(decoy, str(cm.exception))

        # Valid extended protocol actions are accepted
        for valid_act, side in (
            ("buy", "buy"), ("sell", "sell"), ("open_buy", "buy"), ("close_sell", "sell"),
            ("add", "buy"), ("reduce", "sell"), ("hold", "buy"), ("limit_buy", "buy"), ("limit_sell", "sell"),
        ):
            ok_rec = replace(base_rec, side=side, paper_action=valid_act).normalized()
            self.assertEqual(ok_rec.paper_action, valid_act)

        # 3) code strictly 6 digits & zero echo
        for bad_code in ("58817", "5881700", "58817A", "588170DEMOXYZ"):
            with self.assertRaises(ValueError) as cm:
                replace(base_rec, code=bad_code).normalized()
            self.assertNotIn(bad_code, str(cm.exception))

        # 4) actual_status & source_mode strict enums & zero echo
        with self.assertRaises(ValueError) as cm:
            replace(base_rec, actual_status="filled_DEMOXYZ").normalized()
        self.assertNotIn("DEMOXYZ", str(cm.exception))

        with self.assertRaises(ValueError) as cm:
            ed.build_weekly_deviation_report([base_rec], source_mode="readonly_DEMOXYZ")
        self.assertNotIn("DEMOXYZ", str(cm.exception))

        # 5) Direct tainted dict into audit_sanitized_output / render_weekly_markdown / export_weekly_report
        tainted_doc = ed.build_weekly_deviation_report([base_rec], source_mode="demo_synthetic")
        tainted_doc["reconciliation"][0]["strategy_id"] = "Q003-测试姓名"
        tainted_doc["reconciliation"][0]["paper_action"] = "open_buy 资金账户：DEMOXYZ"
        audit_res = ed.audit_sanitized_output(tainted_doc)
        self.assertFalse(audit_res["ok"])
        joined_findings = " ".join(audit_res["findings"])
        self.assertNotIn("测试姓名", joined_findings)
        self.assertNotIn("DEMOXYZ", joined_findings)
        with self.assertRaises(RuntimeError) as cm:
            ed.export_weekly_report(tainted_doc, out_dir=self.root / "tainted_out")
        self.assertNotIn("测试姓名", str(cm.exception))
        self.assertNotIn("DEMOXYZ", str(cm.exception))
        self.assertFalse((self.root / "tainted_out" / "weekly_deviation.json").exists())

        # 6) CLI error & stdout/stderr never echo forbidden free text
        bad_csv = self.root / "free_text_actuals.csv"
        bad_csv.write_text(
            "trade_day,strategy_id,code,side,paper_action,paper_price,paper_shares,actual_status,actual_price,actual_shares,actual_fee\n"
            "2027-01-04,Q003-测试姓名,588170,buy,open_buy 资金账户：DEMOXYZ,1.250,3000,filled,1.251,3000,0.40\n",
            encoding="utf-8-sig",
        )
        out_dir = self.root / "cli_reject_out"
        out_buf, err_buf = io.StringIO(), io.StringIO()
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = ed.main(["weekly-report", "--actuals", str(bad_csv), "--out-dir", str(out_dir), "--format", "summary"])
        self.assertNotEqual(rc, 0)
        combined_cli = out_buf.getvalue() + "\n" + err_buf.getvalue()
        self.assertNotIn("测试姓名", combined_cli)
        self.assertNotIn("DEMOXYZ", combined_cli)
        self.assertFalse((out_dir / "weekly_deviation.json").exists())

        # Invalid CLI flag values never echo in stderr either
        out_buf2, err_buf2 = io.StringIO(), io.StringIO()
        with redirect_stdout(out_buf2), redirect_stderr(err_buf2):
            try:
                rc2 = ed.main(["weekly-report", "--demo", "--strategy-id", "Q003-测试姓名"])
            except SystemExit as exc:
                rc2 = int(exc.code or 2)
        self.assertNotEqual(rc2, 0)
        self.assertNotIn("测试姓名", out_buf2.getvalue() + err_buf2.getvalue())

        out_buf3, err_buf3 = io.StringIO(), io.StringIO()
        with redirect_stdout(out_buf3), redirect_stderr(err_buf3):
            try:
                rc3 = ed.main(["weekly-report", "--demo", "--source-mode", "FAKE_DEMOXYZ"])
            except SystemExit as exc:
                rc3 = int(exc.code or 2)
        self.assertNotEqual(rc3, 0)
        self.assertNotIn("DEMOXYZ", out_buf3.getvalue() + err_buf3.getvalue())

    def test_e_sup1_distinguish_simulated_recorded_and_live_fills_and_reject_demo_impersonation(self) -> None:
        from contextlib import redirect_stderr

        demo_refs, demo_recs = ed.build_demo_weekly_dataset()

        # 1) Missed-only under readonly_ledger -> has_actual_records=True, has_executed_fills=False, has_live_fills=False
        missed_real = ed.ExecutionRecord(
            trade_day="2027-01-08",
            batch_id="cmp-20261228",
            strategy_id="Q003_NAIVE_MA40_CAP",
            code="510300",
            side="buy",
            paper_action="open_buy",
            paper_price=4.000,
            paper_shares=1000,
            actual_status="missed",
            actual_price=None,
            actual_shares=0,
            actual_fee=0.0,
        ).normalized()
        doc_missed_ro = ed.build_weekly_deviation_report([missed_real], source_mode="readonly_ledger")
        self.assertFalse(doc_missed_ro["is_simulated"])
        self.assertTrue(doc_missed_ro["has_actual_records"])
        self.assertFalse(doc_missed_ro["has_executed_fills"])
        self.assertFalse(doc_missed_ro["has_live_fills"])
        self.assertEqual(doc_missed_ro["summary"]["executed_count"], 0)
        self.assertIn("尚无已成交记录", doc_missed_ro["status_banner"])
        md_missed_ro = ed.render_weekly_markdown(doc_missed_ro)
        self.assertIn("尚无实盘已成交记录", md_missed_ro)
        self.assertNotIn("已对账实盘记录", md_missed_ro)

        # 2) Skipped-only under readonly_ledger -> skipped_by_user_rate computed, has_live_fills=False
        skipped_real = ed.ExecutionRecord(
            trade_day="2027-01-09",
            batch_id="cmp-20261228",
            strategy_id="Q003_NAIVE_MA40_CAP",
            code="510300",
            side="buy",
            paper_action="open_buy",
            paper_price=4.000,
            paper_shares=1000,
            actual_status="skipped_by_user",
            actual_price=None,
            actual_shares=0,
            actual_fee=0.0,
        ).normalized()
        doc_skip_ro = ed.build_weekly_deviation_report([skipped_real], source_mode="readonly_ledger")
        self.assertFalse(doc_skip_ro["has_live_fills"])
        self.assertTrue(doc_skip_ro["has_actual_records"])
        self.assertEqual(doc_skip_ro["summary"]["skipped_by_user_rate"], 1.0)

        # 3) Demo data attempting to impersonate readonly_ledger MUST be rejected (Python API & CLI)
        with self.assertRaises(ValueError):
            ed.build_weekly_deviation_report(demo_recs, paper_references=demo_refs, source_mode="readonly_ledger")
        with self.assertRaises(ValueError):
            ed.build_weekly_deviation_report(demo_recs, source_mode="readonly_ledger")

        out_dir = self.root / "impersonate_out"
        out_buf, err_buf = io.StringIO(), io.StringIO()
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = ed.main(
                ["weekly-report", "--demo", "--source-mode", "readonly_ledger", "--out-dir", str(out_dir), "--format", "summary"]
            )
        self.assertNotEqual(rc, 0)
        self.assertFalse((out_dir / "weekly_deviation.json").exists())

    def test_e_sup2_limit_price_separation_missing_limit_and_decimal_50bps_boundary(self) -> None:
        # 1) Buy limit 1.000, paper fill 0.996, actual fill 0.998 -> positive slippage, NOT limit_breach
        rec_buy_ok = ed.ExecutionRecord(
            trade_day="2027-01-05",
            strategy_id="Q004_LEFT_D_BATCH",
            code="512480",
            side="buy",
            paper_action="limit_buy",
            paper_price=0.996,
            paper_shares=2000,
            actual_status="filled",
            actual_price=0.998,
            actual_shares=2000,
            actual_fee=0.20,
            limit_price=1.000,
        ).normalized()
        self.assertEqual(rec_buy_ok.paper_fill_price, 0.996)
        m_buy_ok = ed.compute_metrics([rec_buy_ok])
        row_buy_ok = m_buy_ok["records"][0]
        self.assertGreater(row_buy_ok["slippage_bps"], 0.0)
        self.assertFalse(row_buy_ok["is_limit_breach"])
        self.assertEqual(m_buy_ok["summary"]["limit_breach_count"], 0)

        # Actual above limit (1.001 > 1.000) IS a limit_breach
        rec_buy_breach = ed.ExecutionRecord(
            trade_day="2027-01-06",
            strategy_id="Q004_LEFT_D_BATCH",
            code="512480",
            side="buy",
            paper_action="limit_buy",
            paper_price=0.996,
            paper_shares=2000,
            actual_status="chased",
            actual_price=1.001,
            actual_shares=2000,
            actual_fee=0.20,
            limit_price=1.000,
        ).normalized()
        m_buy_breach = ed.compute_metrics([rec_buy_breach])
        self.assertTrue(m_buy_breach["records"][0]["is_limit_breach"])
        self.assertEqual(m_buy_breach["summary"]["limit_breach_count"], 1)

        # 2) Sell limit 1.000, paper fill 1.004, actual fill 1.002 -> positive slippage, NOT limit_breach
        rec_sell_ok = ed.ExecutionRecord(
            trade_day="2027-01-07",
            strategy_id="Q004_LEFT_D_BATCH",
            code="512480",
            side="sell",
            paper_action="limit_sell",
            paper_price=1.004,
            paper_shares=2000,
            actual_status="filled",
            actual_price=1.002,
            actual_shares=2000,
            actual_fee=0.20,
            limit_price=1.000,
        ).normalized()
        m_sell_ok = ed.compute_metrics([rec_sell_ok])
        self.assertGreater(m_sell_ok["records"][0]["slippage_bps"], 0.0)
        self.assertFalse(m_sell_ok["records"][0]["is_limit_breach"])

        # 3) Missing limit_price (None) MUST NEVER infer limit_breach even when actual worse than paper_price
        rec_no_limit_buy = ed.ExecutionRecord(
            trade_day="2027-01-08",
            strategy_id="Q004_LEFT_D_BATCH",
            code="512480",
            side="buy",
            paper_action="limit_buy",
            paper_price=0.996,
            paper_shares=2000,
            actual_status="filled",
            actual_price=1.002,
            actual_shares=2000,
            actual_fee=0.20,
            limit_price=None,
        ).normalized()
        rec_no_limit_sell = ed.ExecutionRecord(
            trade_day="2027-01-09",
            strategy_id="Q004_LEFT_D_BATCH",
            code="512480",
            side="sell",
            paper_action="limit_sell",
            paper_price=1.004,
            paper_shares=2000,
            actual_status="filled",
            actual_price=0.998,
            actual_shares=2000,
            actual_fee=0.20,
            limit_price=None,
        ).normalized()
        m_no_lim = ed.compute_metrics([rec_no_limit_buy, rec_no_limit_sell])
        self.assertEqual(m_no_lim["summary"]["limit_breach_count"], 0)
        self.assertTrue(all(not r["is_limit_breach"] for r in m_no_lim["records"]))

        # 4) SQLite forward_settlements paired with forward_plans inherits limit_price cleanly
        pf_db = self.root / "pf_plan_limit.sqlite"
        with closing(sqlite3.connect(pf_db)) as db:
            db.execute(
                """CREATE TABLE forward_plans (
                    plan_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, signal_close REAL, orders_json TEXT
                )"""
            )
            db.execute(
                """CREATE TABLE forward_settlements (
                    settle_key TEXT PRIMARY KEY, target_day TEXT, strategy_id TEXT,
                    rule_version INTEGER, code TEXT, fill_count INTEGER, fills_json TEXT
                )"""
            )
            db.execute(
                "INSERT INTO forward_plans VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-20261228:2027-01-05:Q004_LEFT_D_BATCH:v2:512480",
                    "2027-01-05", "Q004_LEFT_D_BATCH", 2, "512480", 1.020,
                    json.dumps([{"action": "limit_buy", "price": 1.000, "budget_yuan": 2000.0, "reason": "低吸常规档"}]),
                ),
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES (?,?,?,?,?,?,?)",
                (
                    "cmp-20261228:2027-01-05:Q004_LEFT_D_BATCH:v2:512480",
                    "2027-01-05", "Q004_LEFT_D_BATCH", 2, "512480", 1,
                    json.dumps([{"side": "buy", "shares": 2000, "price": 0.996, "fee": 0.20, "note": "低吸常规档"}]),
                ),
            )
            db.commit()
        parsed_refs = ed.parse_paper_orders_from_source(pf_db, source_kind="sqlite_settlements")
        self.assertEqual(len(parsed_refs), 1)
        self.assertEqual(parsed_refs[0].paper_fill_price, 0.996)
        self.assertEqual(parsed_refs[0].limit_price, 1.000)

        # 5) Exact Decimal 50 bps buy/sell boundary (eliminates binary float 49.999999999998934 bug!)
        exact_50_cases = [
            ("buy", 1.000, 1.005, True),
            ("buy", 1.000, 0.995, True),
            ("buy", 1.000, 1.0049, False),
            ("sell", 1.000, 0.995, True),
            ("sell", 1.000, 1.005, True),
            ("sell", 1.000, 0.9951, False),
            ("buy", 1.200, 1.206, True),
            ("sell", 1.200, 1.194, True),
            ("buy", 1.200, 1.2059, False),
            ("sell", 1.200, 1.1941, False),
            ("buy", 3.000, 3.015, True),
            ("sell", 3.000, 2.985, True),
        ]
        for idx, (side, p_px, a_px, expected_wrong) in enumerate(exact_50_cases, start=1):
            rec = ed.ExecutionRecord(
                trade_day=f"2027-01-{idx:02d}",
                strategy_id="Q003_NAIVE_MA40_CAP",
                code="588170",
                side=side,
                paper_action="open_buy" if side == "buy" else "open_sell",
                paper_price=p_px,
                paper_shares=1000,
                actual_status="filled",
                actual_price=a_px,
                actual_shares=1000,
                actual_fee=0.10,
            ).normalized()
            m = ed.compute_metrics([rec])
            self.assertEqual(
                m["records"][0]["is_wrong_price"],
                expected_wrong,
                f"Exact 50 bps boundary failed for side={side} paper={p_px} actual={a_px}",
            )

    def test_e_sup3_duplicate_record_id_rejected_never_silently_overwrites(self) -> None:
        r1 = ed.ExecutionRecord(
            trade_day="2027-01-04",
            batch_id="cmp-20261228",
            strategy_id="Q003_NAIVE_MA40_CAP",
            code="588170",
            side="buy",
            paper_action="open_buy",
            paper_price=1.250,
            paper_shares=3000,
            actual_status="filled",
            actual_price=1.251,
            actual_shares=3000,
            actual_fee=0.40,
            record_id="ed-dup-0001",
        ).normalized()
        r2 = ed.ExecutionRecord(
            trade_day="2027-01-05",
            batch_id="cmp-20261228",
            strategy_id="Q003_NAIVE_MA40_CAP",
            code="588170",
            side="sell",
            paper_action="open_sell",
            paper_price=1.280,
            paper_shares=3000,
            actual_status="filled",
            actual_price=1.275,
            actual_shares=3000,
            actual_fee=0.40,
            record_id="ed-dup-0001",
        ).normalized()
        with self.assertRaises(ValueError):
            ed.compute_metrics([r1, r2])
        with self.assertRaises(ValueError):
            ed.build_weekly_deviation_report([r1, r2], source_mode="readonly_ledger")

    def _forward_like_db(self, path: Path, *, note: str = "readonly_local_fixture") -> Path:
        fills = json.dumps([{"side": "buy", "shares": 100, "paper_fill_price": 1.25, "action": "open_buy"}])
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("CREATE TABLE forward_runs(run_id TEXT, note TEXT)")
            db.execute("INSERT INTO forward_runs VALUES('r1', ?)", (note,))
            db.execute("CREATE TABLE forward_batches(batch_id TEXT, rules_json TEXT)")
            db.execute("INSERT INTO forward_batches VALUES('pf-test', '[]')")
            db.execute(
                "CREATE TABLE forward_settlements(settle_key TEXT, target_day TEXT, strategy_id TEXT,"
                " code TEXT, fill_count INTEGER, fills_json TEXT)"
            )
            db.execute(
                "INSERT INTO forward_settlements VALUES('pf-test:2026-12-28:Q003_NAIVE_MA40_CAP:v3:588170',"
                " '2026-12-28', 'Q003_NAIVE_MA40_CAP', '588170', 1, ?)",
                (fills,),
            )
        return path

    def test_forward_ledger_is_never_used_or_written_as_deviation_ledger(self) -> None:
        fwd = self._forward_like_db(self.root / "forward.sqlite")
        before = fwd.read_bytes()
        rec = ed.ExecutionRecord(
            trade_day="2026-12-28", strategy_id="Q003_NAIVE_MA40_CAP", code="588170", side="buy",
            paper_action="open_buy", paper_price=1.25, paper_shares=100, actual_status="missed",
            actual_price=None, actual_shares=0,
        )
        with self.assertRaises(ValueError):
            ed.append_record(fwd, rec)
        src = self._forward_like_db(self.root / "src.sqlite")
        with self.assertRaises(ValueError):
            ed.import_paper_orders(fwd, src)
        with self.assertRaises(ValueError):
            ed.load_records(fwd)
        self.assertEqual(fwd.read_bytes(), before)
        for tag in ("-wal", "-shm", "-journal"):
            self.assertFalse(Path(str(fwd) + tag).exists())
        junk = self.root / "junk.sqlite"
        junk.write_bytes(b"not a database but has content")
        with self.assertRaises(ValueError):
            ed.append_record(junk, rec)
        self.assertEqual(junk.read_bytes(), b"not a database but has content")
        # A fresh path and an existing deviation ledger remain writable
        ed.append_record(self.root / "fresh.sqlite", rec)
        from dataclasses import replace
        ed.append_record(self.root / "fresh.sqlite", replace(rec, record_id="ed-r7-second", paper_shares=200))

    def test_simulated_source_is_verified_from_input_not_declared_mode(self) -> None:
        sim = self._forward_like_db(self.root / "sim.sqlite", note="SIMULATED_ACCEPTANCE|合成台账")
        refs = ed.parse_paper_orders_from_source(sim)
        self.assertTrue(refs)
        self.assertTrue(all(r.source_kind == "demo_synthetic" for r in refs))
        with self.assertRaises(ValueError):
            ed.build_weekly_deviation_report([], paper_references=refs, source_mode="readonly_ledger")
        real = self._forward_like_db(self.root / "real.sqlite")
        real_refs = ed.parse_paper_orders_from_source(real)
        self.assertTrue(all(r.source_kind == "sqlite_settlements" for r in real_refs))
        doc = ed.build_weekly_deviation_report([], paper_references=real_refs, source_mode="readonly_ledger")
        self.assertFalse(doc["is_simulated"])
        flagged = self.root / "flagged.json"
        flagged.write_text(json.dumps({"simulated": True, "orders": [{
            "trade_day": "2027-01-04", "strategy_id": "Q003_NAIVE_MA40_CAP", "code": "588170",
            "side": "buy", "action": "open_buy", "price": 1.25, "shares": 100}]}), encoding="utf-8")
        flagged_refs = ed.parse_paper_orders_from_source(flagged)
        self.assertTrue(flagged_refs and all(r.source_kind == "demo_synthetic" for r in flagged_refs))

    def test_errors_and_output_names_never_echo_content(self) -> None:
        secret_name = "张三账户123456789.json"
        out_json = self.root / secret_name
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = ed.main(["--ledger", str(self.root / "blank.sqlite"), "weekly-report", "--demo",
                          "--out-json", str(out_json), "--format", "summary"])
        self.assertEqual(rc, 0)
        self.assertNotIn("张三", buf.getvalue())
        self.assertNotIn("123456789", buf.getvalue())
        self.assertEqual(json.loads(buf.getvalue())["written"], {"json": "weekly_deviation.json"})
        self.assertEqual([p.name for p in self.root.glob(".*.tmp")], [])
        fwd = self._forward_like_db(self.root / "账户987654321.sqlite")
        err = io.StringIO()
        with patch("sys.stderr", err):
            rc = ed.main(["--ledger", str(fwd), "weekly-report", "--format", "summary"])
        self.assertEqual(rc, 2)
        self.assertNotIn("987654321", err.getvalue())
        self.assertNotIn("账户", err.getvalue())


if __name__ == "__main__":
    unittest.main()
