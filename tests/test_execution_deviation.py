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


if __name__ == "__main__":
    unittest.main()
