"""Offline unit tests for tools/q007_fund_evidence.py (zero network calls)."""
from __future__ import annotations

import json
import math
import tempfile
import unittest
from pathlib import Path

from tools import q007_fund_evidence as fe


class _FakeFailClient:
    """Offline mock client that simulates network failures to verify fail-closed public logging."""

    def get_bytes(self, url: str, *, params=None, referer=None) -> bytes:
        raise TimeoutError(f"simulated timeout for {url}")

    def get_json(self, url: str, *, params=None, referer=None):
        raise TimeoutError(f"simulated timeout for {url}")


class Q007FundEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_01_dividend_unit_normalization_and_rejections(self):
        cps10, raw10, basis10 = fe.normalize_cash_dividend("1.2300", "per_10_shares")
        self.assertAlmostEqual(cps10, 0.123, places=8)
        self.assertAlmostEqual(raw10, 1.23, places=8)
        self.assertEqual(basis10, "per_10_shares")

        cps1, raw1, basis1 = fe.normalize_cash_dividend("0.123", "per_share")
        self.assertAlmostEqual(cps1, 0.123, places=8)
        self.assertEqual(basis1, "per_share")

        with self.assertRaises(ValueError):
            fe.normalize_cash_dividend("-0.10", "per_10_shares")
        with self.assertRaises(ValueError):
            fe.normalize_cash_dividend("0", "per_share")
        with self.assertRaises(ValueError):
            fe.normalize_cash_dividend("1.0", "per_lot")

    def test_sse_split_ex_day_is_explicit_not_result_publication(self):
        text = ("份额拆分权益登记日：2026 年 7 月 3 日\n份额拆分除权日：2026 年 7 月 6 日"
                "登记份额将按 1：3 的拆分比例进行拆分")
        parsed = fe.parse_split_announcement_text(text)
        self.assertEqual((parsed["record_day"], parsed["ex_day"], parsed["split_ratio"]),
                         ("2026-07-03", "2026-07-06", 3.0))
        result = fe.parse_split_announcement_text(
            "拆分结果公告 公告送出日期：2026年7月6日 份额拆分权益登记日：2026年7月3日 拆分比例为1:3")
        self.assertIsNone(result["ex_day"])

    def test_sse_pdf_requires_matching_code_and_official_path(self):
        row = {"SECURITY_CODE": "588170", "URL": "/disclosure/fund/announcement/c/new/2026-06-30/588170_20260630_8IKG.pdf"}
        self.assertEqual(fe._sse_pdf_url("588170", row), "https://www.sse.com.cn" + row["URL"])
        for invalid in (dict(row, SECURITY_CODE="512480"), dict(row, URL=row["URL"].replace("588170","512480")),
                        dict(row, URL="https://example.com/588170_20260630.pdf")):
            with self.assertRaises(ValueError):
                fe._sse_pdf_url("588170", invalid)

    def test_exchange_dividend_never_uses_earlier_otc_payment(self):
        row = fe.parse_dividend_announcement_text(
            "权益登记日 2026年12月22日（场外）2026年12月21日（场内）"
            "除息日 2026年12月22日 现金红利发放日 2026年12月23日（场外）2026年12月25日（场内）"
            "每10份派发现金红利20.381元")
        self.assertEqual(row["record_day"], "2026-12-21")
        self.assertEqual(row["pay_day"], "2026-12-25")
        otc = dict(row, record_day="2026-12-22", pay_day="2026-12-23")
        self.assertTrue(fe._matches_fhsp([row], [otc], "dividend"))
        self.assertFalse(fe._matches_fhsp([row], [dict(otc, cash_per_share=20.381)], "dividend"))
        self.assertIsNone(fe.parse_dividend_announcement_text("现金红利发放日 2026年12月23日（场外）")["pay_day"])

    def test_sse_missing_or_repeated_pages_are_incomplete(self):
        class Client:
            def get_json(self, *args, **kwargs):
                return {"pageHelp": {"total": 2}, "result": [{"URL": "x", "SECURITY_CODE": "512890"}]}, b"{}"
        for size in (1, 10):
            self.assertFalse(fe._fetch_sse_announcements(Client(), code="512890", page_size=size)[2])

    def test_02_split_ratio_direction_new_over_old(self):
        self.assertEqual(fe.normalize_split_ratio("1:3")[0], 3.0)
        self.assertEqual(fe.normalize_split_ratio("1拆2")[0], 2.0)
        self.assertEqual(fe.normalize_split_ratio("每1份拆分为3份")[0], 3.0)
        self.assertAlmostEqual(fe.normalize_split_ratio("3:1")[0], 1.0 / 3.0, places=6)
        self.assertAlmostEqual(fe.normalize_split_ratio("3合1")[0], 1.0 / 3.0, places=6)
        self.assertAlmostEqual(fe.normalize_split_ratio("1:0.3709")[0], 0.3709, places=6)
        for bad in (0, -2.0, "0:3", "1:0", "invalid", True):
            with self.assertRaises(ValueError):
                fe.normalize_split_ratio(bad)

    def test_03_split_then_dividend_receivable_cash_and_equity_conservation(self):
        # Hand-calculated proof:
        # Initial: 1000 shares @ 3.60 = 3600.00 + 400.00 available cash = 4000.00 total equity
        # 2026-07-06: 1:3 split => 3000 shares @ 1.20 = 3600.00; equity = 4000.00
        # 2026-07-08: ex-dividend 0.20/share (pay_day 2026-07-10) on POST-SPLIT 3000 shares:
        #   shares = 3000 @ 1.00 = 3000.00, receivable_cash = 600.00, available_cash = 400.00 => equity = 4000.00
        #   Attempting to buy 800.00 on 2026-07-08 MUST be blocked (available_cash = 400.00 < 800.00)
        # 2026-07-10: pay_day => available_cash = 1000.00, receivable_cash = 0.00 => buy 800.00 succeeds!
        sim = fe.simulate_corporate_action_ledger(
            initial_shares=1000,
            initial_price=3.60,
            initial_available_cash=400.0,
            days=("2026-07-03", "2026-07-06", "2026-07-08", "2026-07-09", "2026-07-10"),
            actions=[
                {"action_type": "split", "ex_day": "2026-07-06", "split_ratio": 3.0},
                {"action_type": "dividend", "ex_day": "2026-07-08", "pay_day": "2026-07-10", "cash_per_share": 0.20},
            ],
            attempted_buys={"2026-07-08": 800.0, "2026-07-10": 800.0},
        )
        self.assertEqual(sim["initial_equity"], 4000.0)
        self.assertEqual(sim["final_equity"], 4000.0)
        self.assertEqual(sim["max_abs_equity_drift"], 0.0)

        by_day = {r["day"]: r for r in sim["daily"]}
        self.assertEqual(by_day["2026-07-06"]["shares"], 3000.0)
        self.assertEqual(by_day["2026-07-06"]["ref_price"], 1.2)
        self.assertEqual(by_day["2026-07-08"]["available_cash"], 400.0)
        self.assertEqual(by_day["2026-07-08"]["receivable_cash"], 600.0)
        self.assertEqual(by_day["2026-07-09"]["receivable_cash"], 600.0)
        self.assertEqual(by_day["2026-07-10"]["receivable_cash"], 0.0)
        self.assertEqual(by_day["2026-07-10"]["available_cash"], 200.0)
        self.assertEqual(by_day["2026-07-10"]["shares"], 3800.0)

        buy_by_day = {r["day"]: r for r in sim["buy_results"]}
        self.assertFalse(buy_by_day["2026-07-08"]["executed"])
        self.assertEqual(buy_by_day["2026-07-08"]["reason"], "blocked_receivable_cash_not_available")
        self.assertTrue(buy_by_day["2026-07-10"]["executed"])

    def test_04_same_day_split_then_dividend_order_and_double_counting_guard(self):
        # Same-day split (1:2) THEN dividend (0.10/share post-split):
        # 1000 @ 4.00 -> 2000 @ 2.00 -> ex-div 0.10 -> 2000 @ 1.90 + 200 receivable = 4000.00
        sim = fe.simulate_corporate_action_ledger(
            initial_shares=1000,
            initial_price=4.00,
            initial_available_cash=0.0,
            days=("2026-08-03",),
            actions=[
                {"action_type": "dividend", "ex_day": "2026-08-03", "pay_day": "2026-08-05", "cash_per_share": 0.10},
                {"action_type": "split", "ex_day": "2026-08-03", "split_ratio": 2.0},
            ],
        )
        self.assertEqual(sim["max_abs_equity_drift"], 0.0)
        self.assertEqual(sim["daily"][0]["shares"], 2000.0)
        self.assertEqual(sim["daily"][0]["receivable_cash"], 200.0)

        with self.assertRaises(fe.DoubleCountingError):
            fe.check_no_dividend_double_count(signal_series_type="total_return", apply_cash_dividend_to_signal=True)
        with self.assertRaises(fe.DoubleCountingError):
            fe.check_no_dividend_double_count(signal_series_type="cum_nav", apply_cash_dividend_to_signal=True)
        # Dual track (signal uses total_return, cash dividend NOT re-added to signal) is valid
        fe.check_no_dividend_double_count(signal_series_type="total_return", apply_cash_dividend_to_signal=False)

    def test_05_announcement_text_parsers_and_no_inception_date_confusion(self):
        # Listing text without listing date (only 成立日期) must NOT return official_listing_date
        only_inception = "本基金基金合同生效日：2018年12月19日，成立日期为2018年12月19日。"
        self.assertIsNone(fe.parse_listing_announcement_text(only_inception)["official_listing_date"])

        listing_txt = (
            "华泰柏瑞中证红利低波动交易型开放式指数证券投资基金上市交易公告 "
            "（证券代码：512890）将于 2019 年 1 月 18 日起在本所市场上市交易及申购、赎回。"
            "上海证券交易所 2019 年 1 月 18 日"
        )
        parsed_list = fe.parse_listing_announcement_text(listing_txt)
        self.assertEqual(parsed_list["official_listing_date"], "2019-01-18")
        self.assertEqual(parsed_list["exchange"], "SSE")

        div_txt = (
            "公告送出日期：2026 年 1 月 12 日 "
            "本次分红方案（单位：元/10 份基金份额） 1.2300 "
            "权益登记日：2026 年 1 月 16 日 除息日：2026 年 1 月 19 日 现金红利发放日：2026 年 1 月 27 日"
        )
        parsed_div = fe.parse_dividend_announcement_text(div_txt)
        self.assertEqual(parsed_div["record_day"], "2026-01-16")
        self.assertEqual(parsed_div["ex_day"], "2026-01-19")
        self.assertEqual(parsed_div["pay_day"], "2026-01-27")
        self.assertAlmostEqual(parsed_div["cash_per_share"], 0.123, places=6)
        self.assertEqual(parsed_div["raw_unit_basis"], "per_10_shares")

        split_txt = (
            "本基金已于 2026 年 7 月 3 日（份额拆分权益登记日）进行了基金份额拆分，"
            "拆分比例为 1:3。自 2026 年 7 月 6 日开市起恢复本基金的上市交易。"
        )
        parsed_sp = fe.parse_split_announcement_text(split_txt)
        self.assertEqual(parsed_sp["record_day"], "2026-07-03")
        self.assertEqual(parsed_sp["ex_day"], "2026-07-06")
        self.assertEqual(parsed_sp["split_ratio"], 3.0)

    def test_06_nav_and_action_schema_reject_invalid_and_cross_fill(self):
        base = {
            "schema_version": 1,
            "source": "public_source",
            "source_url": "https://example.org/nav",
            "retrieved_at": "2026-12-29T10:00:00+08:00",
            "available_at": None,
            "evidence_sha256": "a" * 64,
        }
        # Valid nav with cum_nav=None (never cross-filled from unit_nav!)
        fe.validate_nav_row({**base, "code": "512890", "day": "2026-12-21", "unit_nav": 1.24, "cum_nav": None}, mode="public")

        # Reject both null, negative, NaN, cross-fill flag, fixture:// in public mode, naive timestamp
        bad_navs = [
            {**base, "code": "512890", "day": "2026-12-21", "unit_nav": None, "cum_nav": None},
            {**base, "code": "512890", "day": "2026-12-21", "unit_nav": -1.2, "cum_nav": 2.4},
            {**base, "code": "512890", "day": "2026-12-21", "unit_nav": math.nan, "cum_nav": 2.4},
            {**base, "code": "512890", "day": "2026-12-21", "unit_nav": 1.2, "cum_nav": 1.2, "filled_from_market_price": True},
            {**base, "source_url": "fixture://bad", "code": "512890", "day": "2026-12-21", "unit_nav": 1.2, "cum_nav": 2.4},
            {**base, "retrieved_at": "2026-12-29T10:00:00", "code": "512890", "day": "2026-12-21", "unit_nav": 1.2, "cum_nav": 2.4},
        ]
        for row in bad_navs:
            with self.assertRaises(fe.SchemaValidationError):
                fe.validate_nav_row(row, mode="public")

        # Action schema checks: negative, wrong field populated, invalid date order
        bad_actions = [
            {**base, "code": "510300", "action_type": "dividend", "ex_day": "2026-01-19", "record_day": "2026-01-16",
             "pay_day": "2026-01-27", "cash_per_share": -0.1, "split_ratio": None},
            {**base, "code": "510300", "action_type": "dividend", "ex_day": "2026-01-19", "record_day": "2026-01-16",
             "pay_day": "2026-01-27", "cash_per_share": 0.123, "split_ratio": 1.0},
            {**base, "code": "510300", "action_type": "dividend", "ex_day": "2026-01-19", "record_day": "2026-01-20",
             "pay_day": "2026-01-27", "cash_per_share": 0.123, "split_ratio": None},
            {**base, "code": "510300", "action_type": "dividend", "ex_day": "2026-01-19", "record_day": "2026-01-16",
             "pay_day": "2026-01-18", "cash_per_share": 0.123, "split_ratio": None},
            {**base, "code": "588170", "action_type": "split", "ex_day": "2026-07-06", "record_day": "2026-07-03",
             "pay_day": "2026-07-07", "cash_per_share": None, "split_ratio": 3.0},
            {**base, "code": "588170", "action_type": "split", "ex_day": "2026-07-06", "record_day": "2026-07-03",
             "pay_day": None, "cash_per_share": 0.1, "split_ratio": 3.0},
        ]
        for row in bad_actions:
            with self.assertRaises(fe.SchemaValidationError):
                fe.validate_action_row(row, mode="public")

    def test_07_empty_query_defaults_to_unknown_and_revision_retention(self):
        # Empty query without verified_complete MUST default to status="unknown"
        cov_unknown = fe.build_action_coverage_row(
            code="512890",
            action_type="dividend",
            start_day="2025-12-26",
            end_day="2026-12-25",
            events_in_window=[],
            verified_complete=False,
            source="test_src",
            source_url="https://example.org/q",
            retrieved_at="2026-12-29T10:00:00+08:00",
            available_at=None,
            evidence_sha256="b" * 64,
        )
        self.assertEqual(cov_unknown["status"], "unknown")

        cov_none = fe.build_action_coverage_row(
            code="512890",
            action_type="dividend",
            start_day="2025-12-26",
            end_day="2026-12-25",
            events_in_window=[],
            verified_complete=True,
            source="test_src",
            source_url="https://example.org/q",
            retrieved_at="2026-12-29T10:00:00+08:00",
            available_at=None,
            evidence_sha256="b" * 64,
        )
        self.assertEqual(cov_none["status"], "confirmed_none")

        cov_incomplete = fe.build_action_coverage_row(
            code="511010",
            action_type="dividend",
            start_day="2025-12-26",
            end_day="2026-12-25",
            events_in_window=[{"ex_day": "2025-12-26", "cash_per_share": 0.6542}],
            verified_complete=False,
            coverage_incomplete=True,
            source="test_src",
            source_url="https://example.org/q",
            retrieved_at="2026-12-29T10:00:00+08:00",
            available_at=None,
            evidence_sha256="b" * 64,
        )
        self.assertEqual(cov_incomplete["status"], "unknown")

        # Duplicate announcements deduplicated; same-day conflicting revision retains BOTH versions!
        r1 = {
            "code": "510300", "action_type": "dividend", "ex_day": "2026-01-19",
            "record_day": "2026-01-16", "pay_day": "2026-01-27", "cash_per_share": 0.123, "split_ratio": None,
            "source_url": "https://example.org/a1", "available_at": "2026-01-12T18:00:00+08:00", "evidence_sha256": "c" * 64,
        }
        r1_dup = dict(r1)
        r1_revised = {
            **r1, "cash_per_share": 0.125, "source_url": "https://example.org/a1_rev",
            "available_at": "2026-01-12T20:30:00+08:00", "evidence_sha256": "d" * 64,
        }
        kept, anomalies = fe.deduplicate_and_detect_conflicts(
            [r1, r1_dup, r1_revised],
            key_fields=("code", "action_type", "ex_day"),
            value_fields=("record_day", "pay_day", "cash_per_share", "split_ratio"),
        )
        self.assertEqual(len(kept), 2)
        self.assertEqual([r["cash_per_share"] for r in kept], [0.123, 0.125])
        kinds = [a["kind"] for a in anomalies]
        self.assertIn("duplicate_record", kinds)
        self.assertIn("revision_or_conflict", kinds)

    def test_08_demo_fixture_bundle_controls_isolation_and_delayed_nav_scenario(self):
        out_dir = self.root / "fixture"
        manifest = fe.generate_fixture_bundle(out_dir)
        self.assertEqual(manifest["mode"], "fixture")
        self.assertFalse(manifest["ready_for_full_q007_backtest"])
        self.assertIn("512890", manifest["scope"]["codes"])
        self.assertIn("511360", manifest["scope"]["codes"])
        self.assertNotIn("512700", manifest["scope"]["codes"])

        # Validate main, controls, delayed_nav, and p0_five bundles
        self.assertTrue(fe.validate_output_bundle(out_dir)["ok"])
        self.assertTrue(fe.validate_output_bundle(out_dir / "controls", allow_control_codes=True)["ok"])
        self.assertTrue(fe.validate_output_bundle(out_dir / "delayed_nav")["ok"])
        self.assertTrue(fe.validate_output_bundle(out_dir / "p0_five")["ok"])

        # Verify action_coverage spans the full [2026-12-21, 2026-12-25] window cleanly
        cov_rows = fe._read_jsonl(out_dir / "action_coverage.jsonl")
        self.assertEqual(len(cov_rows), 4)
        for cr in cov_rows:
            self.assertEqual((cr["start_day"], cr["end_day"]), ("2026-12-21", "2026-12-25"))
            self.assertEqual(cr["status"], "confirmed_none")
            self.assertLessEqual(cr["available_at"], "2026-12-25T21:10:00+08:00")

        # Verify all actions in fixture are strictly post-listing (no pre-listing actions!)
        meta_by_code = {r["code"]: r["official_listing_date"] for r in fe._read_jsonl(out_dir / "metadata.jsonl")}
        for ar in fe._read_jsonl(out_dir / "actions.jsonl"):
            self.assertGreaterEqual(ar["ex_day"], meta_by_code[ar["code"]])

        # Verify all normal fixture nav rows for 512890 & 511360 in 2026-12-21..25 are visible before 21:10+08:00
        nav_rows = fe._read_jsonl(out_dir / "nav.jsonl")
        pair_nav = [r for r in nav_rows if r["code"] in ("512890", "511360")]
        self.assertEqual(len(pair_nav), 10)
        for r in pair_nav:
            self.assertLessEqual(r["available_at"], f"{r['day']}T21:10:00+08:00")

        # Verify delayed_nav delays ONLY 512890 on 2026-12-23 to next day
        delayed_rows = fe._read_jsonl(out_dir / "delayed_nav" / "nav.jsonl")
        delayed_hits = [r for r in delayed_rows if r["available_at"] > f"{r['day']}T21:10:00+08:00"]
        self.assertEqual(len(delayed_hits), 1)
        self.assertEqual((delayed_hits[0]["code"], delayed_hits[0]["day"]), ("512890", "2026-12-23"))
        self.assertEqual(delayed_hits[0]["available_at"], "2026-12-24T09:15:00+08:00")

        # Tampering with ready_for_full_q007_backtest or smuggled 512700 fails closed
        mpath = out_dir / "manifest.json"
        tampered = json.loads(mpath.read_text(encoding="utf-8"))
        tampered["ready_for_full_q007_backtest"] = True
        mpath.write_text(json.dumps(tampered), encoding="utf-8")
        with self.assertRaises(fe.SchemaValidationError):
            fe.validate_output_bundle(out_dir)

    def test_09_cross_check_price_clue_never_promoted_without_announcement(self):
        # Provide synthetic market prices showing a -2.51% gap on 510300, with NO confirmed announcement
        market_daily = {
            "510300": {
                "2026-01-16": {"open": 4.90, "high": 4.91, "low": 4.85, "close": 4.859},
                "2026-01-19": {"open": 4.737, "high": 4.75, "low": 4.72, "close": 4.738},
            }
        }
        clues = [c for c in fe.SUSPECTED_EVENT_CLUES if c["code"] == "510300"]
        reviews = fe.cross_check_events(
            actions=[],
            clues=clues,
            nav_rows=[],
            market_daily=market_daily,
            market_units={},
        )
        self.assertEqual(len(reviews), 1)
        self.assertEqual(reviews[0]["announcement_status"], "待核")
        self.assertEqual(reviews[0]["price_or_nav_support"], "支持")
        self.assertIn("严禁仅凭价差写入 actions.jsonl", " ".join(reviews[0]["discrepancies"]))

    def test_10_public_fetch_failure_records_unknown_and_never_writes_fixture_data(self):
        pub_dir = self.root / "public_fail"
        manifest = fe.fetch_public_bundle(
            pub_dir,
            codes=("512890",),
            start_day="2026-12-21",
            end_day="2026-12-25",
            include_controls=False,
            client=_FakeFailClient(),
        )
        self.assertEqual(manifest["mode"], "public")
        self.assertFalse(manifest["ready_for_full_q007_backtest"])
        self.assertGreater(len(manifest["failures"]), 0)
        self.assertTrue(fe.validate_output_bundle(pub_dir)["ok"])

        # All coverage rows MUST default to unknown on failure, and ZERO fixture:// URLs exist
        cov_rows = fe._read_jsonl(pub_dir / "action_coverage.jsonl")
        self.assertTrue(all(r["status"] == "unknown" for r in cov_rows))
        for fname in ("metadata.jsonl", "nav.jsonl", "actions.jsonl", "action_coverage.jsonl"):
            text = (pub_dir / fname).read_text(encoding="utf-8")
            self.assertNotIn("fixture://", text)
        (pub_dir / cov_rows[0]["evidence_path"]).write_bytes(b"broken")
        with self.assertRaises(fe.SchemaValidationError):
            fe.validate_output_bundle(pub_dir)

    def test_11_time_evidence_schema_validation_and_rejections(self):
        base = {
            "dataset": "nav",
            "code": "512890",
            "day": "2026-12-21",
            "field": "unit_nav",
            "version_sha256": "a" * 64,
            "source_url": "https://www.huatai-pb.com/common-web/chart/fundnetchart/getFundNetChartJson",
            "evidence_path": "raw/manager_nav/512890.json",
            "evidence_sha256": "b" * 64,
            "retrieved_at": "2026-12-29T15:10:00+08:00",
            "published_at": None,
            "observed_at": "2026-12-29T15:10:00+08:00",
            "time_kind": "observed_only",
            "reason": "仅含估值日与抓取观测时刻",
        }
        fe.validate_time_evidence_row(base, mode="public")
        fe.validate_time_evidence_row(
            {**base, "time_kind": "exact_publication", "published_at": "2026-12-21T20:14:22+08:00"},
            mode="public",
        )
        fe.validate_time_evidence_row(
            {
                **base,
                "dataset": "actions",
                "field": "dividends",
                "action_type": "dividend",
                "announcement_id": "510300_20260112_VTCZ",
                "time_kind": "date_only",
                "published_at": "2026-01-12",
            },
            mode="public",
        )
        fe.validate_time_evidence_row(
            {
                **base,
                "dataset": "action_coverage",
                "field": "splits",
                "action_type": "split",
                "start_day": "2025-12-26",
                "end_day": "2026-12-25",
                "day": "2026-12-25",
                "time_kind": "unknown",
                "published_at": None,
            },
            mode="public",
        )

        # Reject invalid time_kind/published_at combinations, fixture:// in public, path escape, missing action keys
        bad_rows = [
            {**base, "observed_at": "2026-12-30T00:00:00+08:00"},
            {**base, "time_kind": "exact_publication", "published_at": "2026-12-21T21:00:00+08:00",
             "observed_at": "2026-12-21T20:00:00+08:00"},
            {**base, "time_kind": "exact_publication", "published_at": "2026-12-21T21:00:00+08:00",
             "proof_basis": "http_header"},
            {**base, "time_kind": "exact_publication", "published_at": None},
            {**base, "time_kind": "exact_publication", "published_at": "2026-12-21"},
            {**base, "time_kind": "exact_publication", "published_at": "2026-12-21T20:14:22"},
            {**base, "time_kind": "date_only", "published_at": "2026-12-21T00:00:00+08:00"},
            {**base, "time_kind": "observed_only", "published_at": "2026-12-21T20:14:22+08:00"},
            {**base, "time_kind": "unknown", "published_at": "2026-12-21T20:14:22+08:00"},
            {**base, "time_kind": "conflict", "published_at": "2026-12-21T20:14:22+08:00"},
            {**base, "source_url": "fixture://q007/bad"},
            {**base, "evidence_path": "../outside.json"},
            {**base, "evidence_path": "metadata.jsonl"},
            {**base, "dataset": "nav", "field": "dividends"},
            {**base, "dataset": "actions", "field": "dividends", "action_type": "dividend"},  # missing announcement_id
            {**base, "dataset": "actions", "field": "splits", "action_type": "dividend", "announcement_id": "X"},
            {**base, "dataset": "action_coverage", "field": "dividends", "action_type": "dividend",
             "start_day": "2025-12-26", "end_day": "2026-12-25", "day": "2026-12-24"},  # day != end_day
        ]
        for bad in bad_rows:
            with self.assertRaises(fe.SchemaValidationError):
                fe.validate_time_evidence_row(bad, mode="public")

    def test_12_manager_nav_parser_and_f10_crosscheck_categories(self):
        payload = {
            "xAxisData": ["2023-12-29", "2023-12-31", "2024-1-2", "2024-1-3", "2024-1-4"],
            "seriesData0": ["0.9144", "0.9143", "0.9240", "0.9356", "0.94321"],
            "seriesData1": ["1.8288", "0.9143", "1.8480", "1.8712", "1.8864"],
        }
        mgr_rows = fe.parse_manager_chart_nav_json(payload, code="512890")
        self.assertEqual([r["day"] for r in mgr_rows], ["2023-12-29", "2023-12-31", "2024-01-02", "2024-01-03", "2024-01-04"])
        # Mark 2024-01-02 as cross-day publication to test explicit cross-day tracking
        mgr_rows[2]["published_day"] = "2024-01-03"
        # Mutate 2024-01-03 cum_nav to test revision/conflict on a trading day
        mgr_rows[3]["cum_nav"] = 1.9112
        mgr_rows[3]["cum_nav_str"] = "1.9112"

        f10_rows = [
            {"code": "512890", "day": "2023-12-29", "unit_nav": 0.9144, "cum_nav": 1.8288},
            {"code": "512890", "day": "2023-12-31", "unit_nav": 0.9143, "cum_nav": 1.8286},  # non-trading report day!
            {"code": "512890", "day": "2024-01-02", "unit_nav": 0.9240, "cum_nav": 1.8480},
            {"code": "512890", "day": "2024-01-03", "unit_nav": 0.9356, "cum_nav": 1.8712},
            {"code": "512890", "day": "2024-01-04", "unit_nav": 0.9432, "cum_nav": 1.8864},  # precision diff (0.94321 vs 0.9432)
            {"code": "512890", "day": "2024-01-05", "unit_nav": 0.9464, "cum_nav": 1.8928},  # missing in manager
        ]
        f10_raw = {
            "2023-12-29": ("0.9144", "1.8288"),
            "2023-12-31": ("0.9143", "1.8286"),
            "2024-01-02": ("0.9240", "1.8480"),
            "2024-01-03": ("0.9356", "1.8712"),
            "2024-01-04": ("0.9432", "1.8864"),
            "2024-01-05": ("0.9464", "1.8928"),
        }
        # Official open days strictly exclude Sunday report day 2023-12-31
        trading_days = {"2023-12-29", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"}
        cmp = fe.compare_manager_vs_f10_nav(mgr_rows, f10_rows, trading_days=trading_days, f10_raw_strings=f10_raw)

        self.assertEqual(cmp["open_trading_days_expected"], 5)
        self.assertEqual(cmp["open_trading_days_in_manager"], 4)
        self.assertEqual(cmp["open_trading_days_in_f10"], 5)
        self.assertEqual(cmp["exact_match_days"], 2)  # 2023-12-29, 2024-01-02
        self.assertEqual(cmp["precision_diff_count"], 1)  # 2024-01-04
        self.assertEqual(cmp["revision_or_conflict_count"], 1)  # 2024-01-03
        self.assertEqual(cmp["missing_in_manager"], ["2024-01-05"])
        self.assertEqual(cmp["cross_day_publication_count"], 1)
        self.assertEqual(cmp["cross_day_publications"][0]["day"], "2024-01-02")
        self.assertEqual(cmp["unverifiable_pub_time_days"], 3)
        # Report day 2023-12-31 MUST be preserved and NEVER counted as an open trading day
        self.assertEqual(cmp["report_day_non_trading_count"], 1)
        rep = cmp["report_day_non_trading_rows"][0]
        self.assertEqual(rep["day"], "2023-12-31")
        self.assertFalse(rep["counted_as_open_trading_day"])
        self.assertEqual(rep["status"], "revision_or_conflict")

        # CSRC EID daily NAV HTML parser check
        eid_html = (
            "<table><tr><td>511360</td><td>-</td><td>海富通中证短融ETF</td>"
            "<td>114.3351</td><td>1.1434</td><td></td><td>2026-12-25</td><td></td></tr></table>"
        )
        eid_rows = fe.parse_csrc_eid_daily_nav_html(eid_html, code="511360")
        self.assertEqual(len(eid_rows), 1)
        self.assertEqual((eid_rows[0]["day"], eid_rows[0]["unit_nav_str"], eid_rows[0]["cum_nav_str"]),
                         ("2026-12-25", "114.3351", "1.1434"))

    def test_13_time_evidence_fixture_bundle_controls_isolation_and_tamper_guards(self):
        out_dir = self.root / "te_fixture"
        manifest = fe.generate_time_evidence_fixture(out_dir)
        self.assertEqual(manifest["mode"], "fixture")
        self.assertFalse(manifest["ready_for_full_q007_backtest"])
        self.assertNotIn("512700", manifest["scope"]["codes"])

        res = fe.validate_time_evidence_bundle(out_dir, allow_control_codes=False)
        self.assertTrue(res["ok"])
        self.assertEqual(set(res["time_kind_counts"].keys()), set(fe.VALID_TIME_KINDS))

        ctrl_res = fe.validate_time_evidence_bundle(out_dir / "controls", allow_control_codes=True)
        self.assertTrue(ctrl_res["ok"])
        with self.assertRaises(fe.SchemaValidationError):
            fe.validate_time_evidence_bundle(out_dir / "controls", allow_control_codes=False)

        # Tampering a raw evidence payload must fail closed
        (out_dir / "raw" / "mgr_512890_exact.json").write_bytes(b"tampered")
        with self.assertRaises(fe.SchemaValidationError):
            fe.validate_time_evidence_bundle(out_dir, allow_control_codes=False)

    def test_14_public_time_evidence_offline_mock_fail_closed_and_controls_isolation(self):
        # Build minimal synthetic run-02 fund + years + calendar dirs offline
        s_pub = self.root / "s_pub"
        s_ctrl = s_pub / "controls"
        s_years = self.root / "s_years"
        s_cal = self.root / "s_cal"
        for d in (s_pub / "raw" / "sse_pdf", s_pub / "raw" / "sse_ann", s_ctrl / "raw" / "sse_pdf", s_ctrl / "raw" / "sse_ann", s_years, s_cal):
            d.mkdir(parents=True, exist_ok=True)

        # Write minimal SSE calendar with 2 open days
        fe._write_jsonl(s_cal / "sessions.jsonl", [
            {"exchange": "SSE", "day": "2026-12-24", "is_open": True},
            {"exchange": "SSE", "day": "2026-12-25", "is_open": True},
        ])
        raw_nav_sha = fe.sha256_bytes(b"nav-raw")
        raw_meta_p, raw_meta_sha = fe._write_raw_evidence(s_pub, "raw/sse_pdf/512890_list.pdf", b"%PDF-1.4 dummy")
        raw_cov_p, raw_cov_sha = fe._write_raw_evidence(s_pub, "raw/sse_ann/512890_window.json", b'{"complete":true,"rows":[]}')
        ctrl_meta_p, ctrl_meta_sha = fe._write_raw_evidence(s_ctrl, "raw/sse_pdf/512700_list.pdf", b"%PDF-1.4 ctrl")
        ctrl_cov_p, ctrl_cov_sha = fe._write_raw_evidence(s_ctrl, "raw/sse_ann/512700_window.json", b'{"complete":true,"rows":[]}')
        ret = "2026-12-29T14:30:00+08:00"

        fe._write_jsonl(s_pub / "nav.jsonl", [
            {"schema_version": 1, "code": "512890", "day": "2026-12-24", "unit_nav": 1.2421, "cum_nav": 2.4842,
             "source": "eastmoney_f10_lsjz", "source_url": "https://api.fund.eastmoney.com/f10/lsjz",
             "retrieved_at": ret, "available_at": None, "evidence_sha256": raw_nav_sha, "evidence_path": "raw/nav/512890_p1.json"},
            {"schema_version": 1, "code": "511360", "day": "2026-12-24", "unit_nav": 114.3318, "cum_nav": 1.1433,
             "source": "eastmoney_f10_lsjz", "source_url": "https://api.fund.eastmoney.com/f10/lsjz",
             "retrieved_at": ret, "available_at": None, "evidence_sha256": raw_nav_sha, "evidence_path": "raw/nav/511360_p1.json"},
        ])
        fe._write_jsonl(s_pub / "metadata.jsonl", [
            {"schema_version": 1, "code": "512890", "exchange": "SSE", "official_listing_date": "2019-01-18",
             "source": "sse_official_announcement", "source_url": "https://www.sse.com.cn/disclosure/fund/announcement/c/2019-01-14/512890_20190114_2.pdf",
             "retrieved_at": ret, "available_at": None, "evidence_sha256": raw_meta_sha, "evidence_path": raw_meta_p, "announcement_day": "2019-01-14"},
        ])
        fe._write_jsonl(s_pub / "actions.jsonl", [])
        fe._write_jsonl(s_pub / "action_coverage.jsonl", [
            {"schema_version": 1, "code": "512890", "action_type": "dividend", "start_day": "2026-12-24", "end_day": "2026-12-25",
             "status": "confirmed_none", "source": "sse_full_window_announcement_index",
             "source_url": "https://query.sse.com.cn/commonQuery.do?SECURITY_CODE=512890",
             "retrieved_at": ret, "available_at": None, "evidence_sha256": raw_cov_sha, "evidence_path": raw_cov_p},
        ])
        fe._write_jsonl(s_ctrl / "metadata.jsonl", [
            {"schema_version": 1, "code": "512700", "exchange": "SSE", "official_listing_date": "2017-07-26",
             "source": "sse_official_announcement", "source_url": "https://www.sse.com.cn/disclosure/fund/announcement/c/2017-07-21/512700_20170721_1.pdf",
             "retrieved_at": ret, "available_at": None, "evidence_sha256": ctrl_meta_sha, "evidence_path": ctrl_meta_p, "announcement_day": "2017-07-21"},
        ])
        fe._write_jsonl(s_ctrl / "actions.jsonl", [])
        fe._write_jsonl(s_ctrl / "action_coverage.jsonl", [
            {"schema_version": 1, "code": "512700", "action_type": "dividend", "start_day": "2026-12-24", "end_day": "2026-12-25",
             "status": "confirmed_none", "source": "sse_full_window_announcement_index",
             "source_url": "https://query.sse.com.cn/commonQuery.do?SECURITY_CODE=512700",
             "retrieved_at": ret, "available_at": None, "evidence_sha256": ctrl_cov_sha, "evidence_path": ctrl_cov_p},
        ])

        class _FailAllClient(_FakeFailClient):
            def get_bytes_schannel(self, url: str, *, params=None, referer=None) -> bytes:
                raise TimeoutError(f"simulated schannel timeout for {url}")

        out_pub = self.root / "r3_pub"
        manifest = fe.build_public_time_evidence_bundle(
            run02_fund_dir=s_pub,
            run02_years_dir=s_years,
            calendar_dir=s_cal,
            out_dir=out_pub,
            start_day="2026-12-24",
            end_day="2026-12-25",
            client=_FailAllClient(),
        )
        self.assertEqual(manifest["mode"], "public")
        self.assertFalse(manifest["ready_for_full_q007_backtest"])
        self.assertGreater(len(manifest["failures"]), 0)
        self.assertNotIn("512700", manifest["scope"]["codes"])
        self.assertNotIn("fixture://", (out_pub / "time-evidence.jsonl").read_text(encoding="utf-8"))

        # Missing manager NAV must fail closed to time_kind=unknown (never exact_publication)
        nav_te = [r for r in fe._read_jsonl(out_pub / "time-evidence.jsonl") if r["dataset"] == "nav"]
        self.assertEqual(len(nav_te), 4)
        self.assertTrue(all(r["time_kind"] == "unknown" and r["published_at"] is None for r in nav_te))
        self.assertTrue(fe.validate_time_evidence_bundle(out_pub, allow_control_codes=False)["ok"])
        self.assertTrue(fe.validate_time_evidence_bundle(out_pub / "controls", allow_control_codes=True)["ok"])

    def test_15_time_evidence_fixture_compatible_with_evidence_check_loader(self):
        from tools import q007_evidence_check as ec

        out_dir = self.root / "te_compat"
        fe.generate_time_evidence_fixture(out_dir)
        pkg = ec.verify_and_load_time_evidence_package(out_dir, label="d_fixture")
        self.assertEqual(pkg.integrity_errors, [])
        self.assertEqual(pkg.raw_status, "verified")
        self.assertEqual(pkg.checked_rows, 7)
        self.assertTrue(all(not rec.schema_errors and rec.raw_ok for rec in pkg.records))


if __name__ == "__main__":
    unittest.main()
