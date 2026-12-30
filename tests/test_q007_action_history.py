import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from tools import q007_action_history as a


class ActionHistoryTests(unittest.TestCase):
    def setUp(self):
        self.plan = dict(day="2022-07-25", kind="split", role="plan", url="plan",
                         record_day="2022-08-02", conversion_day="2022-08-03", ratio=1.46301, ex_day=None)
        self.reminder = dict(self.plan, day="2022-07-27", role="reminder", url="reminder")
        self.cancel = a.parse_change("512100", "取消份额拆分",
                                     "512100 原定于2022年8月2日为权益登记日、2022年8月3日为份额拆分日实施的基金份额拆分将取消")
        self.cancel.update(day="2022-07-30", url="cancel")

    def test_pages_use_both_bounds_and_exact_total(self):
        fake = Mock()
        payloads = [{"pageHelp": {"total": 2, "pageNo": n},
                     "result": [{"URL": f"/doc{n}", "SECURITY_CODE": "510500"}]} for n in (1, 2)]
        fake.get_json.side_effect = [(d, b"") for d in payloads]
        rows, _, complete = a.f._fetch_sse_announcements(fake, code="510500", page_size=1)
        self.assertTrue(complete)
        self.assertEqual(len(rows), 2)
        params = fake.get_json.call_args.kwargs["params"]
        for name in ("pageNo", "beginPage", "endPage"):
            self.assertEqual(params["pageHelp." + name], 2)
        for changed in ({"pageNo": 1}, {"total": 3}):
            payloads[1]["pageHelp"] = dict({"total": 2, "pageNo": 2}, **changed)
            fake.get_json.side_effect = [(d, b"") for d in payloads]
            self.assertFalse(a.f._fetch_sse_announcements(fake, code="510500", page_size=1)[2])

    def test_repeated_rows_with_correct_page_number_rejected(self):
        item = dict(NUM="1", SSEDATE="2024-01-01", TITLE="基金分红", SECURITY_CODE="510500",
                    URL="/disclosure/fund/announcement/c/new/2024-01-01/510500_20240101_X.pdf")
        page = dict(pageHelp=dict(pageNo=2, total=51), result=[item])
        with self.assertRaisesRegex(ValueError, "行号"):
            a.normalize_page("510500", page, 2)

    def test_cross_page_duplicate_url_rejected(self):
        row1 = dict(NUM="1", SSEDATE="2024-02-01", TITLE="公告一", SECURITY_CODE="510500",
                    URL="/disclosure/fund/announcement/c/new/2024-02-01/510500_20240201_DUP.pdf")
        row2 = dict(NUM="51", SSEDATE="2024-01-01", TITLE="公告二", SECURITY_CODE="510500",
                    URL="/disclosure/fund/announcement/c/new/2024-02-01/510500_20240201_DUP.pdf")
        p1 = json.dumps(dict(pageHelp=dict(pageNo=1, total=2), result=[row1])).encode()
        p2 = json.dumps(dict(pageHelp=dict(pageNo=2, total=2), result=[row2])).encode()
        with self.assertRaisesRegex(ValueError, "重复"):
            a.index_rows("510500", [p1, p2])

    def test_szse_wrong_code_empty_duplicate_and_offsite(self):
        row = dict(secCode=["159338"], publishTime="2024-12-05 00:00:00", title="基金公告",
                   attachPath="/disc/disk03/finalpage/2024-12-05/notice.PDF")
        def pack(item, total=1):
            return json.dumps(dict(announceCount=total, data=[item])).encode()
        self.assertEqual(a.index_rows("159338", [pack(row)])[0][0], "2024-12-05")
        for pages in ([], [pack(row, 2)] * 2, [pack(dict(row, secCode=["159339"]))],
                      [pack(dict(row, attachPath="https://invalid.invalid/notice.pdf"))], [pack(row, 2)]):
            with self.assertRaises(ValueError):
                a.index_rows("159338", pages)

    def test_replaced_raw_report_rejected(self):
        with TemporaryDirectory() as d:
            root = Path(d)
            digest = a.f.sha256_bytes(b"actual")
            (root / digest).write_bytes(b"changed")
            entry = dict(key="page-1", sha256=digest, source_url=a.SZ_API, received_at="2026-12-29T14:24:02+08:00")
            (root / "manifest.json").write_text(json.dumps(
                dict(code="159338", start=a.LEFT, end=a.RIGHT, entries=[entry], pages=1)), "utf8")
            with self.assertRaisesRegex(ValueError, "原件内容"):
                a.read_census(root, "159338")

    def test_unparseable_reference_is_not_absence(self):
        html = ("<table><tr><th>权益登记日 除息日</th></tr><tr><td>缺字段</td></tr></table>"
                "<table><tr><th>拆分折算日 拆分折算比例</th></tr><tr><td>暂无</td></tr></table>")
        with self.assertRaises(ValueError):
            a.parse_reference(html.encode())

    def test_merge_intervals_and_keep_calendar_gap(self):
        spans = [("2025-01-01", "2025-01-06"), ("2024-12-26", "2024-12-31"),
                 ("2024-12-30", "2025-01-03")]
        self.assertEqual(a.interval_gaps("2024-12-27", "2025-01-06", spans), [])
        self.assertEqual(a.interval_gaps("2024-12-27", "2025-01-06",
                                         [("2024-12-27", "2025-01-03"), ("2025-01-06", "2025-01-06")]),
                         [["2025-01-04", "2025-01-05"]])
        with self.assertRaises(ValueError):
            a.interval_gaps("2025-01-03", "2025-01-04", [("2025-01-06", "2025-01-04")])

    def test_cancelled_plan_never_applies_ratio(self):
        events = a.resolve_changes([self.cancel, self.reminder, self.plan])
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["status"], "cancelled")
        self.assertEqual(events[0]["ex_date_status"], "not_applicable_cancelled")
        self.assertIsNone(events[0]["ex_day"])
        self.assertEqual(events[0]["documents"], ["plan", "reminder", "cancel"])
        a.match_changes(events, [])
        with self.assertRaises(ValueError):
            a.match_changes(events, [dict(fhsp_date="2022-08-03", split_ratio=1.46301)])
        events[0].update(code="512100", action_type="split")
        a.nav_comparison(events, [dict(code="512100", day=day, unit_nav=1, cum_nav=1)
                                  for day in ("2022-08-02", "2022-08-03")])
        self.assertEqual(events[0]["nav_comparison"]["absolute_diff"], "0")

    def test_inconsistent_plans_rejected(self):
        for docs in ([self.cancel], [self.plan], [self.plan, self.plan],
                     [self.plan, dict(self.cancel, day="2022-08-04")],
                     [self.plan, dict(self.cancel, record_day="2022-08-01")],
                     [self.plan, dict(self.reminder, ratio=2)], [self.plan, self.cancel, self.cancel]):
            with self.assertRaises(ValueError):
                a.resolve_changes(docs)

    def test_split_precision_and_unconfirmed_ex_date(self):
        plan = a.parse_change("510500", "拆分实施", "510500 份额拆分日：2022年8月26日。拆分比例为1.14539。"
                              "份额拆分日的下一工作日（2022年8月29日），本基金管理人将公告基金份额拆分结果。")
        result = a.parse_change("510500", "拆分结果", "510500 份额拆分日（2022年8月26日）。拆分比例为1.14539。"
                                "自2022年8月29日起基金份额持有人可通过其所属销售机构查询。")
        events = a.resolve_changes([dict(plan, url="p", day="2022-08-23"), dict(result, url="r", day="2022-08-29")])
        a.match_changes(events, [dict(fhsp_date="2022-08-26", split_ratio=1.1454)])
        self.assertEqual(events[0]["ratio"], 1.14539)
        self.assertFalse(events[0]["ratio_exact_match"])
        self.assertIsNone(events[0]["ex_day"])
        self.assertEqual(events[0]["ex_date_status"], "not_stated_in_announcement")
        self.assertEqual(events[0]["ex_date_basis"], "not_stated_only_conversion_and_result_days")
        self.assertFalse(events[0]["mentions_ex_word"])
        self.assertIsNone(events[0]["available_at"])
        for day, ratio in [("2022-08-26", 1.1453), ("2022-08-29", 1.1454)]:
            with self.assertRaises(ValueError):
                a.match_changes(events, [dict(fhsp_date=day, split_ratio=ratio)])

    def test_halt_separate_from_reopening_and_never_inferred_as_ex_date(self):
        plan = a.parse_change("512100", "份额合并", "512100 权益登记日：2022年9月1日。合并比例为0.36555。"
                              "份额合并日（2022年9月2日），本基金停牌")
        result = a.parse_change("512100", "份额合并结果", "512100 份额合并日（2022年9月2日）。合并比例为0.36555。"
                                "本基金2022年9月5日起恢复二级市场交易")
        event, = a.resolve_changes([dict(plan, url="p", day="2022-08-24"),
                                    dict(result, url="r", day="2022-09-05")])
        self.assertEqual((event["suspended_day"], event["resumption_day"]), ("2022-09-02", "2022-09-05"))
        self.assertIsNone(event["ex_day"])
        self.assertEqual(event["ex_date_status"], "not_stated_in_announcement")
        self.assertEqual(event["ex_date_basis"], "not_stated_only_conversion_halt_and_resumption_days")
        self.assertFalse(event["mentions_ex_word"])
        a.match_changes([event], [dict(fhsp_date="2022-09-02", split_ratio=0.3656)])
        self.assertEqual(event["ratio"], 0.36555)

        # Secondary-market diagnostic must never convert observations into ex_day.
        event.update(code="512100", action_type="split", announcement_day="2022-08-24", evidence_sha256=["0" * 64, "1" * 64])
        audits = a.audit_ex_date_boundaries(
            [event],
            nav_rows=[
                {"code": "512100", "day": "2022-09-01", "unit_nav": 0.9823, "cum_nav": 0.9823},
                {"code": "512100", "day": "2022-09-02", "unit_nav": 2.7109, "cum_nav": 0.9910},
                {"code": "512100", "day": "2022-09-05", "unit_nav": 2.7165, "cum_nav": 0.9930},
            ],
            daily_rows=[
                {"code": "512100", "day": "2022-09-01", "open": 0.983, "close": 0.982},
                {"code": "512100", "day": "2022-09-05", "open": 2.698, "close": 2.713},
            ],
        )
        self.assertEqual(len(audits), 1)
        self.assertIsNone(audits[0]["ex_day"])
        self.assertTrue(audits[0]["secondary_market_diagnostic"]["diagnostic_only"])
        self.assertTrue(audits[0]["secondary_market_diagnostic"]["cannot_infer_ex_day"])

    def test_explicit_ex_date_announcement_strictly_distinguished(self):
        plan = a.parse_change("515980", "实施基金份额拆分",
                              "515980 1、份额拆分权益登记日：2025年9月29日 2、份额拆分除权日：2025年9月30日 "
                              "拆分比例为1:2。")
        result = a.parse_change("515980", "基金份额拆分结果",
                                "515980 份额拆分权益登记日（2025年9月29日）拆分比例为1:2。")
        event, = a.resolve_changes([dict(plan, url="p", day="2025-09-24"),
                                    dict(result, url="r", day="2025-09-30")])
        self.assertEqual(event["ex_day"], "2025-09-30")
        self.assertEqual(event["ex_date_status"], "explicit_in_announcement")
        self.assertEqual(event["ex_date_basis"], "announcement_explicit_split_ex_day")
        self.assertTrue(event["mentions_ex_word"])

    def test_reverse_jump_scan_catches_unregistered_dividend_and_non_keyword_notice(self):
        # Synthetic NAV series with S=1.0 and an unregistered 2.5% cash dividend on 2024-06-18
        nav_rows = [
            {"code": "510300", "day": "2024-06-14", "unit_nav": 4.0000, "cum_nav": 4.0000},
            {"code": "510300", "day": "2024-06-17", "unit_nav": 4.0400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-18", "unit_nav": 3.9400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-19", "unit_nav": 3.9800, "cum_nav": 4.0800},
        ]
        # Nearby announcement intentionally omits dividend keywords in its title!
        ann_index = {
            "510300": [
                ("2024-06-13", "关于本基金资产运作事项的临时公告", "https://www.sse.com.cn/doc1.pdf"),
            ]
        }
        jumps, unexplained, summary = a.scan_unexplained_jumps(
            nav_rows, [], announcement_index=ann_index,
        )
        self.assertEqual(summary["nav_jumps_total"], 1)
        self.assertEqual(summary["nav_jumps_unexplained"], 1)
        self.assertEqual(len(unexplained), 1)
        self.assertEqual(unexplained[0]["day"], "2024-06-18")
        self.assertEqual(unexplained[0]["signal_type"], "nav_ratio_jump")
        self.assertEqual(unexplained[0]["triage_category"], "unexplained_nav_action_jump")
        self.assertEqual(unexplained[0]["nearby_non_keyword_count"], 1)
        self.assertIn("资产运作事项", unexplained[0]["nearby_announcement_titles"])

        # Once registered as a confirmed dividend, the jump is explained.
        confirmed_events = [{"code": "510300", "status": "confirmed", "action_type": "dividend", "ex_day": "2024-06-18"}]
        _, unexplained2, summary2 = a.scan_unexplained_jumps(
            nav_rows, confirmed_events, announcement_index=ann_index,
        )
        self.assertEqual(summary2["nav_jumps_unexplained"], 0)
        self.assertEqual(unexplained2, [])

    def test_reverse_jump_scan_cancelled_plan_never_suppresses_split_jump(self):
        nav_rows = [
            {"code": "512100", "day": "2022-08-02", "unit_nav": 1.0000, "cum_nav": 1.0000},
            {"code": "512100", "day": "2022-08-03", "unit_nav": 0.5000, "cum_nav": 1.0000},
            {"code": "512100", "day": "2022-08-04", "unit_nav": 0.5100, "cum_nav": 1.0200},
        ]
        cancelled_only = [{
            "code": "512100", "status": "cancelled", "action_type": "split",
            "record_day": "2022-08-02", "conversion_day": "2022-08-03", "ex_day": None,
        }]
        _, unexplained, summary = a.scan_unexplained_jumps(nav_rows, cancelled_only)
        self.assertEqual(summary["nav_jumps_unexplained"], 1)
        self.assertEqual(unexplained[0]["day"], "2022-08-03")
        self.assertEqual(unexplained[0]["triage_category"], "unexplained_nav_action_jump")

    def test_reverse_jump_scan_separates_market_price_and_share_creation_from_nav_jumps(self):
        nav_rows = [
            {"code": "512480", "day": "2024-10-08", "unit_nav": 1.0000, "cum_nav": 2.0000},
            {"code": "512480", "day": "2024-10-09", "unit_nav": 1.1600, "cum_nav": 2.3200},
        ]
        daily_rows = [
            {"code": "512480", "day": "2024-10-08", "open": 1.000, "close": 1.000},
            {"code": "512480", "day": "2024-10-09", "open": 1.100, "close": 1.100},  # 10% limit-up vs 16% NAV
        ]
        units_rows = [
            {"code": "512480", "day": "2024-10-08", "shares": 100_000_000},
            {"code": "512480", "day": "2024-10-09", "shares": 210_000_000},  # large net creation
        ]
        _, unexplained, summary = a.scan_unexplained_jumps(
            nav_rows, [], daily_rows=daily_rows, units_rows=units_rows,
        )
        self.assertEqual(summary["nav_jumps_unexplained"], 0)
        self.assertEqual(summary["price_vs_nav_unexplained_no_nav_jump"], 1)
        self.assertEqual(summary["shares_ratio_unexplained_no_nav_jump"], 1)
        self.assertTrue(all(r["nav_action_signal"] == "false" for r in unexplained))

    def test_time_evidence_rejects_pdf_creation_date_and_midnight_backfill(self):
        sha = "a" * 64
        common = dict(
            dataset="actions",
            code="510500",
            day="2022-08-26",
            action_type="split",
            version_sha256=sha,
            source_url="https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-29/510500_20220829_3_vscNQt4M.pdf",
            evidence_path=f"raw/{sha}",
            evidence_sha256=sha,
            retrieved_at="2026-12-30T01:35:00+08:00",
            observed_at=None,
            reason="公告仅载明日期",
            announcement_id="510500_20220829_3_vscNQt4M",
        )
        # Valid date_only with rejected PDF CreationDate audit metadata
        row = a.build_action_time_evidence_row(
            **common,
            published_at="2022-08-29",
            time_kind="date_only",
            available_at=None,
            pdf_creation_date_raw="D:20220826231031+08'00'",
        )
        self.assertEqual(row["time_kind"], "date_only")
        self.assertEqual(row["published_at"], "2022-08-29")
        self.assertIsNone(row["available_at"])
        self.assertEqual(row["pdf_creation_date_rejected_as_pub"], "D:20220826231031+08'00'")

        # Reject PDF CreationDate upgraded to exact_publication
        with self.assertRaises(ValueError):
            a.build_action_time_evidence_row(
                **common,
                published_at="2022-08-26T23:10:31+08:00",
                time_kind="exact_publication",
                proof_basis="pdf_creation_date",
            )
        # Reject raw PDF D:... timestamp directly in published_at
        with self.assertRaises(ValueError):
            a.build_action_time_evidence_row(
                **common,
                published_at="D:20220902212010+13'20'",
                time_kind="date_only",
            )
        # Reject midnight backfill for exact_publication
        with self.assertRaises(ValueError):
            a.build_action_time_evidence_row(
                **common,
                published_at="2022-08-29T00:00:00+08:00",
                time_kind="exact_publication",
                proof_basis="exchange_notice_api",
            )
        # Reject date_only with non-null available_at
        with self.assertRaises(ValueError):
            a.build_action_time_evidence_row(
                **common,
                published_at="2022-08-29",
                time_kind="date_only",
                available_at="2022-08-29T00:00:00+08:00",
            )
        # Reject date_only with fabricated time component in published_at
        with self.assertRaises(ValueError):
            a.build_action_time_evidence_row(
                **common,
                published_at="2022-08-29T09:00:00+08:00",
                time_kind="date_only",
            )
        # Reject observed_only / unknown / conflict with non-null published_at or available_at
        for bad_kind in ("observed_only", "unknown", "conflict"):
            with self.assertRaises(ValueError):
                a.build_action_time_evidence_row(
                    **common,
                    published_at="2022-08-29",
                    time_kind=bad_kind,
                )
            ok_row = a.build_action_time_evidence_row(
                **common,
                published_at=None,
                time_kind=bad_kind,
                available_at=None,
            )
            self.assertEqual(ok_row["time_kind"], bad_kind)
            self.assertIsNone(ok_row["available_at"])

    def test_supplement_archive_verification_and_tamper_rejection(self):
        with TemporaryDirectory() as d:
            root = Path(d)
            raw = root / "raw"
            raw.mkdir()
            payload = b"%PDF-1.4\ntest\n"
            digest = a.f.sha256_bytes(payload)
            (raw / digest).write_bytes(payload)
            manifest = {
                "schema_version": 1,
                "mode": "public",
                "ready_for_full_q007_backtest": False,
                "cases": [],
                "entries": [{
                    "key": "doc-1",
                    "code": "510500",
                    "artifact_kind": "pdf",
                    "sha256": digest,
                    "evidence_path": f"raw/{digest}",
                    "source_url": "https://www.sse.com.cn/test.pdf",
                    "received_at": "2026-12-30T09:30:00+08:00",
                    "bytes": len(payload),
                }],
            }
            (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            info = a.verify_supplement_archive(root)
            self.assertEqual(info["entries_verified"], 1)

            # Reject ready_for_full_q007_backtest=True
            bad = dict(manifest, ready_for_full_q007_backtest=True)
            (root / "manifest.json").write_text(json.dumps(bad), encoding="utf-8")
            with self.assertRaises(ValueError):
                a.verify_supplement_archive(root)

            # Reject tampered raw file
            (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            (raw / digest).write_bytes(b"%PDF-1.4\ntampered\n")
            with self.assertRaisesRegex(ValueError, "篡改"):
                a.verify_supplement_archive(root)

    def test_time_evidence_extra_cannot_override_reserved_fields(self):
        sha = "b" * 64
        common = dict(
            dataset="actions",
            code="510500",
            day="2022-08-26",
            action_type="split",
            version_sha256=sha,
            source_url="https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-29/510500_20220829_3_vscNQt4M.pdf",
            evidence_path=f"raw/{sha}",
            evidence_sha256=sha,
            retrieved_at="2026-12-30T01:35:00+08:00",
            observed_at=None,
            reason="date only",
            announcement_id="510500_20220829_3_vscNQt4M",
            published_at="2022-08-29",
            time_kind="date_only",
        )
        # Every reserved core/evidence field in extra must raise ValueError immediately.
        reserved_samples = {
            "available_at": "2022-08-29T12:00:00+08:00",
            "published_at": "2022-08-29T12:00:00+08:00",
            "time_kind": "exact_publication",
            "dataset": "nav",
            "code": "510300",
            "day": "2022-08-29",
            "action_type": "dividend",
            "version_sha256": "c" * 64,
            "evidence_sha256": "c" * 64,
            "evidence_path": "raw/" + "c" * 64,
            "source_url": "https://example.invalid/spoof.pdf",
            "retrieved_at": "2022-08-30T09:00:00+08:00",
            "observed_at": "2022-08-29T10:00:00+08:00",
            "reason": "spoof",
            "announcement_id": "spoof",
            "schema_version": 99,
            "proof_basis": "exchange_notice_api_timestamp",
            "field": "unit_nav",
            "mode": "fixture",
        }
        for key, bad_val in reserved_samples.items():
            with self.subTest(reserved_key=key):
                with self.assertRaises(ValueError):
                    a.build_action_time_evidence_row(**common, extra={key: bad_val})

        # Non-reserved extra metadata still works and available_at stays locked to None.
        ok = a.build_action_time_evidence_row(**common, extra={"year": 2022, "action_kind": "split"})
        self.assertIsNone(ok["available_at"])
        self.assertEqual(ok["year"], 2022)
        self.assertEqual(ok["action_kind"], "split")

    def test_time_evidence_exact_publication_strict_source_and_parsed_time(self):
        sha = "d" * 64
        base = dict(
            dataset="actions",
            code="510500",
            day="2022-08-26",
            action_type="split",
            version_sha256=sha,
            source_url="https://www.sse.com.cn/disclosure/fund/announcement/c/new/2022-08-29/510500_20220829_3_vscNQt4M.pdf",
            evidence_path=f"raw/{sha}",
            evidence_sha256=sha,
            retrieved_at="2026-12-30T01:35:00+08:00",
            observed_at="2026-12-30T01:30:00+08:00",
            reason="official exact publication test",
            announcement_id="510500_20220829_3_vscNQt4M",
            time_kind="exact_publication",
        )
        # 1. Missing / empty / unapproved / non-proof proof_basis rejected
        for bad_basis in (None, "", "   ", "unknown_source", "retrieved_at", "observed_at",
                          "received_at", "http_header", "pdf_creation_date", "announcement_date_only"):
            with self.subTest(bad_basis=bad_basis):
                with self.assertRaises(ValueError):
                    a.build_action_time_evidence_row(
                        **base,
                        published_at="2022-08-29T18:30:15+08:00",
                        proof_basis=bad_basis,
                    )

        # 2. retrieved_at / observed_at masquerading as published_at (exact or UTC equivalent) rejected
        for spoof_pub in (
            "2026-12-30T01:35:00+08:00",  # equals retrieved_at
            "2026-12-29T17:35:00Z",       # UTC equivalent of retrieved_at
            "2026-12-30T01:30:00+08:00",  # equals observed_at
            "2026-12-29T17:30:00Z",       # UTC equivalent of observed_at
            "2026-12-30T02:00:00+08:00",  # future after retrieved_at
        ):
            with self.subTest(spoof_pub=spoof_pub):
                with self.assertRaises(ValueError):
                    a.build_action_time_evidence_row(
                        **base,
                        published_at=spoof_pub,
                        proof_basis="exchange_notice_api_timestamp",
                    )

        # 3. Copying PDF CreationDate into published_at rejected even with approved proof_basis
        with self.assertRaises(ValueError):
            a.build_action_time_evidence_row(
                **base,
                published_at="2022-08-26T23:10:31+08:00",
                proof_basis="exchange_notice_api_timestamp",
                pdf_creation_date_raw="D:20220826231031+08'00'",
            )

        # 4. Full midnight, abbreviated midnight (T00:00), and UTC-equivalent Shanghai midnight rejected
        for bad_midnight in (
            "2022-08-29T00:00+08:00",
            "2022-08-29T00:00:00+08:00",
            "2022-08-29T00:00:00.000+08:00",
            "2022-08-29T00:00Z",
            "2022-08-28T16:00Z",
            "2022-08-28T16:00:00Z",
        ):
            with self.subTest(bad_midnight=bad_midnight):
                with self.assertRaises(ValueError):
                    a.build_action_time_evidence_row(
                        **base,
                        published_at=bad_midnight,
                        proof_basis="exchange_notice_api_timestamp",
                    )

        # 5. Positive control: genuinely valid exact_publication succeeds
        ok = a.build_action_time_evidence_row(
            **base,
            published_at="2022-08-29T18:30:15+08:00",
            available_at="2022-08-29T18:30:15+08:00",
            proof_basis="exchange_notice_api_timestamp",
            pdf_creation_date_raw="D:20220826231031+08'00'",
        )
        self.assertEqual(ok["time_kind"], "exact_publication")
        self.assertEqual(ok["published_at"], "2022-08-29T18:30:15+08:00")
        self.assertEqual(ok["available_at"], "2022-08-29T18:30:15+08:00")
        self.assertEqual(ok["proof_basis"], "exchange_notice_api_timestamp")

    def test_reverse_jump_scan_dividend_never_matches_split_or_double_consumes(self):
        # Two consecutive 2x split jumps on 2022-08-26 and 2022-08-29; a single dividend with
        # record_day=2022-08-26 & ex_day=2022-08-29 must match ZERO jumps!
        nav_two_splits = [
            {"code": "510500", "day": "2022-08-25", "unit_nav": 4.0, "cum_nav": 4.0},
            {"code": "510500", "day": "2022-08-26", "unit_nav": 2.0, "cum_nav": 4.0},
            {"code": "510500", "day": "2022-08-29", "unit_nav": 1.0, "cum_nav": 4.0},
        ]
        div_event = [{
            "code": "510500", "action_type": "dividend", "status": "confirmed",
            "record_day": "2022-08-26", "ex_day": "2022-08-29",
        }]
        jumps, unexplained, summary = a.scan_unexplained_jumps(nav_two_splits, div_event)
        self.assertEqual(summary["nav_jumps_total"], 2)
        self.assertEqual(summary["nav_jumps_matched"], 0)
        self.assertEqual(summary["nav_jumps_unexplained"], 2)
        self.assertEqual(summary["conflict_count"], 1)
        self.assertEqual(summary["conflicts"][0]["reason"], "action_type_mismatch")
        self.assertEqual(summary["conflicts"][0]["day"], "2022-08-29")
        self.assertEqual(len(summary["unmatched"]["nav_jumps"]), 2)
        self.assertEqual(len(summary["unmatched"]["events"]), 1)
        self.assertEqual(len(unexplained), 2)
        self.assertTrue(all(not j["matched"] for j in jumps))

        # A single split event with record_day=2022-08-26 & ex_day=2022-08-29 can ONLY match ONE jump
        # (its single effective NAV date 2022-08-26), NEVER both!
        split_event = [{
            "code": "510500", "action_type": "split", "kind": "split", "status": "confirmed",
            "record_day": "2022-08-26", "ex_day": "2022-08-29", "ratio": 2.0,
        }]
        _, _, summary_split = a.scan_unexplained_jumps(nav_two_splits, split_event)
        self.assertEqual(summary_split["nav_jumps_matched"], 1)
        self.assertEqual(summary_split["nav_jumps_unexplained"], 1)
        self.assertEqual(summary_split["unmatched"]["nav_jumps"][0]["day"], "2022-08-29")

        # Reverse type mismatch: a split event must NOT match a cash-dividend NAV residual jump.
        nav_div = [
            {"code": "510300", "day": "2024-06-17", "unit_nav": 4.0400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-18", "unit_nav": 3.9400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-19", "unit_nav": 3.9800, "cum_nav": 4.0800},
        ]
        wrong_split = [{
            "code": "510300", "action_type": "split", "kind": "split", "status": "confirmed",
            "conversion_day": "2024-06-18", "ratio": 2.0,
        }]
        _, _, summary_rev = a.scan_unexplained_jumps(nav_div, wrong_split)
        self.assertEqual(summary_rev["nav_jumps_matched"], 0)
        self.assertEqual(summary_rev["conflict_count"], 1)
        self.assertEqual(summary_rev["conflicts"][0]["reason"], "action_type_mismatch")

        # Direction mismatch: a consolidation/merge (ratio < 1) must NOT match a 2x split jump.
        wrong_merge = [{
            "code": "510500", "action_type": "split", "kind": "consolidation", "status": "confirmed",
            "conversion_day": "2022-08-26", "ratio": 0.5,
        }]
        _, _, summary_dir = a.scan_unexplained_jumps(nav_two_splits[:2], wrong_merge)
        self.assertEqual(summary_dir["nav_jumps_matched"], 0)
        self.assertEqual(summary_dir["conflict_count"], 1)
        self.assertEqual(summary_dir["conflicts"][0]["reason"], "split_direction_mismatch")

        # Confirmed dividend must NEVER suppress a shares_ratio_jump.
        units_jump = [
            {"code": "510300", "day": "2024-06-17", "shares": 100_000_000},
            {"code": "510300", "day": "2024-06-18", "shares": 220_000_000},
        ]
        good_div = [{
            "code": "510300", "action_type": "dividend", "status": "confirmed",
            "record_day": "2024-06-17", "ex_day": "2024-06-18",
        }]
        _, unexp_sh, summary_sh = a.scan_unexplained_jumps(nav_div, good_div, units_rows=units_jump)
        self.assertEqual(summary_sh["nav_jumps_matched"], 1)
        self.assertEqual(len(unexp_sh), 1)
        self.assertEqual(unexp_sh[0]["signal_type"], "shares_ratio_jump")

    def test_reverse_jump_scan_duplicates_conflicts_unmatched_and_shares_caveat(self):
        nav_div = [
            {"code": "510300", "day": "2024-06-17", "unit_nav": 4.0400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-18", "unit_nav": 3.9400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-19", "unit_nav": 3.9800, "cum_nav": 4.0800},
        ]
        # Two competing duplicate dividend events for the same jump -> rejected, preserved in duplicates & conflicts.
        dup_events = [
            {"code": "510300", "action_type": "dividend", "status": "confirmed",
             "record_day": "2024-06-17", "ex_day": "2024-06-18"},
            {"code": "510300", "action_type": "dividend", "status": "confirmed",
             "record_day": "2024-06-17", "ex_day": "2024-06-18"},
        ]
        _, _, s_dup = a.scan_unexplained_jumps(nav_div, dup_events)
        self.assertEqual(s_dup["nav_jumps_matched"], 0)
        self.assertEqual(s_dup["nav_jumps_unexplained"], 1)
        self.assertEqual(s_dup["duplicate_count"], 1)
        self.assertEqual(s_dup["duplicates"][0]["reason"], "duplicate_confirmed_events_same_key")
        self.assertEqual(s_dup["conflict_count"], 1)
        self.assertEqual(s_dup["conflicts"][0]["reason"], "multiple_events_competing_for_single_jump")
        self.assertEqual(len(s_dup["unmatched"]["events"]), 2)

        # Unmatched confirmed event on a day without any NAV jump is explicitly reported.
        extra_event = [
            {"code": "510300", "action_type": "dividend", "status": "confirmed",
             "record_day": "2024-06-17", "ex_day": "2024-06-18"},
            {"code": "510300", "action_type": "dividend", "status": "confirmed",
             "record_day": "2024-06-18", "ex_day": "2024-06-19"},
        ]
        _, _, s_extra = a.scan_unexplained_jumps(nav_div, extra_event)
        self.assertEqual(s_extra["nav_jumps_matched"], 1)
        self.assertEqual(s_extra["confirmed_events_matched"], 1)
        self.assertEqual(s_extra["confirmed_events_unmatched"], 1)
        self.assertEqual(s_extra["unmatched"]["events"][0]["effective_day"], "2024-06-19")

        # Same-day cross-type conflict (dividend + split on same day) is flagged and not silently matched.
        cross_events = [
            {"code": "510300", "action_type": "dividend", "status": "confirmed", "ex_day": "2024-06-18"},
            {"code": "510300", "action_type": "split", "status": "confirmed", "conversion_day": "2024-06-18"},
        ]
        _, _, s_cross = a.scan_unexplained_jumps(nav_div, cross_events)
        self.assertEqual(s_cross["nav_jumps_matched"], 0)
        self.assertEqual(s_cross["conflict_count"], 1)
        self.assertEqual(s_cross["conflicts"][0]["reason"], "same_day_cross_type_events")

        # Clean positive 1-to-1 control: dividend + split + merge match 3/3 uniquely with 0 conflicts/duplicates.
        nav_mixed = [
            {"code": "510300", "day": "2024-06-17", "unit_nav": 4.0400, "cum_nav": 4.0400},
            {"code": "510300", "day": "2024-06-18", "unit_nav": 3.9400, "cum_nav": 4.0400},
            {"code": "512480", "day": "2026-07-01", "unit_nav": 2.0000, "cum_nav": 2.0000},
            {"code": "512480", "day": "2026-07-02", "unit_nav": 1.0000, "cum_nav": 2.0000},
            {"code": "512100", "day": "2022-09-01", "unit_nav": 1.0000, "cum_nav": 1.0000},
            {"code": "512100", "day": "2022-09-02", "unit_nav": 2.5000, "cum_nav": 1.0000},
        ]
        events_mixed = [
            {"code": "510300", "action_type": "dividend", "status": "confirmed",
             "record_day": "2024-06-17", "ex_day": "2024-06-18"},
            {"code": "512480", "action_type": "split", "kind": "split", "status": "confirmed",
             "record_day": "2026-07-02", "ex_day": "2026-07-03", "ratio": 2.0},
            {"code": "512100", "action_type": "merge", "kind": "consolidation", "status": "confirmed",
             "record_day": "2022-09-01", "conversion_day": "2022-09-02", "ratio": 0.4},
        ]
        _, unexp_ok, s_ok = a.scan_unexplained_jumps(nav_mixed, events_mixed)
        self.assertEqual(s_ok["nav_jumps_total"], 3)
        self.assertEqual(s_ok["nav_jumps_matched"], 3)
        self.assertEqual(s_ok["nav_jumps_unexplained"], 0)
        self.assertEqual(s_ok["unmatched_count"], 0)
        self.assertEqual(s_ok["conflict_count"], 0)
        self.assertEqual(s_ok["duplicate_count"], 0)
        self.assertEqual(unexp_ok, [])
        self.assertFalse(s_ok["no_nav_jump_proves_shares_cause"])
        self.assertIn("不能直接证明份额变动原因", s_ok["no_nav_jump_shares_note"])

        # Non-NAV-jump shares jump must explicitly state it cannot directly prove the cause.
        units_no_nav = [
            {"code": "510300", "day": "2024-06-18", "shares": 100_000_000},
            {"code": "510300", "day": "2024-06-19", "shares": 210_000_000},
        ]
        _, unexp_sn, s_sn = a.scan_unexplained_jumps(nav_div, [events_mixed[0]], units_rows=units_no_nav)
        self.assertEqual(s_sn["shares_ratio_unexplained_no_nav_jump"], 1)
        self.assertEqual(unexp_sn[0]["triage_category"], "shares_jump_no_nav_jump_pending_review")
        self.assertIn("不能直接证明份额变动原因", unexp_sn[0]["triage_note"])
