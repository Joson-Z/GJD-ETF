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
        plan = a.parse_change("510500", "拆分实施", "510500 份额拆分日：2022年8月26日。拆分比例为1.14539。")
        result = a.parse_change("510500", "拆分结果", "510500 份额拆分日（2022年8月26日）。拆分比例为1.14539。")
        events = a.resolve_changes([dict(plan, url="p", day="2022-08-23"), dict(result, url="r", day="2022-08-29")])
        a.match_changes(events, [dict(fhsp_date="2022-08-26", split_ratio=1.1454)])
        self.assertEqual(events[0]["ratio"], 1.14539)
        self.assertFalse(events[0]["ratio_exact_match"])
        self.assertIsNone(events[0]["ex_day"])
        self.assertIsNone(events[0]["available_at"])
        for day, ratio in [("2022-08-26", 1.1453), ("2022-08-29", 1.1454)]:
            with self.assertRaises(ValueError):
                a.match_changes(events, [dict(fhsp_date=day, split_ratio=ratio)])

    def test_halt_separate_from_reopening(self):
        plan = a.parse_change("512100", "份额合并", "512100 权益登记日：2022年9月1日。合并比例为0.36555。"
                              "份额合并日（2022年9月2日），本基金停牌")
        result = a.parse_change("512100", "份额合并结果", "512100 份额合并日（2022年9月2日）。合并比例为0.36555。"
                                "本基金2022年9月5日起恢复二级市场交易")
        event, = a.resolve_changes([dict(plan, url="p", day="2022-08-24"),
                                    dict(result, url="r", day="2022-09-05")])
        self.assertEqual((event["suspended_day"], event["resumption_day"]), ("2022-09-02", "2022-09-05"))
        self.assertIsNone(event["ex_day"])
        a.match_changes([event], [dict(fhsp_date="2022-09-02", split_ratio=0.3656)])
        self.assertEqual(event["ratio"], 0.36555)
