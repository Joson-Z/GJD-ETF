import json
import sqlite3
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest.mock import patch

from etf_monitor import policy, qq, rolling_units as units
from etf_monitor.calendar import TradingCalendar
from etf_monitor.core import Settings


DAY = date(2026, 11, 27)
EARLY = datetime(2026, 11, 27, 13)
LATE = datetime(2026, 11, 30, 9)
GOV = "https://www.gov.cn/yaowen/liebiao/202611/content_7087445.htm"
REP = "https://www.csrc.gov.cn/csrc/c100028/c7673432/content.shtml"
NEXT = "https://www.csrc.gov.cn/csrc/c100028/c7673674/content.shtml"
MEETING = "11月27日，李强主持召开国务院常务会议。"
MEASURE = "会议指出，中央汇金公司要进一步优化类平准基金功能，提供充足流动性保障。"


def article(url=GOV, body=None, published="2026-11-27T12:25", seen="2026-11-27T12:26", links=()):
    return dict(url=url, title="国务院常务会议", body=body or [MEETING, MEASURE],
                published=published, seen=seen, links=links)


class PolicyTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT);"
                              "CREATE TABLE trade_days(day TEXT PRIMARY KEY);")
        self.calendar = TradingCalendar(self.db, Settings.load("monitor.toml", ":memory:"))

    def seed_units(self):
        for sample in units.registry():
            for day, count, seen in [("2026-11-26", 100, "2026-11-27T08:00"),
                                     ("2026-11-27", 110 if sample["role"] == "named" else 102,
                                      "2026-11-30T08:30")]:
                self.db.execute("INSERT INTO metadata VALUES (?,?)",
                                (f"{units.PREFIX}{day}:{sample['code']}", json.dumps([count, seen])))

    def test_publisher_reprint_and_independent_followup(self):
        a = policy.classify(article(body=[MEETING, MEASURE * 5]))
        copy = policy.classify(article(REP, ["新华社北京11月27日电 国务院总理" + MEETING, MEASURE * 5]))
        independent = policy.classify(article(NEXT, ["11月27日，中国证监会召开会议传达学习贯彻国务院常务会议精神。",
                                                      MEASURE, "会议提出用好用足两项结构性货币政策工具。"]))
        key = policy.save(self.db, copy)
        self.assertEqual(policy.save(self.db, a), key)
        self.assertEqual(policy.save(self.db, copy), key)
        self.assertNotEqual(policy.save(self.db, independent), key)
        self.db.commit()
        self.assertEqual(len(policy.entries(self.db)), 2)
        self.assertEqual(independent["kind"], "落实进展")
        distinct = policy.classify(article("https://www.gov.cn/zhengce/202611/content_123.htm",
                                           [MEETING, MEASURE, "中央汇金公司应扩大股票回购增持再贷款。" * 5]))
        self.assertFalse(policy.same_event(a, distinct))

    def test_bond_swap_facility_not_classified_as_equity_measure(self):
        bond_swap = article(
            "https://www.pbc.gov.cn/zhengcehuobisi/2026102617000012345/index.html",
            ["中国人民银行决定设立债市非银大额赎回互换便利，面向符合条件的证券基金保险公司开展操作。"],
        )
        bond_swap["title"] = "中国人民银行设立债市非银大额赎回互换便利"
        self.assertIsNone(policy.classify(bond_swap))
        bond_swap["body"] = ["中国人民银行决定设立互换便利，面向符合条件的证券基金保险公司开展操作。"]
        self.assertIsNone(policy.classify(bond_swap))
        bond_swap["body"].append("继续实施证券基金保险公司互换便利（SFISF）。")
        self.assertIn("证券基金保险公司互换便利", policy.classify(bond_swap)["measure"])

        equity_swap = article(
            "https://www.pbc.gov.cn/zhengcehuobisi/2026110317000012345/index.html",
            ["中国人民银行决定继续实施证券基金保险公司互换便利（SFISF）操作，支持资本市场稳定发展。"],
        )
        equity_swap["title"] = "证券、基金、保险公司互换便利（SFISF）操作公告"
        classified = policy.classify(equity_swap)
        self.assertIsNotNone(classified)
        self.assertIn("互换便利", classified["measure"])

    def test_body_filter_and_liquidity_label(self):
        self.assertIsNone(policy.classify(article(body=["市场人士建议" + MEASURE])))
        self.assertIsNone(policy.classify(article(body=["中央汇金今日出席活动。"])))
        operation = article("https://www.pbc.gov.cn/zhengcehuobisi/2026112708520656646/index.html",
                            ["2026年11月27日中国人民银行开展了7940亿元隔夜逆回购操作。"])
        operation["title"] = "公开市场业务交易公告"
        self.assertEqual(policy.classify(operation)["kind"], "已实施流动性操作")

    def test_strict_cutoffs_and_one_update_across_subsequent_reports(self):
        self.seed_units()
        imported = policy.classify(article(seen="2026-11-27T13:02"))
        policy.save(self.db, imported)
        self.assertFalse(policy.available(imported, EARLY))
        self.assertTrue(policy.available(imported, EARLY, reconstruct=True))
        early = datetime(2026, 11, 27, 15)
        first, _, markers = policy.briefing(self.db, self.calendar, early, mode="push")
        self.assertIn("同日份额待公布", "\n".join(first))
        policy.mark_reported(self.db, markers, early)
        self.db.commit()
        _, _, markers = policy.briefing(self.db, self.calendar, early, mode="push")
        self.assertFalse(markers)
        first, detail, markers = policy.briefing(self.db, self.calendar, LATE, mode="push")
        self.assertIn("份额更新", first[1])
        self.assertIn("3/3 有效样本扩份", first[2])
        self.assertIn("+8.00 个百分点", first[3])
        self.assertIn("申赎方未知", first[3])
        self.assertIn("稳市证据归档", detail[0])
        policy.mark_reported(self.db, markers, LATE)
        self.db.commit()
        first, _, markers = policy.briefing(self.db, self.calendar, LATE, mode="push")
        self.assertFalse(markers)
        self.assertIn("最近份额线索", first[1])

    def test_weekend_and_group_availability(self):
        saturday = date(2026, 11, 28)
        event = policy.classify(article(body=["11月28日，李强主持召开国务院常务会议。", MEASURE],
                                        published="2026-11-28T14:00", seen="2026-11-28T15:00"))
        policy.save(self.db, event)
        first, _, _ = policy.briefing(self.db, self.calendar, LATE)
        self.assertIn("下一交易日 2026-11-30", "\n".join(first))
        early = datetime(2025, 8, 30, 16)
        candidates = units.eligible(units.registry(), early.date(), early)
        self.assertIn("159919", [s["code"] for s in candidates])
        self.assertNotIn("510300", [s["code"] for s in candidates])
        self.assertNotIn("510320", [s["code"] for s in candidates])

    def test_zero_missing_and_split_only_exclude_affected_products(self):
        selected = [s.copy() for s in units.registry() if s["index"] == "沪深300"]
        selected[0]["unit_changes"] = [str(DAY)]
        prior = date(2026, 11, 26)
        records = {(str(prior), selected[0]["code"]): 100, (str(DAY), selected[0]["code"]): 300,
                   (str(prior), selected[1]["code"]): 100, (str(DAY), selected[1]["code"]): 120,
                   (str(prior), selected[2]["code"]): 0,
                   (str(DAY), selected[2]["code"]): 110,
                   (str(prior), selected[3]["code"]): 100, (str(DAY), selected[3]["code"]): 105}
        result, detail, _, _ = units.compare(records, selected, "沪深300", prior, DAY)
        self.assertIn("+15.00 个百分点", result)
        self.assertIn("1/3有效", result)
        self.assertIn("拆分/合并", detail[0])
        self.assertIn("非正数", detail[2])
        del records[(str(DAY), selected[3]["code"])]
        result, detail, _, _ = units.compare(records, selected, "沪深300", prior, DAY)
        self.assertIn("暂不可比", result)
        self.assertIn("缺数", detail[-1])

    def test_failed_source_isolated_and_qq_excludes_archive(self):
        def read(url, since, limit):
            if url == policy.CSRC:
                raise ValueError("页面不可用")
            return ([(GOV, "国务院常务会议", str(DAY))], False) if url == policy.GOV_NEWS else ([], False)
        with patch.object(policy, "read_listing", side_effect=read), patch.object(
                policy, "official_article", return_value=article()):
            errors = policy.collect(self.db, EARLY, 2, 1)
        self.assertEqual(errors, ["证监会要闻 列表 ValueError"])
        self.assertEqual(len(policy.entries(self.db)), 1)
        content = qq.format_report("稳市踪迹\n份额待公布\n机构披露\n无\n稳市证据归档\n逐只数据")
        self.assertIn("【稳市踪迹】", content)
        self.assertNotIn("逐只数据", content)

    def test_november_27_evidence_package_reproduces_both_stages(self):
        snapshot = Path("ai-plan/稳市验收证据-2026-11-27.json")
        settings = self.calendar.settings
        early = datetime(2026, 11, 27, 12, 25)
        as_of = datetime(2026, 12, 2, 20, 47, 31)
        strict = policy.preview(self.db, settings, early, event_day=DAY, snapshot=snapshot)
        self.assertNotIn("政策部署｜国务院", strict)
        initial = policy.preview(self.db, settings, early, event_day=DAY, reconstruct=True,
                                 snapshot=snapshot)
        self.assertIn("政策部署｜国务院", initial)
        self.assertIn("同日份额待公布", initial)
        self.assertNotIn("落实进展｜证监会", initial)
        final = policy.preview(self.db, settings, as_of, event_day=DAY, previous=early,
                               reconstruct=True, snapshot=snapshot)
        self.assertEqual(final.count("份额更新｜国务院"), 1)
        for expected in ("510300 实名｜+15.345", "510310 实名｜+2.745", "159919 实名｜+2.376",
                         "+1.11 个百分点", "+8.49 个百分点", "+40.51 个百分点",
                         "转载：https://www.csrc.gov.cn/csrc/c100028/c7673432/content.shtml",
                         "关联国常会政策", "落实进展｜证监会"):
            self.assertIn(expected, final)
        self.assertEqual(self.db.execute("SELECT count(*) FROM metadata").fetchone()[0], 0)
