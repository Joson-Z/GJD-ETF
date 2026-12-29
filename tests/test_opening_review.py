"""Offline unit tests for tools/opening_review.py (zero network access)."""
from __future__ import annotations

import copy
import csv
import io
import json
import re
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest import mock

from tools import opening_review as rev
from tools.local_quotes import SOURCE_EASTMONEY, SOURCE_TENCENT, TZ_SHANGHAI

TRADE_DAY = "2026-12-29"


def _snap(
    symbol: str,
    quote_time: str,
    *,
    prev_close: float | None = 1.000,
    open_price: float | None = 1.000,
    last_price: float | None = 1.000,
    high: float | None = None,
    low: float | None = None,
    amount_yuan: float | None = 1.0e8,
    volume: float | None = 100000.0,
    source: str = SOURCE_EASTMONEY,
    captured_at: str | None = None,
    name: str = "",
    asset_type: str | None = None,
    suspended: bool = False,
    market_closed: bool = False,
    dual_check_status: str | None = None,
    alt_source: str | None = None,
    alt_open: float | None = None,
    alt_prev_close: float | None = None,
    market: str | None = None,
    secid: str | None = None,
    target_symbol: str | None = None,
    universe: rev.UniverseConfig | None = None,
    row_index: int = 1,
) -> rev.RawSnapshot:
    uni = universe or rev.load_universe()
    if high is None and open_price and last_price and open_price > 0 and last_price > 0:
        high = max(open_price, last_price)
    if low is None and open_price and last_price and open_price > 0 and last_price > 0:
        low = min(open_price, last_price)
    payload: dict[str, object] = {
        "symbol": symbol,
        "name": name,
        "asset_type": asset_type or "",
        "source": source,
        "quote_time": quote_time,
        "captured_at": captured_at or quote_time,
        "prev_close": prev_close,
        "open": open_price,
        "last_price": last_price,
        "high": high,
        "low": low,
        "amount_yuan": amount_yuan,
        "volume": volume,
        "suspended": suspended,
        "market_closed": market_closed,
        "dual_check_status": dual_check_status or "",
        "alt_source": alt_source or "",
        "alt_captured_at": (captured_at or quote_time) if alt_source else None,
        "alt_quote_time": quote_time if alt_source else None,
        "alt_open": alt_open,
        "alt_prev_close": alt_prev_close,
        "market": market or "",
        "secid": secid or "",
        "target_symbol": target_symbol or "",
    }
    return rev._record_from_mapping(payload, universe=uni, source_file="test://mem", row_index=row_index)


class OpeningReviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.universe = rev.load_universe()

    def test_universe_includes_required_indices_key_etfs_and_excludes_non_a_share_breadth(self) -> None:
        idx_syms = {s for s, _ in self.universe.indices}
        self.assertEqual(
            idx_syms,
            {"sh000001", "sz399001", "sz399006", "sh000300", "sh000688"},
        )
        key_syms = {s for s, _ in self.universe.key_etfs}
        self.assertEqual(
            key_syms,
            {"sh588170", "sh512480", "sh515980", "sh562500", "sh510300"},
        )
        excluded = {g.name: g.exclusion_reason for g in self.universe.groups if not g.included_in_a_share_breadth}
        self.assertIn("黄金", excluded)
        self.assertIn("标普500", excluded)
        self.assertIn("纳斯达克100", excluded)
        # A-share groups remain included
        included = {g.name for g in self.universe.groups if g.included_in_a_share_breadth}
        self.assertIn("半导体设备材料", included)
        self.assertIn("半导体", included)
        self.assertIn("人工智能", included)
        self.assertIn("机器人", included)
        self.assertIn("沪深300", included)

    def test_high_open_pullback_and_low_open_rally_and_excess_vs_510300(self) -> None:
        snaps = [
            # 588170: 高开回落 (open +1.00%, last +0.20%, high +1.50%)
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:56+08:00",
                prev_close=1.000, open_price=1.010, last_price=1.002, high=1.015, low=1.001,
                amount_yuan=3.2e8, universe=self.universe,
            ),
            # 515980: 低开走强 (open -1.00%, last +1.20%, high 1.013)
            _snap(
                "sh515980", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=1.000, open_price=0.990, last_price=1.012, high=1.013, low=0.989,
                amount_yuan=1.5e8, universe=self.universe,
            ),
            # 510300: 基准 (+0.50% vs prev_close, +0.30% vs open)
            _snap(
                "sh510300", f"{TRADE_DAY}T09:34:57+08:00",
                prev_close=4.000, open_price=4.008, last_price=4.020, high=4.024, low=4.005,
                amount_yuan=5.0e8, universe=self.universe,
            ),
        ]
        report = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY, target_slots=("09:35",)
        )
        inst = report["slots"]["09:35"]["instruments"]

        s588 = inst["sh588170"]
        self.assertTrue(s588["is_valid"])
        self.assertEqual(s588["delta_seconds"], 4)
        self.assertFalse(s588["is_exact_slot_time"])
        self.assertAlmostEqual(s588["open_change_pct"], 1.0, places=3)
        self.assertAlmostEqual(s588["change_pct"], 0.2, places=3)
        self.assertAlmostEqual(s588["from_open_pct"], (1.002 / 1.010 - 1) * 100, places=3)
        self.assertAlmostEqual(s588["from_high_pct"], (1.002 / 1.015 - 1) * 100, places=3)
        self.assertAlmostEqual(s588["excess_vs_510300_pp"], 0.2 - 0.5, places=3)
        self.assertEqual(s588["price_fact"], "高开回落")

        s515 = inst["sh515980"]
        self.assertTrue(s515["is_valid"])
        self.assertAlmostEqual(s515["open_change_pct"], -1.0, places=3)
        self.assertAlmostEqual(s515["change_pct"], 1.2, places=3)
        self.assertAlmostEqual(s515["from_open_pct"], (1.012 / 0.990 - 1) * 100, places=3)
        self.assertAlmostEqual(s515["excess_vs_510300_pp"], 1.2 - 0.5, places=3)
        self.assertEqual(s515["price_fact"], "低开走强")

    def test_missing_prev_close_suspended_and_missing_open_degrade_without_counting_zero(self) -> None:
        snaps = [
            # 无昨收
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=None, open_price=0.700, last_price=0.707, high=0.710, low=0.699,
                universe=self.universe,
            ),
            # 当日停牌 (open=0, amount=0)
            _snap(
                "sh512480", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.718, open_price=0.0, last_price=0.718, high=0.0, low=0.0, amount_yuan=0.0, volume=0.0,
                universe=self.universe,
            ),
            # 同板块半导体另一只正常：159995 (+2.00%) -> 板块中位数应为 +2.00%，绝不能把停牌的 512480 算作 0
            _snap(
                "sz159995", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=1.000, open_price=1.010, last_price=1.020, high=1.022, low=1.008,
                universe=self.universe,
            ),
            # 无开盘价但非停牌
            _snap(
                "sh562500", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.880, open_price=None, last_price=0.890, high=0.895, low=0.880, amount_yuan=None, volume=None,
                universe=self.universe,
            ),
            # 休市
            _snap(
                "sh515980", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.728, open_price=0.728, last_price=0.730, market_closed=True,
                universe=self.universe,
            ),
        ]
        report = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY, target_slots=("09:35",)
        )
        slot = report["slots"]["09:35"]
        inst = slot["instruments"]

        self.assertEqual(inst["sh588170"]["status"], "degraded")
        self.assertIn("missing_prev_close", inst["sh588170"]["reasons"])
        self.assertIsNone(inst["sh588170"]["open_change_pct"])
        self.assertIsNone(inst["sh588170"]["change_pct"])
        self.assertAlmostEqual(inst["sh588170"]["from_open_pct"], 1.0, places=3)

        self.assertEqual(inst["sh512480"]["status"], "degraded")
        self.assertIn("suspended", inst["sh512480"]["reasons"])
        self.assertIsNone(inst["sh512480"]["change_pct"])

        self.assertEqual(inst["sh562500"]["status"], "degraded")
        self.assertIn("missing_open", inst["sh562500"]["reasons"])
        self.assertIsNone(inst["sh562500"]["from_open_pct"])

        self.assertEqual(inst["sh515980"]["status"], "degraded")
        self.assertIn("market_closed", inst["sh515980"]["reasons"])

        # 部分板块缺数：半导体 2 只中 1 有效 (+2.00%)、1 停牌 -> valid=1/2, median=2.00 (非 1.00)
        semi = next(s for s in slot["sectors"] if s["group"] == "半导体")
        self.assertEqual(semi["status"], "partial")
        self.assertEqual(semi["valid_count"], 1)
        self.assertEqual(semi["total_count"], 2)
        self.assertAlmostEqual(semi["median_change_pct"], 2.0, places=3)

        # 半导体设备材料 1/1 降级 -> valid=0, median=None (绝不计零)
        equip = next(s for s in slot["sectors"] if s["group"] == "半导体设备材料")
        self.assertEqual(equip["status"], "missing")
        self.assertEqual(equip["valid_count"], 0)
        self.assertIsNone(equip["median_change_pct"])

    def test_dual_source_conflict_wrong_market_stale_and_cross_day(self) -> None:
        snaps = [
            # 双源开盘价冲突 (sh588170)
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.697, open_price=0.701, last_price=0.702, source=SOURCE_EASTMONEY,
                universe=self.universe, row_index=1,
            ),
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:56+08:00",
                prev_close=0.697, open_price=0.706, last_price=0.702, source=SOURCE_TENCENT,
                universe=self.universe, row_index=2,
            ),
            # 双源昨收冲突 (sh512480 via alt_prev_close)
            _snap(
                "sh512480", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.718, open_price=0.720, last_price=0.722,
                alt_source=SOURCE_TENCENT, alt_open=0.720, alt_prev_close=0.710,
                universe=self.universe, row_index=3,
            ),
            # 错市场：上海 ETF 误标为 sz
            _snap(
                "sz515980", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.728, open_price=0.730, last_price=0.735,
                universe=self.universe, row_index=4,
            ),
            # 错市场：指数缺显式市场前缀 000001
            _snap(
                "000001", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=3550.0, open_price=3552.0, last_price=3555.0, asset_type="index",
                universe=self.universe, row_index=5,
            ),
            # 错市场：深证成指误标为 sh399001
            _snap(
                "sh399001", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=10270.0, open_price=10280.0, last_price=10290.0, asset_type="index",
                universe=self.universe, row_index=6,
            ),
            # 过期：09:33:45 距 09:35:00 为 75s > 60s
            _snap(
                "sh562500", f"{TRADE_DAY}T09:33:45+08:00",
                prev_close=0.883, open_price=0.885, last_price=0.886,
                universe=self.universe, row_index=7,
            ),
            # 跨日：前一日快照
            _snap(
                "sh510300", "2026-12-28T09:34:58+08:00",
                prev_close=3.970, open_price=3.975, last_price=3.980,
                universe=self.universe, row_index=8,
            ),
        ]
        report = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY,
            target_slots=("09:35",), tolerance_seconds=60,
        )
        inst = report["slots"]["09:35"]["instruments"]

        self.assertIn("dual_source_conflict", inst["sh588170"]["reasons"])
        self.assertIn("dual_source_conflict", inst["sh512480"]["reasons"])
        self.assertIn("wrong_market", inst["sh515980"]["reasons"])
        self.assertIn("wrong_market", inst["sh000001"]["reasons"])
        self.assertIn("wrong_market", inst["sz399001"]["reasons"])
        self.assertIn("stale", inst["sh562500"]["reasons"])
        self.assertEqual(inst["sh562500"]["delta_seconds"], 75)
        self.assertIn("cross_day", inst["sh510300"]["reasons"])

        # Configurable tolerance: 90s accepts the 75s-lagged sh562500
        report_90 = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY,
            target_slots=("09:35",), tolerance_seconds=90,
        )
        self.assertTrue(report_90["slots"]["09:35"]["instruments"]["sh562500"]["is_valid"])

    def test_same_second_duplicates_dedup_deterministically_and_flag_conflicts(self) -> None:
        snaps = [
            # 同秒重复：同源、同开盘/昨收，累计成交额递增 -> 选较高成交额并记录 dedup
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=0.697, open_price=0.701, last_price=0.703, high=0.705, low=0.700,
                amount_yuan=2.0e8, captured_at=f"{TRADE_DAY}T09:34:58+08:00",
                universe=self.universe, row_index=1,
            ),
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=0.697, open_price=0.701, last_price=0.704, high=0.706, low=0.700,
                amount_yuan=2.1e8, captured_at=f"{TRADE_DAY}T09:34:59+08:00",
                universe=self.universe, row_index=2,
            ),
            # 同秒完全一致重复 -> 去重不降级
            _snap(
                "sh510300", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=3.971, open_price=3.977, last_price=3.980, amount_yuan=4.0e8,
                universe=self.universe, row_index=3,
            ),
            _snap(
                "sh510300", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=3.971, open_price=3.977, last_price=3.980, amount_yuan=4.0e8,
                universe=self.universe, row_index=4,
            ),
            # 同秒同源开盘价矛盾 -> 降级
            _snap(
                "sh512480", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=0.718, open_price=0.720, last_price=0.722, amount_yuan=1.0e8,
                universe=self.universe, row_index=5,
            ),
            _snap(
                "sh512480", f"{TRADE_DAY}T09:34:58+08:00",
                prev_close=0.718, open_price=0.725, last_price=0.722, amount_yuan=1.0e8,
                universe=self.universe, row_index=6,
            ),
        ]
        report = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY, target_slots=("09:35",)
        )
        inst = report["slots"]["09:35"]["instruments"]
        self.assertTrue(inst["sh588170"]["is_valid"])
        self.assertEqual(inst["sh588170"]["dedup_same_second_count"], 1)
        self.assertEqual(inst["sh588170"]["last_price"], 0.704)
        self.assertEqual(inst["sh588170"]["amount_yuan"], 2.1e8)

        self.assertTrue(inst["sh510300"]["is_valid"])
        self.assertEqual(inst["sh510300"]["dedup_same_second_count"], 1)

        self.assertEqual(inst["sh512480"]["status"], "degraded")
        self.assertIn("source_inconsistent", inst["sh512480"]["reasons"])

    def test_appending_later_snapshots_never_changes_earlier_slot_and_no_0937_backfill(self) -> None:
        # Step 1: only 09:34:55 snapshot for 588170 & 510300; NO snapshot for 512480 at 09:35
        early_snaps = [
            _snap(
                "sh588170", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=0.697, open_price=0.701, last_price=0.703, high=0.704, low=0.700,
                amount_yuan=3.0e8, universe=self.universe, row_index=1,
            ),
            _snap(
                "sh510300", f"{TRADE_DAY}T09:34:55+08:00",
                prev_close=3.971, open_price=3.977, last_price=3.982, high=3.985, low=3.976,
                amount_yuan=2.0e8, universe=self.universe, row_index=2,
            ),
        ]
        rep_before = rev.analyze_opening_review(
            early_snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY,
            target_slots=("09:35", "09:45", "10:00"),
        )
        slot_0935_before = copy.deepcopy(rep_before["slots"]["09:35"])

        # Step 2: append 09:37:00 (must NOT backfill 09:35!), 09:44:58 (with higher high & later conflict), and 09:59:58
        later_snaps = list(early_snaps) + [
            _snap(
                "sh512480", f"{TRADE_DAY}T09:37:00+08:00",
                prev_close=0.718, open_price=0.721, last_price=0.725, high=0.726, low=0.720,
                amount_yuan=0.5e8, universe=self.universe, row_index=3,
            ),
            _snap(
                "sh588170", f"{TRADE_DAY}T09:44:58+08:00",
                prev_close=0.697, open_price=0.701, last_price=0.698, high=0.715, low=0.696,
                amount_yuan=10.4e8, universe=self.universe, row_index=4,
            ),
            # Late dual-source conflict appearing ONLY at 09:44:59 must not retroactively poison 09:35
            _snap(
                "sh588170", f"{TRADE_DAY}T09:44:59+08:00",
                prev_close=0.697, open_price=0.709, last_price=0.698, source=SOURCE_TENCENT,
                amount_yuan=10.4e8, universe=self.universe, row_index=5,
            ),
            _snap(
                "sh510300", f"{TRADE_DAY}T09:59:58+08:00",
                prev_close=3.971, open_price=3.977, last_price=3.990, high=3.995, low=3.974,
                amount_yuan=6.5e8, universe=self.universe, row_index=6,
            ),
        ]
        rep_after = rev.analyze_opening_review(
            later_snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY,
            target_slots=("09:35", "09:45", "10:00"),
        )
        slot_0935_after = rep_after["slots"]["09:35"]

        # Strict point-in-time invariance
        self.assertEqual(slot_0935_before, slot_0935_after)
        # 09:37 did NOT backfill 09:35 for sh512480
        self.assertEqual(slot_0935_after["instruments"]["sh512480"]["status"], "missing")
        # 09:44 high (0.715) did NOT leak into 09:35 (0.704)
        self.assertEqual(slot_0935_after["instruments"]["sh588170"]["high"], 0.704)
        # 09:45 DOES detect the 09:44:59 dual-source conflict
        self.assertIn("dual_source_conflict", rep_after["slots"]["09:45"]["instruments"]["sh588170"]["reasons"])
        # Cumulative amount is never summed across slots
        self.assertEqual(rep_after["amount_aggregation_policy"], "point_in_time_cumulative_no_cross_slot_sum")

    def test_a_share_breadth_excludes_gold_overseas_and_does_not_count_duplicate_index_etfs_as_breadth(self) -> None:
        snaps = [
            # 沪深300 has 3 ETFs all up -> counts as ONLY 1 A-share group up, not 3!
            _snap("sh510300", f"{TRADE_DAY}T09:34:56+08:00", prev_close=4.0, open_price=4.01, last_price=4.04, universe=self.universe),
            _snap("sh510310", f"{TRADE_DAY}T09:34:56+08:00", prev_close=4.0, open_price=4.01, last_price=4.03, universe=self.universe),
            _snap("sz159919", f"{TRADE_DAY}T09:34:56+08:00", prev_close=4.0, open_price=4.01, last_price=4.05, universe=self.universe),
            # 黄金 + 标普500 + 纳斯达克100 all strongly up -> MUST NOT be counted in A-share breadth!
            _snap("sh518880", f"{TRADE_DAY}T09:34:56+08:00", prev_close=7.0, open_price=7.1, last_price=7.2, universe=self.universe),
            _snap("sh513500", f"{TRADE_DAY}T09:34:56+08:00", prev_close=2.5, open_price=2.55, last_price=2.6, universe=self.universe),
            _snap("sh513100", f"{TRADE_DAY}T09:34:56+08:00", prev_close=1.5, open_price=1.55, last_price=1.6, universe=self.universe),
        ]
        report = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY, target_slots=("09:35",)
        )
        breadth = report["slots"]["09:35"]["breadth"]
        self.assertEqual(breadth["valid_groups"], 1)
        self.assertEqual(breadth["up_groups"], 1)
        self.assertEqual(breadth["down_groups"], 0)
        excl_names = {e["group"] for e in breadth["excluded_groups"]}
        self.assertTrue({"黄金", "标普500", "纳斯达克100"}.issubset(excl_names))

    def test_legacy_csv_replay_verifies_588170_and_missing_slots_without_backfill(self) -> None:
        # Self-contained inline fixture matching data/open-review/20261229-094458.csv schema
        csv_text = (
            '"证券","名称","类别","昨收","开盘","开盘涨跌幅","09:37涨跌幅","09:38涨跌幅","09:43涨跌幅",'
            '"最新时间(北京时间)","最新价","最新涨跌幅","最高","最低","成交额(亿元)","来源","腾讯开盘与昨收核对"\n'
            '"sh588170","科创半导体ETF华夏","半导体设备材料","0.697","0.701","0.57%","0.72%","0.72%","0.57%",'
            '"2026-12-29T09:44:58+08:00","0.698","0.14%","0.707","0.698","10.428","tencent_fallback","一致"\n'
            '"sh510300","沪深300ETF华泰柏瑞","沪深300","3.971","3.977","0.15%","0.38%","0.33%","0.23%",'
            '"2026-12-29T09:44:58+08:00","3.976","0.13%","3.993","3.974","4.393","tencent_fallback","一致"\n'
            '"sh000001","上证指数","指数","3553.67","3554.26","0.02%","0.11%","0.09%","0.01%",'
            '"2026-12-29T09:44:57+08:00","3550.96","-0.08%","3561.98","3550.96","896.109","tencent_fallback","一致"\n'
            '"sz002366","融发核电","个股","5.23","5.16","-1.34%","1.15%","1.72%","1.34%",'
            '"2026-12-29T09:44:57+08:00","5.29","1.15%","5.35","5.12","1.348","tencent_fallback","一致"\n'
        )
        with tempfile.TemporaryDirectory() as td:
            csv_file = Path(td) / "sample-094458.csv"
            csv_file.write_text(csv_text, encoding="utf-8")
            snaps, loaded = rev.load_snapshots_from_paths([csv_file], universe=self.universe)
            self.assertEqual(len(loaded), 1)
            report = rev.analyze_opening_review(
                snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY,
                target_slots=("09:35", "09:45", "10:00"),
            )

        # 09:35 must be missing (09:37/09:44 NEVER backfill 09:35, 09:44 high/low NEVER leak to 09:35)
        s0935 = report["slots"]["09:35"]["instruments"]["sh588170"]
        self.assertEqual(s0935["status"], "missing")
        self.assertIsNone(s0935["high"])
        self.assertIsNone(s0935["low"])
        self.assertIsNone(s0935["last_price"])

        # The quote is preserved for review, but its receipt time is unknown.
        s0945 = report["slots"]["09:45"]["instruments"]["sh588170"]
        self.assertFalse(s0945["is_valid"])
        self.assertIn("unknown_receipt", s0945["reasons"])
        self.assertIsNone(s0945["captured_at"])
        self.assertEqual(report["slots"]["09:45"]["breadth"]["valid_groups"], 0)
        self.assertEqual(s0945["quote_time"], "2026-12-29T09:44:58+08:00")
        self.assertEqual(s0945["delta_seconds"], 2)
        self.assertFalse(s0945["is_exact_slot_time"])
        self.assertAlmostEqual(s0945["prev_close"], 0.697, places=4)
        self.assertAlmostEqual(s0945["open"], 0.701, places=4)
        self.assertAlmostEqual(s0945["last_price"], 0.698, places=4)
        for field in ("change_pct", "from_open_pct", "from_high_pct", "open_change_pct", "excess_vs_510300_pp"):
            self.assertIsNone(s0945[field])

        # 10:00 degrades as stale (09:44:58 is 902s before 10:00:00 > 60s)
        s1000 = report["slots"]["10:00"]["instruments"]["sh588170"]
        self.assertEqual(s1000["status"], "degraded")
        self.assertIn("stale", s1000["reasons"])
        self.assertEqual(s1000["delta_seconds"], 902)

        # Untracked stock sz002366 does not enter A-share sector breadth
        self.assertIn("sz002366", report["untracked_ignored_symbols"])
        self.assertEqual(report["active_slot"], "09:45")

    def _capture_at(self, primary, alt=None, *, same_source=False, conflict=False):
        def stamp(s):
            return datetime.fromisoformat(f"{TRADE_DAY}T{s}+08:00")

        class Clock(datetime):
            current = stamp("09:44:59")

            @classmethod
            def now(cls, tz=None):
                return cls.current

        row = dict(quote_time=stamp("09:44:58").isoformat(), prev_close=0.697, open=0.701,
                   last_price=0.698, high=0.707, low=0.698, amount_yuan=1e8,
                   source=SOURCE_TENCENT if same_source else SOURCE_EASTMONEY)

        def fetch(*args, **kwargs):
            Clock.current = stamp(primary)
            return {"sh588170": row}

        def alternate(*args):
            if alt == "failed":
                raise TimeoutError
            Clock.current = stamp(alt)
            return {"sh588170": dict(row, source=SOURCE_TENCENT, open=0.702 if conflict else row["open"])}, 1

        client = mock.Mock(fetch=fetch, _fetch_tencent_batch=alternate)
        with tempfile.TemporaryDirectory() as td, mock.patch.object(rev, "datetime", Clock):
            snaps, path = rev.capture_once(universe=self.universe, out_path=Path(td) / "quotes.jsonl",
                                           client=client, verify_dual_source=alt is not None)
            raw = json.loads(path.read_text(encoding="utf-8"))
            replay, _ = rev.load_snapshots_from_paths([path], universe=self.universe)
            self.assertEqual(snaps[0].captured_at, replay[0].captured_at)
            report = rev.analyze_opening_review(replay, mode="replay", universe=self.universe,
                                                 trade_day=TRADE_DAY, target_slots=("09:45",))
        return raw, report["slots"]["09:45"]["instruments"]["sh588170"]

    def test_primary_receipt_cutoff_including_subseconds(self):
        for received, expected in [("09:45:03", False), ("09:45:00.500000", False), ("09:45:00", True)]:
            with self.subTest(received=received):
                raw, item = self._capture_at(received)
                self.assertEqual(item["is_valid"], expected)
                self.assertEqual(raw["captured_at"], f"{TRADE_DAY}T{received}+08:00")
                self.assertEqual(raw["requested_at"], f"{TRADE_DAY}T09:44:59+08:00")
                if not expected:
                    self.assertIsNone(item["last_price"])

    def test_check_source_must_be_timely_and_independent(self):
        for alt, fallback, conflict, status in [
            ("09:45:00.500000", False, True, "unverified"),
            ("09:45:00", False, False, "verified"),
            ("09:45:00", False, True, "conflict"),
            ("failed", False, False, "unverified"),
            ("09:45:00", True, False, "unverified"),
        ]:
            with self.subTest(alt=alt, fallback=fallback, conflict=conflict):
                raw, item = self._capture_at("09:44:59.500000", alt, same_source=fallback, conflict=conflict)
                self.assertEqual(item["is_valid"], status != "conflict")
                self.assertEqual(item["dual_check_status"], status)
                self.assertEqual(len(item["sources_checked"]), 1 if status == "unverified" else 2)
                if alt != "failed":
                    self.assertEqual(raw["alt_captured_at"], f"{TRADE_DAY}T{alt}+08:00")
                if status == "unverified":
                    self.assertIsNone(item["alt_captured_at"])

    def test_missing_or_invalid_receipt_excluded_from_all_outputs(self):
        row = dict(symbol="sh588170", quote_time=f"{TRADE_DAY}T09:44:58+08:00", prev_close=0.697,
                   open=0.701, last_price=0.698, high=0.707, low=0.698, source=SOURCE_EASTMONEY)
        for ext in ("csv", "jsonl"):
            for receipt in (None, "", "bad", TRADE_DAY):
                with self.subTest(ext=ext, receipt=receipt), tempfile.TemporaryDirectory() as td:
                    path = Path(td) / f"in.{ext}"
                    data = row if receipt is None else dict(row, captured_at=receipt)
                    if ext == "csv":
                        with path.open("w", encoding="utf-8", newline="") as fh:
                            writer = csv.DictWriter(fh, fieldnames=list(data))
                            writer.writeheader()
                            writer.writerow(data)
                    else:
                        path.write_text(json.dumps(data), encoding="utf-8")
                    snaps, _ = rev.load_snapshots_from_paths([path], universe=self.universe)
                    report = rev.analyze_opening_review(snaps, mode="replay", universe=self.universe,
                                                         trade_day=TRADE_DAY, target_slots=("09:45",))
                    rev.write_outputs(report, Path(td))
                    js = json.loads((Path(td) / "opening.json").read_text(encoding="utf-8"))
                    slot = js["slots"]["09:45"]
                    self.assertEqual(slot["counts"]["valid"], 0)
                    self.assertEqual(slot["breadth"]["valid_groups"], 0)
                    item = slot["instruments"]["sh588170"]
                    self.assertIn("unknown_receipt", item["reasons"])
                    self.assertIsNone(item["change_pct"])
                    with (Path(td) / "opening.csv").open(encoding="utf-8", newline="") as fh:
                        record = next(r for r in csv.DictReader(fh) if r["symbol"] == "sh588170")
                    self.assertEqual(record["quote_time"], row["quote_time"])
                    self.assertEqual(record["captured_at"], "")
                    self.assertEqual(record["change_pct"], "")
                    self.assertIn("unknown_receipt", record["reasons"])
                    self.assertIn("接收时间未知", (Path(td) / "opening.html").read_text(encoding="utf-8"))

    def test_unknown_receipt_never_overrides_valid_sample(self):
        earlier = _snap("sh588170", f"{TRADE_DAY}T09:44:55+08:00", universe=self.universe)
        later = _snap("sh588170", f"{TRADE_DAY}T09:44:58+08:00", open_price=2, universe=self.universe)
        later.captured_at = None
        report = rev.analyze_opening_review([earlier, later], mode="replay", universe=self.universe,
                                             trade_day=TRADE_DAY, target_slots=("09:45",))
        item = report["slots"]["09:45"]["instruments"]["sh588170"]
        self.assertTrue(item["is_valid"])
        self.assertEqual(item["quote_time"], earlier.quote_time.isoformat())

    def test_demo_cli_generates_json_csv_html_offline_with_zero_external_refs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td) / "demo-out"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = rev.main(["--demo", "--out-dir", str(out_dir)])
            self.assertEqual(rc, 0)

            json_path = out_dir / "opening.json"
            csv_path = out_dir / "opening.csv"
            html_path = out_dir / "opening.html"
            self.assertTrue(json_path.is_file())
            self.assertTrue(csv_path.is_file())
            self.assertTrue(html_path.is_file())

            data = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertEqual(data["mode"], "demo")
            self.assertEqual(data["target_slots"], ["09:35", "09:45", "10:00"])
            self.assertEqual(len(data["slots"]["10:00"]["indices"]), 5)
            self.assertEqual(len(data["slots"]["10:00"]["key_etfs"]), 5)

            # CSV sanity
            with csv_path.open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual(len(rows), 3 * len(self.universe.all_tracked_symbols))
            self.assertTrue(all(r["target_slot"] in ("09:35", "09:45", "10:00") for r in rows))

            # HTML static safety: zero http/https links, zero trade commands or national team claims
            html_text = html_path.read_text(encoding="utf-8")
            self.assertIsNone(re.search(r'https?://', html_text, re.IGNORECASE))
            self.assertIn("Content-Security-Policy", html_text)
            self.assertIn("588170", html_text)
            self.assertIn("展开原始时间、来源与计算式", html_text)
            self.assertIn("不推断国家队买卖", html_text)
            self.assertNotIn("建议买入", html_text)
            self.assertNotIn("国家队护盘", html_text)

    def test_capture_once_offline_mock_writes_raw_jsonl_and_replays_offline(self) -> None:
        fake_quotes = {
            "sh000001": {
                "code": "000001", "name": "上证指数", "last_price": 3555.0, "open": 3554.0,
                "prev_close": 3553.0, "high": 3560.0, "low": 3550.0, "amount_yuan": 8.0e10,
                "volume_lots": 1000000, "quote_time": "2026-12-29T09:34:57+08:00", "source": SOURCE_EASTMONEY,
            },
            "sh588170": {
                "code": "588170", "name": "科创半导体ETF", "last_price": 0.703, "open": 0.701,
                "prev_close": 0.697, "high": 0.705, "low": 0.700, "amount_yuan": 3.5e8,
                "volume_lots": 500000, "quote_time": "2026-12-29T09:34:58+08:00", "source": SOURCE_EASTMONEY,
            },
            "sh510300": {
                "code": "510300", "name": "沪深300ETF", "last_price": 3.980, "open": 3.977,
                "prev_close": 3.971, "high": 3.985, "low": 3.975, "amount_yuan": 2.2e8,
                "volume_lots": 550000, "quote_time": "2026-12-29T09:34:58+08:00", "source": SOURCE_EASTMONEY,
            },
        }
        fake_client = mock.MagicMock()
        fake_client.fetch.return_value = fake_quotes

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.fromisoformat("2026-12-29T09:34:59.500000+08:00")

        with tempfile.TemporaryDirectory() as td, mock.patch.object(rev, "datetime", FixedClock):
            snap_out = Path(td) / "raw.jsonl"
            snaps, saved = rev.capture_once(
                universe=self.universe,
                out_path=snap_out,
                client=fake_client,
                now=datetime.fromisoformat("2026-12-29T09:34:59+08:00"),
            )
            self.assertEqual(saved, snap_out)
            self.assertTrue(snap_out.is_file())
            self.assertEqual(len(snaps), 3)

            # Independent offline replay from saved JSONL
            replay_out = Path(td) / "replay"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = rev.main(["--replay", str(snap_out), "--out-dir", str(replay_out)])
            self.assertEqual(rc, 0)
            rep = json.loads((replay_out / "opening.json").read_text(encoding="utf-8"))
            self.assertEqual(rep["mode"], "replay")
            self.assertTrue(rep["slots"]["09:35"]["instruments"]["sh588170"]["is_valid"])
            self.assertEqual(rep["slots"]["09:35"]["instruments"]["sh588170"]["delta_seconds"], 2)
            item = rep["slots"]["09:35"]["instruments"]["sh588170"]
            self.assertEqual(item["captured_at"], FixedClock.now().isoformat())
            self.assertEqual(item["requested_at"], "2026-12-29T09:34:59+08:00")
            self.assertIn(item["captured_at"], (replay_out / "opening.html").read_text(encoding="utf-8"))
            with (replay_out / "opening.csv").open(encoding="utf-8", newline="") as fh:
                record = next(r for r in csv.DictReader(fh) if r["symbol"] == "sh588170")
            self.assertEqual(record["captured_at"], item["captured_at"])

    def test_capture_once_refuses_overwrite_and_default_path_avoids_same_second_collision(self) -> None:
        fake_quotes = {
            "sh588170": {
                "code": "588170", "name": "科创半导体ETF", "last_price": 0.703, "open": 0.701,
                "prev_close": 0.697, "high": 0.705, "low": 0.700, "amount_yuan": 3.5e8,
                "volume_lots": 500000, "quote_time": f"{TRADE_DAY}T09:34:58+08:00", "source": SOURCE_EASTMONEY,
            },
        }
        fake_client = mock.MagicMock()
        fake_client.fetch.return_value = fake_quotes

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.fromisoformat(f"{TRADE_DAY}T09:34:59.250000+08:00")

        with tempfile.TemporaryDirectory() as td, mock.patch.object(rev, "datetime", FixedClock):
            existing = Path(td) / "20261229-0935-093459.jsonl"
            existing.write_text('{"sentinel": 1}\n', encoding="utf-8")
            with self.assertRaises(FileExistsError):
                rev.capture_once(universe=self.universe, out_path=existing, client=fake_client)
            # Refuses overwrite before issuing any network/client fetch
            fake_client.fetch.assert_not_called()
            self.assertEqual(existing.read_text(encoding="utf-8"), '{"sentinel": 1}\n')

            # Default auto-naming avoids collision even within the exact same microsecond
            out_dir = Path(td) / "auto-out"
            with mock.patch.object(rev, "LocalQuoteClient", return_value=fake_client):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    rc1 = rev.main(["--capture", "--out-dir", str(out_dir)])
                    rc2 = rev.main(["--capture", "--out-dir", str(out_dir)])
                    rc3 = rev.main(["--capture", "--out-dir", str(out_dir)])
            self.assertEqual((rc1, rc2, rc3), (0, 0, 0))
            snaps = sorted((out_dir / "snapshots").glob("*.jsonl"))
            self.assertEqual(len(snaps), 3)
            self.assertEqual(len({p.name for p in snaps}), 3)

    def test_three_separate_captures_merge_replay_with_faults_and_order_invariance(self) -> None:
        """Verify 3 separate snapshot files merge cleanly with all required fault scenarios."""
        def _q(sym: str, qt: str, prev_c: float, op: float, lp: float, hi: float, lo: float, amt: float, src: str = SOURCE_EASTMONEY):
            return {
                "code": sym[2:], "name": self.universe.symbol_to_default_name.get(sym, sym),
                "last_price": lp, "open": op, "prev_close": prev_c, "high": hi, "low": lo,
                "amount_yuan": amt, "volume_lots": 100000, "quote_time": f"{TRADE_DAY}T{qt}+08:00",
                "source": src,
            }

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            f1 = td_path / "20261229-0935-093459.jsonl"
            f2 = td_path / "20261229-0945-094459.jsonl"
            f3 = td_path / "20261229-1000-095959.jsonl"

            # Capture 1 (09:35): 588170 verified, 510300 verified, 512480 verified, 515980 verified
            class Clock1(datetime):
                cur = datetime.fromisoformat(f"{TRADE_DAY}T09:34:58.500000+08:00")
                @classmethod
                def now(cls, tz=None):
                    return cls.cur

            c1 = mock.MagicMock()
            def fetch1(*_a, **_kw):
                Clock1.cur = datetime.fromisoformat(f"{TRADE_DAY}T09:34:59.100000+08:00")
                return {
                    "sh588170": _q("sh588170", "09:34:57", 0.697, 0.701, 0.704, 0.706, 0.700, 3.0e8),
                    "sh510300": _q("sh510300", "09:34:57", 3.971, 3.977, 3.982, 3.984, 3.975, 4.0e8),
                    "sh512480": _q("sh512480", "09:34:57", 0.718, 0.720, 0.723, 0.725, 0.719, 1.2e8),
                    "sh515980": _q("sh515980", "09:34:57", 0.728, 0.725, 0.731, 0.732, 0.724, 0.9e8),
                }
            def alt1(*_a):
                Clock1.cur = datetime.fromisoformat(f"{TRADE_DAY}T09:34:59.600000+08:00")
                return {
                    "sh588170": _q("sh588170", "09:34:57", 0.697, 0.701, 0.704, 0.706, 0.700, 3.0e8, SOURCE_TENCENT),
                    "sh510300": _q("sh510300", "09:34:57", 3.971, 3.977, 3.982, 3.984, 3.975, 4.0e8, SOURCE_TENCENT),
                    "sh512480": _q("sh512480", "09:34:57", 0.718, 0.720, 0.723, 0.725, 0.719, 1.2e8, SOURCE_TENCENT),
                    "sh515980": _q("sh515980", "09:34:57", 0.728, 0.725, 0.731, 0.732, 0.724, 0.9e8, SOURCE_TENCENT),
                }, 1
            c1.fetch.side_effect = fetch1
            c1._fetch_tencent_batch.side_effect = alt1
            with mock.patch.object(rev, "datetime", Clock1):
                rev.capture_once(universe=self.universe, out_path=f1, client=c1, verify_dual_source=True)

            # Capture 2 (09:45): 588170 primary fallback to tencent; 512480 dual-source conflict; 510300 verified
            class Clock2(datetime):
                cur = datetime.fromisoformat(f"{TRADE_DAY}T09:44:58.500000+08:00")
                @classmethod
                def now(cls, tz=None):
                    return cls.cur

            c2 = mock.MagicMock()
            def fetch2(*_a, **_kw):
                Clock2.cur = datetime.fromisoformat(f"{TRADE_DAY}T09:44:59.200000+08:00")
                return {
                    "sh588170": _q("sh588170", "09:44:57", 0.697, 0.701, 0.700, 0.707, 0.699, 7.0e8, SOURCE_TENCENT),
                    "sh510300": _q("sh510300", "09:44:57", 3.971, 3.977, 3.980, 3.985, 3.975, 6.5e8, SOURCE_EASTMONEY),
                    "sh512480": _q("sh512480", "09:44:57", 0.718, 0.720, 0.724, 0.726, 0.719, 2.2e8, SOURCE_EASTMONEY),
                }
            def alt2(*_a):
                Clock2.cur = datetime.fromisoformat(f"{TRADE_DAY}T09:44:59.700000+08:00")
                return {
                    "sh588170": _q("sh588170", "09:44:57", 0.697, 0.701, 0.700, 0.707, 0.699, 7.0e8, SOURCE_TENCENT),
                    "sh510300": _q("sh510300", "09:44:57", 3.971, 3.977, 3.980, 3.985, 3.975, 6.5e8, SOURCE_TENCENT),
                    # Conflict on open price for 512480
                    "sh512480": _q("sh512480", "09:44:57", 0.718, 0.726, 0.724, 0.726, 0.719, 2.2e8, SOURCE_TENCENT),
                }, 1
            c2.fetch.side_effect = fetch2
            c2._fetch_tencent_batch.side_effect = alt2
            with mock.patch.object(rev, "datetime", Clock2):
                rev.capture_once(universe=self.universe, out_path=f2, client=c2, verify_dual_source=True)

            # Inject additional faults into f2:
            # - sh515980 missing captured_at (unknown_receipt) at 09:45 despite valid 09:35
            # - sh562500 late receipt at 09:35:03 (must NOT backfill 09:35)
            # - duplicate same-second row for sh510300 (without alt_source)
            # - cross-day stray row for sh588170 from 2026-12-28 and 2026-12-30
            extra_f2 = [
                {
                    "symbol": "sh515980", "name": "人工智能ETF", "source": SOURCE_EASTMONEY,
                    "quote_time": f"{TRADE_DAY}T09:44:58+08:00", "captured_at": "",
                    "prev_close": 0.728, "open": 0.725, "last_price": 0.735, "high": 0.736, "low": 0.724,
                    "amount_yuan": 1.6e8,
                },
                {
                    "symbol": "sh562500", "name": "机器人ETF", "source": SOURCE_EASTMONEY,
                    "quote_time": f"{TRADE_DAY}T09:34:58+08:00", "captured_at": f"{TRADE_DAY}T09:35:03+08:00",
                    "prev_close": 0.883, "open": 0.885, "last_price": 0.886, "high": 0.887, "low": 0.884,
                    "amount_yuan": 0.5e8,
                },
                {
                    "symbol": "sh510300", "name": "沪深300ETF", "source": SOURCE_EASTMONEY,
                    "quote_time": f"{TRADE_DAY}T09:44:57+08:00", "captured_at": f"{TRADE_DAY}T09:44:59.200000+08:00",
                    "prev_close": 3.971, "open": 3.977, "last_price": 3.980, "high": 3.985, "low": 3.975,
                    "amount_yuan": 6.5e8,
                },
                {
                    "symbol": "sh588170", "name": "科创半导体ETF", "source": SOURCE_EASTMONEY,
                    "quote_time": "2026-12-28T09:44:57+08:00", "captured_at": "2026-12-28T09:44:58+08:00",
                    "prev_close": 0.690, "open": 0.692, "last_price": 0.697, "high": 0.698, "low": 0.691,
                    "amount_yuan": 9.9e8,
                },
                {
                    "symbol": "sh588170", "name": "科创半导体ETF", "source": SOURCE_EASTMONEY,
                    "quote_time": "2026-12-30T09:44:57+08:00", "captured_at": "2026-12-30T09:44:58+08:00",
                    "prev_close": 0.700, "open": 0.705, "last_price": 0.710, "high": 0.712, "low": 0.704,
                    "amount_yuan": 9.9e8,
                },
            ]
            with f2.open("a", encoding="utf-8", newline="\n") as fh:
                for row in extra_f2:
                    fh.write(json.dumps(row, ensure_ascii=False) + "\n")

            # Capture 3 (10:00): dual-source check timeout for all symbols
            class Clock3(datetime):
                cur = datetime.fromisoformat(f"{TRADE_DAY}T09:59:58.500000+08:00")
                @classmethod
                def now(cls, tz=None):
                    return cls.cur

            c3 = mock.MagicMock()
            def fetch3(*_a, **_kw):
                Clock3.cur = datetime.fromisoformat(f"{TRADE_DAY}T09:59:59.200000+08:00")
                return {
                    "sh588170": _q("sh588170", "09:59:57", 0.697, 0.701, 0.702, 0.708, 0.699, 11.2e8),
                    "sh510300": _q("sh510300", "09:59:57", 3.971, 3.977, 3.984, 3.988, 3.975, 9.5e8),
                    "sh515980": _q("sh515980", "09:59:57", 0.728, 0.725, 0.738, 0.739, 0.724, 2.5e8),
                    "sh562500": _q("sh562500", "09:59:57", 0.883, 0.885, 0.881, 0.887, 0.880, 1.4e8),
                }
            c3.fetch.side_effect = fetch3
            c3._fetch_tencent_batch.side_effect = TimeoutError("dual check timeout")
            with mock.patch.object(rev, "datetime", Clock3):
                rev.capture_once(universe=self.universe, out_path=f3, client=c3, verify_dual_source=True)

            # Replay in forward order vs reversed file order & shuffled rows
            out_fwd = td_path / "out-fwd"
            out_rev = td_path / "out-rev"
            buf = io.StringIO()
            with redirect_stdout(buf):
                self.assertEqual(rev.main(["--replay", str(f1), str(f2), str(f3), "--trade-day", TRADE_DAY, "--out-dir", str(out_fwd)]), 0)
                self.assertEqual(rev.main(["--replay", str(f3), str(f1), str(f2), "--trade-day", TRADE_DAY, "--out-dir", str(out_rev)]), 0)

            rep_fwd = json.loads((out_fwd / "opening.json").read_text(encoding="utf-8"))
            rep_rev = json.loads((out_rev / "opening.json").read_text(encoding="utf-8"))
            # Order invariance across all three slots
            self.assertEqual(rep_fwd["slots"], rep_rev["slots"])

            # 09:35: 588170 verified; 562500 late receipt excluded -> missing
            s35 = rep_fwd["slots"]["09:35"]["instruments"]
            self.assertTrue(s35["sh588170"]["is_valid"])
            self.assertEqual(s35["sh588170"]["dual_check_status"], "verified")
            self.assertEqual(s35["sh562500"]["status"], "missing")

            # 09:45:
            # - 588170 primary fallback -> valid, unverified, sources_checked=['tencent'] (no 09:35 leak!)
            # - 512480 dual-source conflict -> degraded, conflict
            # - 510300 duplicate deduped deterministically & stays verified!
            # - 515980 unknown_receipt shown with post-hoc quote (NOT hidden by stale 09:35!)
            s45 = rep_fwd["slots"]["09:45"]["instruments"]
            self.assertTrue(s45["sh588170"]["is_valid"])
            self.assertEqual(s45["sh588170"]["source"], SOURCE_TENCENT)
            self.assertEqual(s45["sh588170"]["dual_check_status"], "unverified")
            self.assertEqual(s45["sh588170"]["sources_checked"], [SOURCE_TENCENT])

            self.assertEqual(s45["sh512480"]["status"], "degraded")
            self.assertEqual(s45["sh512480"]["dual_check_status"], "conflict")
            self.assertIn("dual_source_conflict", s45["sh512480"]["reasons"])

            self.assertTrue(s45["sh510300"]["is_valid"])
            self.assertEqual(s45["sh510300"]["dedup_same_second_count"], 1)
            self.assertEqual(s45["sh510300"]["dual_check_status"], "verified")

            self.assertEqual(s45["sh515980"]["status"], "degraded")
            self.assertIn("unknown_receipt", s45["sh515980"]["reasons"])
            self.assertEqual(s45["sh515980"]["quote_time"], f"{TRADE_DAY}T09:44:58+08:00")
            self.assertAlmostEqual(s45["sh515980"]["last_price"], 0.735, places=4)
            self.assertIsNone(s45["sh515980"]["change_pct"])

            # 10:00: dual-check timeout -> valid, unverified, alt_captured_at=None
            s10 = rep_fwd["slots"]["10:00"]["instruments"]
            self.assertTrue(s10["sh588170"]["is_valid"])
            self.assertEqual(s10["sh588170"]["dual_check_status"], "unverified")
            self.assertIsNone(s10["sh588170"]["alt_captured_at"])
            self.assertTrue(s10["sh515980"]["is_valid"])
            self.assertTrue(s10["sh562500"]["is_valid"])

    def test_earlier_slot_wrong_market_does_not_poison_later_clean_slot(self) -> None:
        snaps = [
            _snap("sz515980", f"{TRADE_DAY}T09:34:55+08:00", prev_close=0.728, open_price=0.730, last_price=0.735, universe=self.universe, row_index=1),
            _snap("sh515980", f"{TRADE_DAY}T09:44:55+08:00", prev_close=0.728, open_price=0.730, last_price=0.736, universe=self.universe, row_index=2),
        ]
        report = rev.analyze_opening_review(
            snaps, mode="replay", universe=self.universe, trade_day=TRADE_DAY, target_slots=("09:35", "09:45")
        )
        self.assertIn("wrong_market", report["slots"]["09:35"]["instruments"]["sh515980"]["reasons"])
        self.assertTrue(report["slots"]["09:45"]["instruments"]["sh515980"]["is_valid"])
        self.assertEqual(report["slots"]["09:45"]["instruments"]["sh515980"]["reasons"], [])


if __name__ == "__main__":
    unittest.main()
