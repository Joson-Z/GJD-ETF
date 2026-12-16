from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

import requests

LOG = logging.getLogger(__name__)
SOURCE = "https://www.hkex.com.hk/eng/csm/DailyStat/data_tab_daily_{day:%Y%m%d}e.js"
CHANNELS = {"SSE Southbound": "沪", "SZSE Southbound": "深"}
HEADING = "南向资金（港股通）"
TAB_DATA = re.compile(r"\s*(?:var\s+)?tabData\s*=\s*(\[.*\])\s*;?\s*", re.S)


@dataclass(frozen=True)
class Channel:
    name: str
    net: Decimal | None
    active: dict[str, Decimal]


@dataclass(frozen=True)
class Snapshot:
    day: date
    channels: tuple[Channel, ...]


def amount(value: str) -> Decimal:
    result = Decimal(value.replace(",", ""))
    if not result.is_finite() or result < 0:
        raise ValueError("成交额无效")
    return result


def parse(content: str, day: date) -> Snapshot | None:
    match = TAB_DATA.fullmatch(content)
    if match is None:
        raise ValueError("港交所日表格式无效")
    records = [entry for entry in json.loads(match[1]) if entry["market"] in CHANNELS]
    if (len(records) != len(CHANNELS) or {record["market"] for record in records} != CHANNELS.keys()
            or any(record["date"] != day.isoformat() for record in records)):
        raise ValueError("港交所数据日期或南向通道覆盖不符")
    by_market = {record["market"]: record for record in records}
    channels = []
    for market, name in CHANNELS.items():
        record = by_market[market]
        if record["tradingDay"] == 0:
            channels.append(Channel(name, None, {}))
            continue
        if record["tradingDay"] != 1:
            raise ValueError("港交所交易状态无效")
        tables = {item["table"]["classname"]: item["table"] for item in record["content"]}
        daily = tables["tradingTable"]
        values = dict(zip(daily["schema"][0], (row["td"][0][0] for row in daily["tr"]), strict=True))
        # The daily overview is in HKD millions. The active-security rows are in HKD.
        net = (amount(values["Buy Turnover"]) - amount(values["Sell Turnover"])) * 1_000_000
        active = tables["top10Table"]
        securities = {}
        for row in active["tr"]:
            fields = dict(zip(active["schema"][0], row["td"][0], strict=True))
            code = fields["Stock Code"]
            if code in securities or not re.fullmatch(r"[0-9]{5}", code):
                raise ValueError("港交所活跃榜证券代码无效")
            securities[code] = amount(fields["Buy Turnover"]) - amount(fields["Sell Turnover"])
        if len(securities) > 10:
            raise ValueError("港交所活跃榜行数无效")
        channels.append(Channel(name, net, securities))
    if any(channel.net is not None for channel in channels):
        return Snapshot(day, tuple(channels))
    return None


def latest(days: list[date]) -> Snapshot | None:
    for day in days[:5]:
        try:
            response = requests.get(SOURCE.format(day=day), timeout=(4, 6))
            if response.status_code == 404:
                continue
            response.raise_for_status()
            snapshot = parse(response.content.decode("utf-8-sig"), day)
        except (requests.RequestException, ValueError, TypeError, KeyError, IndexError, AttributeError,
                InvalidOperation) as exc:
            LOG.warning("%s 港股通盘后数据读取失败 (%s)", day, type(exc).__name__)
            return None
        if snapshot is not None:
            return snapshot
    return None


def net_text(net: Decimal) -> str:
    if not net:
        return "净额持平"
    magnitude = abs(net)
    scale, unit = (100_000_000, "亿") if magnitude >= 100_000_000 else (10_000, "万")
    value = (magnitude / scale).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if not value:
        return f"净{'买入' if net > 0 else '卖出'} {magnitude:,.0f} 港元"
    return f"净{'买入' if net > 0 else '卖出'} {value:.2f} {unit}港元"


def lines(snapshot: Snapshot | None, watch: dict[str, str]) -> list[str]:
    if snapshot is None:
        return ["暂未取得可用的港交所南向盘后数据。"]
    open_channels = [channel for channel in snapshot.channels if channel.net is not None]
    total = sum(channel.net for channel in open_channels)
    channels = "｜".join(f"{channel.name} {net_text(channel.net) if channel.net is not None else '休市'}"
                        for channel in snapshot.channels)
    output = [f"数据日 {snapshot.day.isoformat()}｜南向合计 {net_text(total)}", channels]
    for code, name in watch.items():
        present = [channel for channel in open_channels if code in channel.active]
        if not present:
            result = "未进入当日开放通道的前十榜"
        else:
            scope = "沪深榜内合计" if len(present) == 2 else f"{present[0].name}榜内"
            result = f"{scope} {net_text(sum(channel.active[code] for channel in present))}"
            absent = [channel.name for channel in open_channels if channel not in present]
            if absent:
                result += f"｜{'、'.join(absent)}未上榜"
        output.append(f"• {name}（{code}）｜{result}")
    output.append(f"港交所盘后原始数据 · {SOURCE.format(day=snapshot.day)}")
    return output
