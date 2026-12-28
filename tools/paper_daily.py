"""Read-only close supplements for paper runs. Never manufacture shares or alter frozen rules."""
from __future__ import annotations

import json
import math
import os
import time
from datetime import datetime
from pathlib import Path

import requests

from etf_monitor.quotes import classify_security
from tools.paper_forward_integrity import (
    ensure_shanghai, expected_due_day, open_sessions_between, previous_official_session,
)
from tools.quant_engine import daily_limit_pct, stitch_qfq_supplement
from tools.splits import OhlcvBar


SINA_DAILY = 'https://quotes.sina.cn/cn/api/openapi.php/CN_MarketDataService.getKLineData'


def _validate(bar):
    values = (bar.open, bar.high, bar.low, bar.close, bar.volume)
    if not all(type(v) in (float, int) and math.isfinite(v) and v > 0 for v in values):
        raise ValueError('invalid OHLCV')
    if (bar.volume != int(bar.volume) or not bar.low <= bar.open <= bar.high
            or not bar.low <= bar.close <= bar.high or bar.shares is not None):
        raise ValueError('inconsistent daily bar')
    return bar


def read_channel(day, now):
    """Read a single atomic packet per shared snapshot. Ignore stale / malformed packets."""
    path = os.environ.get('PF_DAILY_CHANNEL')
    if not path:
        return {}
    try:
        with Path(path).open('rb') as stream:
            raw = stream.read(16385)
        if len(raw) > 16384:
            raise ValueError('oversized packet')
        packet = json.loads(raw)
        if packet['day'] != day:
            return {}
        captured = datetime.fromisoformat(packet['captured_at'])
        if (packet['version'] != 1 or packet['source'] != 'sina_daily'
                or captured.utcoffset() is None or captured > now
                or expected_due_day(captured) != day
                or packet['anchor_day'] != previous_official_session(day)):
            raise ValueError('invalid session or source')
        out = {}
        for code, (prior, latest) in packet['bars'].items():
            if len(prior) != 5 or len(latest) != 5:
                raise ValueError('unexpected fields')
            out[code] = [_validate(OhlcvBar(code, d, *row)) for d, row in
                         [(packet['anchor_day'], prior), (day, latest)]]
        return out
    except FileNotFoundError:
        return {}
    except (OSError, AttributeError, KeyError, TypeError, ValueError, OverflowError) as exc:
        print('daily channel rejected', type(exc).__name__, flush=True)
        return {}


def _sina(code, anchor, day):
    """Same unadjusted prices and share-volume units as history.daily, independent of Tencent."""
    symbol = classify_security(code).symbol
    for attempt in (1, 2):
        try:
            response = requests.get(SINA_DAILY, params=dict(symbol=symbol, scale=240, ma='no', datalen=10),
                                    timeout=(3.5, 8), allow_redirects=False)
            break
        except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError) as exc:
            if attempt == 2:
                raise
            print('daily transport retry', code, day, 'sina_daily', type(exc).__name__, flush=True)
            time.sleep(1)
    response.raise_for_status()
    payload = response.json()['result']
    if payload['status']['code'] != 0:
        raise ValueError('Sina daily unavailable')
    bars = []
    for row in payload['data']:
        if anchor <= row['day'] <= day:
            values = [row[k] for k in ('open', 'high', 'low', 'close', 'volume')]
            if any(isinstance(v, bool) for v in values):
                raise ValueError('invalid field')
            bars.append(OhlcvBar(code, row['day'], *map(float, values)))
    return bars


def _join(history, bars, days, *, adjusted):
    """Require a complete, single-source tail and an independently checkable overlap."""
    base = history[-1]
    if [r.timestamp for r in bars] != [base.timestamp, *days]:
        raise ValueError('gap/duplicate')
    for bar in bars:
        if _validate(bar).code != base.code:
            raise ValueError('symbol')
    anchor = bars[0]
    # Tencent reports lots (already converted by the frozen adapter). Sina reports shares.
    if (not math.isfinite(base.volume) or base.volume <= 0
            or abs(anchor.volume - base.volume) > (99 if adjusted else 0)):
        raise ValueError('volume units')
    # No asynchronous repricing of orders/positions. A qfq scale change requires
    # a full validated archive, never a partial quote stitched onto frozen prices.
    if anchor.close != base.close:
        raise ValueError('anchor close')
    for attr in ('open','high','low','close'):
        if abs(getattr(anchor, attr) - getattr(base, attr)) > (0.001001 if adjusted else 0):
            raise ValueError('anchor')
    for prev, bar in zip(bars, bars[1:]):
        limit = daily_limit_pct(bar.code)
        if bar.low < prev.close * (1-limit)-0.001 or bar.high > prev.close * (1+limit)+0.001:
            raise ValueError('price scale or corporate action')
    if not adjusted:
        # Raw tail must be adjacent. Never infer a split or rescale a raw quote as qfq.
        if len(days) != 1:
            raise ValueError('non-adjacent raw supplement')
        return history + bars[1:]
    merged, _ = stitch_qfq_supplement(history, bars, expected_new_days=days)
    return merged


def complete_daily(history, day, now, feed, channel, suspended=None):
    """Published history > verified raw close packet > Tencent qfq > direct Sina raw."""
    if not history or history[-1].timestamp >= day:
        return history, 'history_readonly'
    base = history[-1]
    now = ensure_shanghai(now)
    if day > expected_due_day(now) or (day == now.date().isoformat() and now.hour < 16):
        raise RuntimeError('unclosed daily session')
    days = open_sessions_between(base.timestamp, day)
    if not days or days[-1] != day:
        raise RuntimeError('invalid supplement day')
    code = base.code
    halted = {d for d in days if code in (suspended or {}).get(d, ())}
    sources = []
    if code in channel:
        sources.append(('sina_channel', lambda: channel[code]))
    sources.append(('tencent_qfq', lambda: feed.fetch_recent_daily_qfq(
        code, base.timestamp, day, count=max(30, len(days)+15))))
    if len(days) == 1:
        sources.append(('sina_daily', lambda: _sina(code, base.timestamp, day)))
    failures = []
    for source, fetch in sources:
        try:
            bars = fetch()
        except (requests.RequestException, AttributeError, IndexError, KeyError, TypeError,
                ValueError, RuntimeError, ArithmeticError) as exc:
            failures.append(source + '=' + type(exc).__name__)
            continue
        if any(r.timestamp in halted and r.volume > 0 for r in bars):
            raise RuntimeError(f'{code} 确认停牌日存在正成交量')
        if source == 'tencent_qfq' and any(
            r.timestamp == base.timestamp and r.close > 0 and abs(r.close / base.close - 1) > 0.002
            for r in bars
        ):
            raise RuntimeError(f'{code} 前复权锚点偏移，等待完整历史库核对')
        try:
            merged = _join(history, bars, days, adjusted=source == 'tencent_qfq')
        except ValueError as exc:
            # _join emits only local validation labels, never provider payloads or URLs.
            failures.append(source + '=' + str(exc))
            continue
        if failures:
            print('daily fallback', code, day, *failures, 'using', source, flush=True)
        return merged, source
    if len(halted) == len(days):
        # Existing snapshot builder freezes only explicitly confirmed, dated halts.
        return history, 'confirmed_suspension'
    raise RuntimeError(f"{code} {day} 日线未通过校验 ({', '.join(failures)})")
