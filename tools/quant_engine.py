"""Multi-source cross-validated market feed and split-aware A-share T+1 quantitative backtest engine.

Remediation compliance (M1–M5, S1, S8, Nice-to-Haves 1–5):
1. Strict zero-personal-data hygiene (M1): no personal holdings, fund codes, tier prices, capital,
   or cashflow defaults anywhere in code, docstrings, or templates. Benchmark defaults use 10,000.0.
2. Seam-verified history loader (M2): reconciles splits via `tools.splits`, anchors Tencent `qfq`
   overlap close on `last_day` (scaling historical DB prices/volumes if `|scale - 1| > 0.2%`),
   verifies trading-calendar continuity, and tracks `missing_shares_pct` without silent signal swap.
3. Zero lookahead (M3): evening pre-placed order eligibility uses `bars[:i]` (`<= i-1`) exclusively;
   never inspects `bar.open` or `bar.low` to gate whether orders were placed.
4. Realistic A-share execution (M4): warmup=40 window alignment across all strategies including
   Buy&Hold; stop-loss evaluated independently BEFORE entries; one-price limit-down/up lock defers
   unfillable orders; strict mode requires >=1-tick limit penetration and charges 1-tick slippage.
5. Beta vs Timing & Macro-Filter Ablation (N1–N4): compares Trend-Cap-Shield (MA40 trend filter +
   35%–42% position cap + stop-loss, renamed from Policy-Shield after N1 3-way ablation showed
   macro_shield vacuum_days_pct is only 3.8%–7.1% and Always-True differs by <=1.11 pct),
   Naive-MA40-Cap (simple MA40 + fixed 38% cap, no macro filter, no tactical tranches),
   Trend-Cap-Hunter-EqualCap (42% cap, pyramid off, promoted-core hard stop), Trend-Cap-Hunter
   (shadow 78% cap, pyramid off, promoted-core hard stop), and a 250-trial matched-exposure Monte
   Carlo random timing baseline reporting exact strategy return percentiles.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import re
import sqlite3
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median
from typing import Iterable, Sequence

import requests

from etf_monitor.calendar import official_days
from etf_monitor.core import local_now
from etf_monitor.fund_review import classify as classify_fund_nav
from etf_monitor.quotes import (
    PRICE_SCALE,
    QuoteSnapshot,
    SecurityMeta,
    classify_security,
    parse_sina_payload,
    parse_tencent_payload,
)
from tools.splits import (
    OhlcvBar,
    SplitEvent,
    UnresolvedCorporateActionError,
    reconcile_daily_splits,
)

ROOT = Path(__file__).resolve().parents[1]
STANDARD_BENCHMARK_CASH = 10_000.0
WARMUP_BARS = 40
# The previous v2/v3 numbers were used for two different source digests.
# Keep both historical ledgers immutable and start the corrected run separately.
NAIVE_RULE_VERSION = 3
TREND_RULE_VERSION = 4
MC_TRIALS = 250  # 250 trials avoids colliding with round share counts in N5 integer scan

# All strategy constants centralized in a single frozen dictionary for N4 full-protocol hashing
FROZEN_STRATEGY_CONSTANTS: dict[str, object] = {
    "warmup_bars": WARMUP_BARS,
    "min_annualize_bars": 488,
    "ma_fast": 20,
    "ma_slow": 40,
    "atr_period": 14,
    "atr_clamp": [0.015, 0.055],
    "naive_ma40_core_pct": 0.38,
    "naive_ma40_cap": {
        "core_pct": 0.38,
        "ma_fast": 20,
        "ma_slow": 40,
        "atr_period": 14,
        "atr_clamp": [0.015, 0.055],
        "ma20_slope_tol": 0.998,
        "ma40_break_band": 0.98,
        "trail_min_drop": 0.10,
        "trail_atr_mult": 2.8,
        "tactical_enabled": False,
        "macro_filter_enabled": False,
    },
    "shield": {
        "core_pct_base": 0.35,
        "core_pct_macro": 0.42,
        "ma20_slope_tol": 0.998,
        "ma40_break_band": 0.98,
        "trail_min_drop": 0.10,
        "trail_atr_mult": 2.8,
        "tactical_tranche_pct": 0.15,
        "tactical_max_tranches": 2,
        "tactical_tier_atr_mults": [1.8, 2.7],
        "tactical_stop_loss_ratio": 0.93,
        "tactical_min_rebound": 0.045,
        "tactical_rebound_atr_mult": 1.7,
        "stop_floor_min_dd": 0.19,
        "stop_floor_atr_mult": 4.0,
    },
    "hunter_shadow": {
        "max_core_pct": 0.78,
        "equal_cap_pct": 0.42,
        "pyramid_enabled": False,
        "core_hard_stop_pct": 0.12,
        "ma20_slope_tol": 0.997,
        "ma40_break_band": 0.972,
        "trail_clamp": [0.13, 0.20],
        "trail_atr_mult": 3.4,
        "tactical_tranche_pct": 0.22,
        "tactical_stop_loss_ratio": 0.925,
        "weak_rebound_min": 0.06,
        "weak_rebound_atr_mult": 2.0,
    },
    "execution_strict": {
        "penetration_ticks": 1,
        "slippage_ticks": 1,
        "commission_rate": 0.0001,
        "min_commission": 0.10,
        "stock_sell_stamp_tax": 0.0005,
    },
    "policy_filter": {
        "huijin_extra_condition": "source=='huijin' and ('增持' in title or 'ETF' in title)",
        "lookback_sessions": 10,
        "broad_lag_min_sessions": 2,
        "broad_min_groups": 3,
    },
}

# Frozen explicit stabilization/liquidity policy keywords (excludes ambiguous directional words)
STABILIZATION_POLICY_TERMS: tuple[str, ...] = (
    "中央汇金",
    "增持.*ETF",
    "平准",
    "互换便利",
    "增持再贷款",
    "中长期资金入市",
    "稳市",
    "维护资本市场稳定",
    "股票回购增持",
)
HARD_POLICY_PATTERN = re.compile("|".join(STABILIZATION_POLICY_TERMS))

BROAD_BASE_GROUPS: dict[str, tuple[str, ...]] = {
    "沪深300": ("510300", "510310", "159919"),
    "上证50": ("510050", "510100"),
    "中证500": ("510500", "159922"),
    "中证1000": ("512100", "159845"),
}


def full_protocol_bundle() -> dict[str, object]:
    """Complete frozen protocol bundle covering source files + all strategy & execution constants (N4)."""
    quant_bytes = Path(__file__).read_bytes().replace(b"\r\n", b"\n")
    splits_bytes = (ROOT / "tools/splits.py").read_bytes().replace(b"\r\n", b"\n")
    src_sha = hashlib.sha256(quant_bytes + b"\n---SPLITS---\n" + splits_bytes).hexdigest()
    params = {
        "constants": FROZEN_STRATEGY_CONSTANTS,
        "stabilization_policy_terms": list(STABILIZATION_POLICY_TERMS),
        "broad_base_groups": {k: list(v) for k, v in BROAD_BASE_GROUPS.items()},
        "source_sha256": src_sha,
    }
    digest = hashlib.sha256(json.dumps(params, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    return {"protocol_sha256": digest, "definition": params}


def protocol_manifest_digest() -> str:
    return str(full_protocol_bundle()["protocol_sha256"])[:16]


def freeze_protocol_to_research_db(
    db_path: Path | None = None,
    *,
    naive_id: str = "Q003_NAIVE_MA40_CAP",
    naive_version: int = NAIVE_RULE_VERSION,
    rule_id: str = "Q001_TREND_CAP_SHIELD",
    shadow_id: str = "Q002_TREND_CAP_HUNTER_SHADOW",
    version: int = TREND_RULE_VERSION,
) -> dict[str, object]:
    """Persist frozen strategy source SHA-256 + full parameter JSON into `research.sqlite` `rules` table (N4 / 12.3)."""
    target = db_path or (ROOT / "data/research.sqlite")
    bundle = full_protocol_bundle()
    full_def = bundle["definition"]
    assert isinstance(full_def, dict)

    naive_record = json.dumps(
        {
            "id": naive_id,
            "version": naive_version,
            "role": "primary_paper_forward",
            "protocol_sha256": bundle["protocol_sha256"],
            "source_sha256": full_def["source_sha256"],
            "warmup_bars": WARMUP_BARS,
            "execution": FROZEN_STRATEGY_CONSTANTS["execution_strict"],
            "params": FROZEN_STRATEGY_CONSTANTS["naive_ma40_cap"],
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    shield_record = json.dumps(
        {
            "id": rule_id,
            "version": version,
            "role": "shadow_paper_forward",
            "protocol_sha256": bundle["protocol_sha256"],
            "source_sha256": full_def["source_sha256"],
            "warmup_bars": WARMUP_BARS,
            "execution": FROZEN_STRATEGY_CONSTANTS["execution_strict"],
            "policy_filter": FROZEN_STRATEGY_CONSTANTS["policy_filter"],
            "stabilization_policy_terms": list(STABILIZATION_POLICY_TERMS),
            "broad_base_groups": {k: list(v) for k, v in BROAD_BASE_GROUPS.items()},
            "params": FROZEN_STRATEGY_CONSTANTS["shield"],
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    hunter_record = json.dumps(
        {
            "id": shadow_id,
            "version": version,
            "role": "shadow_paper_forward",
            "protocol_sha256": bundle["protocol_sha256"],
            "source_sha256": full_def["source_sha256"],
            "warmup_bars": WARMUP_BARS,
            "execution": FROZEN_STRATEGY_CONSTANTS["execution_strict"],
            "policy_filter": FROZEN_STRATEGY_CONSTANTS["policy_filter"],
            "stabilization_policy_terms": list(STABILIZATION_POLICY_TERMS),
            "broad_base_groups": {k: list(v) for k, v in BROAD_BASE_GROUPS.items()},
            "params": FROZEN_STRATEGY_CONSTANTS["hunter_shadow"],
        },
        sort_keys=True,
        ensure_ascii=False,
    )

    entries = (
        (naive_id, naive_version, naive_record),
        (rule_id, version, shield_record),
        (shadow_id, version, hunter_record),
    )
    with closing(sqlite3.connect(target)) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS rules(id TEXT, version INTEGER, definition TEXT, PRIMARY KEY(id, version))"
        )
        for rid, ver, rec in entries:
            db.execute("INSERT OR IGNORE INTO rules VALUES(?, ?, ?)", (rid, ver, rec))
            existing = db.execute("SELECT definition FROM rules WHERE id=? AND version=?", (rid, ver)).fetchone()[0]
            if existing != rec:
                raise ValueError(f"{rid} v{ver} 已冻结不同定义，修改参数须递增 version")

    return {
        "db_path": str(target),
        "naive_id": naive_id,
        "naive_version": naive_version,
        "rule_id": rule_id,
        "shadow_id": shadow_id,
        "version": version,
        "protocol_sha256": bundle["protocol_sha256"],
        "source_sha256": full_def["source_sha256"],
    }


@dataclass(frozen=True)
class ExecutionConfig:
    strict: bool = True         # True: 1-tick penetration + 1-tick slippage; False: touch fill, 0 slippage
    commission_rate: float = 0.0001
    min_commission: float = 0.10


@dataclass(frozen=True)
class RichQuote:
    code: str
    symbol: str
    name: str
    kind: str
    decimals: int
    last: float
    prev_close: float
    open: float
    high: float
    low: float
    volume_shares: float
    amount_yuan: float
    bid1: float
    ask1: float
    iopv: float | None
    premium_pct: float | None
    total_shares: int | None
    quote_time: datetime
    sample_time: datetime
    source: str
    latency_ms: float

    @classmethod
    def from_snapshot(cls, snap: QuoteSnapshot, latency_ms: float = 0.0) -> RichQuote:
        scale = float(PRICE_SCALE)
        iopv_val = snap.iopv / scale if snap.iopv > 0 else None
        prem_pct = snap.premium_bps / 100.0 if snap.premium_bps is not None else None
        return cls(
            code=snap.code,
            symbol=f"{snap.market}{snap.code}",
            name=snap.name,
            kind=snap.kind,
            decimals=snap.decimals,
            last=snap.last_price / scale,
            prev_close=snap.prev_close / scale,
            open=snap.open_price / scale,
            high=snap.high_price / scale,
            low=snap.low_price / scale,
            volume_shares=snap.volume,
            amount_yuan=snap.amount,
            bid1=snap.bid1_price / scale,
            ask1=snap.ask1_price / scale,
            iopv=iopv_val,
            premium_pct=prem_pct,
            total_shares=snap.total_shares,
            quote_time=snap.quote_time,
            sample_time=snap.sample_time,
            source=snap.source,
            latency_ms=round(latency_ms, 2),
        )

    @property
    def change_pct(self) -> float | None:
        if self.prev_close <= 0 or self.last <= 0:
            return None
        return (self.last / self.prev_close - 1.0) * 100.0

    @property
    def spread_bps(self) -> float | None:
        if self.bid1 <= 0 or self.ask1 <= 0 or self.ask1 < self.bid1:
            return None
        mid = 0.5 * (self.bid1 + self.ask1)
        return ((self.ask1 - self.bid1) / mid) * 10000.0 if mid > 0 else None


@dataclass(frozen=True)
class CrossVerifiedQuote:
    primary: RichQuote
    secondary: RichQuote | None
    agreed: bool
    price_diff: float | None
    time_skew_sec: float | None
    high_envelope: float
    low_envelope: float
    warnings: tuple[str, ...] = ()

    @property
    def quote(self) -> RichQuote:
        return self.primary


def _safe_float(raw: str | float | int | None, default: float = 0.0) -> float:
    if raw is None:
        return default
    text = str(raw).strip()
    if not text:
        return default
    try:
        val = float(text)
    except ValueError:
        return default
    return val if math.isfinite(val) else default


def round_tick(price: float, decimals: int) -> float:
    factor = 10 ** decimals
    return round(round(price * factor) / factor, decimals)


def daily_limit_pct(code: str) -> float:
    return 0.20 if code.startswith(("588", "589", "30", "688", "689")) else 0.10


def calc_trade_fee(
    amount_yuan: float,
    side: str,
    kind: str = "etf",
    exec_cfg: ExecutionConfig = ExecutionConfig(),
) -> float:
    if amount_yuan <= 0:
        return 0.0
    commission = max(exec_cfg.min_commission, amount_yuan * exec_cfg.commission_rate)
    stamp_tax = amount_yuan * 0.0005 if (kind == "stock" and side == "sell") else 0.0
    return round(commission + stamp_tax, 4)


def parse_tencent_rich(
    text: str,
    metas: list[SecurityMeta],
    sample_time: datetime,
    latency_ms: float = 0.0,
) -> dict[str, RichQuote]:
    snaps = parse_tencent_payload(text, metas, sample_time, source="tencent")
    return {code: RichQuote.from_snapshot(snap, latency_ms) for code, snap in snaps.items()}


def parse_sina_rich(
    text: str,
    metas: list[SecurityMeta],
    sample_time: datetime,
    latency_ms: float = 0.0,
) -> dict[str, RichQuote]:
    snaps = parse_sina_payload(text, metas, sample_time, source="sina")
    return {code: RichQuote.from_snapshot(snap, latency_ms) for code, snap in snaps.items()}


def reconcile_quotes(
    tencent_q: RichQuote | None,
    sina_q: RichQuote | None,
    *,
    max_premium_pct: float = 0.80,
    max_skew_sec: float = 15.0,
) -> CrossVerifiedQuote:
    if tencent_q is None and sina_q is None:
        raise ValueError("两个行情源均无有效快照")
    warnings: list[str] = []
    if tencent_q is None or sina_q is None:
        sole = tencent_q or sina_q
        assert sole is not None
        warnings.append(f"单源模式({sole.source})")
        if sole.premium_pct is not None and abs(sole.premium_pct) > max_premium_pct:
            warnings.append(f"ETF折溢价偏高({sole.premium_pct:+.2f}%)")
        return CrossVerifiedQuote(
            primary=sole,
            secondary=None,
            agreed=True,
            price_diff=None,
            time_skew_sec=None,
            high_envelope=sole.high,
            low_envelope=sole.low,
            warnings=tuple(warnings),
        )

    same_day = tencent_q.quote_time.date() == sina_q.quote_time.date()
    if not same_day:
        # Cross-day mismatch: discard stale prior-day source from envelope & flag explicitly
        fresher, older = (
            (tencent_q, sina_q) if tencent_q.quote_time.date() > sina_q.quote_time.date() else (sina_q, tencent_q)
        )
        warnings.append(f"跨日行情不一致({older.source}:{older.quote_time.date()} vs {fresher.source}:{fresher.quote_time.date()})")
        return CrossVerifiedQuote(
            primary=fresher,
            secondary=older,
            agreed=False,
            price_diff=round(abs(fresher.last - older.last), fresher.decimals + 1),
            time_skew_sec=round((tencent_q.quote_time - sina_q.quote_time).total_seconds(), 1),
            high_envelope=fresher.high,
            low_envelope=fresher.low,
            warnings=tuple(warnings),
        )

    skew = (tencent_q.quote_time - sina_q.quote_time).total_seconds()
    primary, secondary = (sina_q, tencent_q) if skew < -3.0 else (tencent_q, sina_q)

    tick = 10 ** (-primary.decimals)
    # Time-skew-scaled tolerance (Nice-to-Have #2): allows reasonable drift during fast moves within 15s
    allowed_ticks = 1.5 + 0.25 * min(abs(skew), max_skew_sec)
    price_diff = round(abs(tencent_q.last - sina_q.last), primary.decimals + 1)
    agreed = price_diff <= tick * allowed_ticks and abs(skew) <= max_skew_sec
    if price_diff > tick * allowed_ticks:
        warnings.append(f"双源价差{price_diff:.{primary.decimals}f}元(腾讯{tencent_q.last}/新浪{sina_q.last})")
    if abs(skew) > max_skew_sec:
        warnings.append(f"双源时间差{abs(skew):.0f}s")

    high_env = max(tencent_q.high, sina_q.high)
    lows = [x for x in (tencent_q.low, sina_q.low) if x > 0]
    low_env = min(lows) if lows else 0.0

    prem = tencent_q.premium_pct
    if prem is not None and abs(prem) > max_premium_pct:
        warnings.append(f"ETF折溢价偏高({prem:+.2f}%)")

    return CrossVerifiedQuote(
        primary=primary,
        secondary=secondary,
        agreed=agreed,
        price_diff=price_diff,
        time_skew_sec=round(skew, 1),
        high_envelope=high_env,
        low_envelope=low_env,
        warnings=tuple(warnings),
    )


class FastMultiSourceFeed:
    """Keep-alive pooled multi-source quote, 5m bar, daily supplement, and official NAV client (S8)."""

    def __init__(self, timeout: tuple[float, float] = (2.5, 4.5), enable_sina_secondary: bool = True):
        self.timeout = timeout
        self.enable_sina_secondary = enable_sina_secondary
        self._sina_disabled_until = 0.0
        self._closed = False
        self._tencent_sess = self._make_session()
        self._sina_sess = self._make_session()
        self._aux_sess = self._make_session()
        self._pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="fast-feed")

    @staticmethod
    def _make_session() -> requests.Session:
        sess = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=6, pool_maxsize=12)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        return sess

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._pool.shutdown(wait=True)
            for s in (self._tencent_sess, self._sina_sess, self._aux_sess):
                s.close()

    def __enter__(self) -> FastMultiSourceFeed:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def warm_up(self, codes: Iterable[str]) -> None:
        try:
            self.fetch_cross_verified(codes)
        except Exception:
            pass

    def _fetch_tencent(self, metas: list[SecurityMeta], sample_time: datetime) -> dict[str, RichQuote]:
        symbols = ",".join(m.symbol for m in metas)
        t0 = time.perf_counter()
        resp = self._tencent_sess.get(
            f"https://qt.gtimg.cn/q={symbols}",
            timeout=self.timeout,
            allow_redirects=False,
        )
        resp.raise_for_status()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return parse_tencent_rich(resp.content.decode("gbk", errors="replace"), metas, sample_time, dt_ms)

    def _fetch_sina(self, metas: list[SecurityMeta], sample_time: datetime) -> dict[str, RichQuote]:
        if not self.enable_sina_secondary or time.monotonic() < self._sina_disabled_until:
            return {}
        symbols = ",".join(m.symbol for m in metas)
        t0 = time.perf_counter()
        try:
            resp = self._sina_sess.get(
                f"https://hq.sinajs.cn/list={symbols}",
                headers={"Referer": "https://finance.sina.com.cn"},
                timeout=self.timeout,
                allow_redirects=False,
            )
            if resp.status_code == 403:
                self._sina_disabled_until = time.monotonic() + 300.0
                return {}
            resp.raise_for_status()
        except Exception:
            self._sina_disabled_until = time.monotonic() + 60.0
            return {}
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return parse_sina_rich(resp.content.decode("gbk", errors="replace"), metas, sample_time, dt_ms)

    def fetch_cross_verified(
        self,
        codes: Iterable[str],
        *,
        now: datetime | None = None,
    ) -> dict[str, CrossVerifiedQuote]:
        metas = [classify_security(c) for c in dict.fromkeys(codes)]
        if not metas:
            return {}
        sample_time = now if now is not None else local_now()
        fut_t = self._pool.submit(self._fetch_tencent, metas, sample_time)
        fut_s = self._pool.submit(self._fetch_sina, metas, sample_time)
        try:
            t_map = fut_t.result()
        except Exception:
            t_map = {}
        try:
            s_map = fut_s.result()
        except Exception:
            s_map = {}

        result: dict[str, CrossVerifiedQuote] = {}
        for meta in metas:
            tq = t_map.get(meta.code)
            sq = s_map.get(meta.code)
            if tq is not None or sq is not None:
                result[meta.code] = reconcile_quotes(tq, sq)
        return result

    def fetch_5m_bars(self, code: str, datalen: int = 1023) -> list[OhlcvBar]:
        meta = classify_security(code)
        resp = self._aux_sess.get(
            "https://quotes.sina.cn/cn/api/openapi.php/CN_MarketDataService.getKLineData",
            params={"symbol": meta.symbol, "scale": 5, "ma": "no", "datalen": datalen},
            timeout=(3.5, 8.0),
        )
        resp.raise_for_status()
        payload = resp.json()["result"]
        if payload["status"]["code"] != 0 or not isinstance(payload["data"], list):
            raise ValueError(f"{code} 五分钟K线响应异常")
        bars: list[OhlcvBar] = []
        for row in payload["data"]:
            ts = str(row["day"]).strip()
            clock = ts[11:16]
            if not ("09:35" <= clock <= "11:30" or "13:05" <= clock <= "15:00"):
                continue
            o, h, l, c = (_safe_float(row[k]) for k in ("open", "high", "low", "close"))
            vol = _safe_float(row.get("volume"))
            amt = _safe_float(row.get("amount"))
            if min(o, h, l, c) > 0:
                bars.append(OhlcvBar(meta.code, ts, o, max(h, o, c), min(l, o, c), c, vol, amt))
        return bars

    def fetch_recent_daily_qfq(self, code: str, start_day: str, end_day: str, count: int = 120) -> list[OhlcvBar]:
        meta = classify_security(code)
        capped = min(640, max(30, count))
        resp = self._aux_sess.get(
            "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get",
            params={"param": f"{meta.symbol},day,{start_day},{end_day},{capped},qfq"},
            timeout=(3.5, 8.0),
        )
        resp.raise_for_status()
        data = resp.json().get("data", {}).get(meta.symbol, {})
        rows = data.get("qfqday") or data.get("day") or []
        out: list[OhlcvBar] = []
        for item in rows:
            if len(item) < 6:
                continue
            day_s = str(item[0])
            o, c, h, l, vol_lots = (_safe_float(item[i]) for i in range(1, 6))
            if min(o, h, l, c) > 0:
                # Tencent fqkline reports volume in lots (100 shares); DB daily.volume is in shares.
                out.append(OhlcvBar(meta.code, day_s, o, h, l, c, vol_lots * 100.0, 0.0, None))
        return out

    def fetch_official_fund_nav(self, code: str, page_size: int = 20) -> list[dict]:
        resp = self._aux_sess.get(
            "https://api.fund.eastmoney.com/f10/lsjz",
            params={"fundCode": code, "pageIndex": 1, "pageSize": page_size},
            headers={"Referer": "https://fundf10.eastmoney.com/", "User-Agent": "Mozilla/5.0"},
            timeout=(3.5, 8.0),
            allow_redirects=False,
        )
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("ErrCode") != 0:
            raise ValueError(f"{code} 净值服务异常")
        return payload.get("Data", {}).get("LSJZList", [])


def _expected_open_sessions(after_day: str, through_day: str) -> list[str]:
    """Return official open trading dates strictly after `after_day` and <= `through_day`."""
    closed_by_yr = official_days()
    d_cur = date.fromisoformat(after_day) + timedelta(days=1)
    d_end = date.fromisoformat(through_day)
    sessions: list[str] = []
    while d_cur <= d_end:
        if d_cur.weekday() < 5 and d_cur.year in closed_by_yr and d_cur not in closed_by_yr[d_cur.year]:
            sessions.append(d_cur.isoformat())
        d_cur += timedelta(days=1)
    return sessions


def stitch_qfq_supplement(
    db_bars: list[OhlcvBar],
    qfq_bars: list[OhlcvBar],
    *,
    expected_new_days: Sequence[str] | None = None,
) -> tuple[list[OhlcvBar], float]:
    """Seam-verify and stitch Tencent qfq bars onto split-reconciled DB bars (M2).

    1. Requires `qfq_bars` to contain the overlap anchor `db_bars[-1].timestamp`.
    2. Computes `scale = qfq_anchor.close / db_anchor.close`; if `|scale - 1| > 0.2%` (e.g. a split
       or cash dividend occurred inside the supplement window!), scales all `db_bars` prices by `scale`
       and volumes by `1 / scale`. Note: `db_bars.shares` is left unscaled because cash dividends do
       not alter total shares and supplemented qfq bars carry `shares=None` (no cross-seam share ratio is taken).
    3. Verifies strict trading-session continuity against `expected_new_days` (0 missing completed sessions allowed).
    """
    if not db_bars or not qfq_bars:
        return list(db_bars), 1.0
    anchor_day = db_bars[-1].timestamp
    qfq_map = {b.timestamp: b for b in qfq_bars}
    anchor_qfq = qfq_map.get(anchor_day)
    if anchor_qfq is None:
        raise RuntimeError(f"{db_bars[0].code} 补采K线缺少重叠锚点日 {anchor_day}，拒绝无对账拼接")

    db_close = db_bars[-1].close
    scale = anchor_qfq.close / db_close if db_close > 0 else 1.0
    if not math.isfinite(scale) or scale <= 0:
        raise RuntimeError(f"{db_bars[0].code} 接缝比例异常: {scale}")

    out: list[OhlcvBar]
    if abs(scale - 1.0) > 0.002:
        out = [
            OhlcvBar(
                code=b.code,
                timestamp=b.timestamp,
                open=round(b.open * scale, 6),
                high=round(b.high * scale, 6),
                low=round(b.low * scale, 6),
                close=round(b.close * scale, 6),
                volume=b.volume / scale,
                amount=b.amount,
                shares=b.shares,
            )
            for b in db_bars
        ]
    else:
        scale = 1.0
        out = list(db_bars)

    new_bars = [b for b in sorted(qfq_bars, key=lambda x: x.timestamp) if b.timestamp > anchor_day]
    if expected_new_days is not None:
        got_days = {b.timestamp for b in new_bars}
        missing = [d for d in expected_new_days if d not in got_days]
        if len(missing) > 0:
            raise RuntimeError(f"{db_bars[0].code} 补采日线存在交易日断档，缺失 {len(missing)} 天: {missing[:5]}")

    out.extend(new_bars)
    return out, round(scale, 6)


def load_readonly_history(
    code: str,
    db_path: Path | None = None,
    *,
    supplement_feed: FastMultiSourceFeed | None = None,
    through_day: str | None = None,
    explicit_actions: dict[str, float] | None = None,
) -> tuple[list[OhlcvBar], list[SplitEvent]]:
    """Read-only load of daily OHLCV + ETF shares, split-reconciled and seam-checked."""
    meta = classify_security(code)
    path = db_path or (ROOT / "data/history.sqlite")
    uri = path.resolve().as_uri() + "?mode=ro"
    raw_bars: list[OhlcvBar] = []
    nav_map: dict[str, float] = {}
    with closing(sqlite3.connect(uri, uri=True)) as db:
        rows = db.execute(
            """SELECT d.day, d.open, d.high, d.low, d.close, d.volume, u.shares
               FROM daily d
               LEFT JOIN units u ON u.code = ? AND u.day = d.day
               WHERE d.symbol = ?
               ORDER BY d.day ASC""",
            (meta.code, meta.symbol),
        ).fetchall()
        for day_s, o, h, l, c, vol, sh in rows:
            if through_day and day_s > through_day:
                continue
            if min(o, h, l, c) > 0:
                raw_bars.append(
                    OhlcvBar(meta.code, day_s, float(o), float(h), float(l), float(c), float(vol or 0), 0.0, sh)
                )
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "unit_nav" in tables:
            nav_map = {
                str(d): float(v)
                for d, v in db.execute("SELECT day, nav FROM unit_nav WHERE code=? AND nav>0", (meta.code,))
            }

    adjusted, splits = reconcile_daily_splits(
        raw_bars, kind=meta.kind, explicit_actions=explicit_actions, unit_nav=nav_map, strict=True
    )
    if supplement_feed is not None and adjusted:
        last_day = adjusted[-1].timestamp
        now_t = local_now()
        today_str = now_t.date().isoformat()
        effective_end = through_day or (
            today_str if now_t.hour >= 16 else (now_t.date() - timedelta(days=1)).isoformat()
        )
        if effective_end > last_day:
            cal_gap = (date.fromisoformat(effective_end) - date.fromisoformat(last_day)).days
            req_count = max(30, cal_gap + 15)
            extra = supplement_feed.fetch_recent_daily_qfq(meta.code, last_day, effective_end, count=req_count)
            extra = [
                b
                for b in extra
                if b.timestamp <= effective_end
                and not (b.timestamp == today_str and now_t.hour < 16)
            ]
            if extra:
                expected_days = _expected_open_sessions(last_day, effective_end)
                adjusted, _ = stitch_qfq_supplement(adjusted, extra, expected_new_days=expected_days)
    return adjusted, splits


@dataclass(frozen=True)
class ASharePolicyContext:
    """Strictly point-in-time A-share stabilization policy & broad-base ETF share context."""

    hard_policy_days: tuple[str, ...]
    broad_sync_days: tuple[str, ...]
    broad_computable_days: frozenset[str] = frozenset()

    def evaluate_prior_to(self, trade_day: str, recent_trading_days: Sequence[str]) -> tuple[bool, bool, str]:
        if not recent_trading_days:
            return False, False, "样本预热中"
        window_start = recent_trading_days[max(0, len(recent_trading_days) - 10)]
        pol_hit = any(window_start <= d < trade_day for d in self.hard_policy_days)
        lagged_days = set(recent_trading_days[max(0, len(recent_trading_days) - 10) : -1])
        sync_hits = sum(1 for d in self.broad_sync_days if d in lagged_days)
        flow_hit = sync_hits >= 1
        if pol_hit and flow_hit:
            return True, True, f"强托底共振(稳市政策+宽基同步扩份{sync_hits}次)"
        if pol_hit or sync_hits >= 2:
            why = "近期稳市政策窗口" if pol_hit else f"宽基同步扩份({sync_hits}次)"
            return pol_hit, flow_hit, f"温和托底({why})"
        if flow_hit:
            return False, True, f"局部宽基承接(扩份{sync_hits}次)"
        return False, False, "政策与宽基资金真空(空头期禁接飞刀)"


def load_ashare_policy_context(db_path: Path | None = None) -> ASharePolicyContext:
    path = db_path or (ROOT / "data/history.sqlite")
    if not path.is_file():
        return ASharePolicyContext((), (), frozenset())
    uri = path.resolve().as_uri() + "?mode=ro"
    policy_days: set[str] = set()
    group_daily_shares: dict[str, dict[str, float]] = {}

    with closing(sqlite3.connect(uri, uri=True)) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "articles" in tables:
            for day_s, title, source in db.execute("SELECT day, title, source FROM articles WHERE day IS NOT NULL"):
                text = str(title or "")
                if (source == "huijin" and ("增持" in text or "ETF" in text)) or HARD_POLICY_PATTERN.search(text):
                    policy_days.add(str(day_s)[:10])

        if "daily" in tables and "units" in tables:
            for grp, codes in BROAD_BASE_GROUPS.items():
                per_code: list[dict[str, float]] = []
                for code in codes:
                    bars, _ = load_readonly_history(code, path)
                    per_code.append({b.timestamp: b.shares for b in bars if b.shares is not None and b.shares > 0})
                common_days = sorted(set.intersection(*(set(m.keys()) for m in per_code))) if per_code else []
                group_daily_shares[grp] = {d: sum(m[d] for m in per_code) for d in common_days}

    all_common = (
        sorted(set.intersection(*(set(m.keys()) for m in group_daily_shares.values())))
        if len(group_daily_shares) == len(BROAD_BASE_GROUPS)
        else []
    )
    sync_days: list[str] = []
    for idx in range(1, len(all_common)):
        d_prev, d_cur = all_common[idx - 1], all_common[idx]
        expanding = sum(
            1 for grp in BROAD_BASE_GROUPS if group_daily_shares[grp][d_cur] > group_daily_shares[grp][d_prev]
        )
        if expanding >= 3:
            sync_days.append(d_cur)

    return ASharePolicyContext(tuple(sorted(policy_days)), tuple(sync_days), frozenset(all_common[1:]))


@dataclass
class TradeFill:
    timestamp: str
    side: str          # "buy" | "sell"
    shares: int
    price: float
    fee: float
    note: str
    realized_pnl: float = 0.0


@dataclass
class BacktestResult:
    strategy: str
    code: str
    start_day: str
    end_day: str
    active_bars: int
    initial_cash: float
    final_equity: float
    total_return_pct: float
    annualized_pct: float | None
    max_drawdown_pct: float
    calmar: float | None
    trade_count: int
    total_fees: float
    time_in_market_pct: float
    missing_shares_pct: float
    max_single_win_share_pct: float
    ending_shares: int
    ending_cash: float
    vacuum_days_pct: float = 0.0
    fills: list[TradeFill] = field(default_factory=list)
    next_session_orders: list[str] = field(default_factory=list)


def _bar_price_limits(bar: OhlcvBar, prev_close: float, decimals: int) -> tuple[float, float, bool, bool]:
    pct = daily_limit_pct(bar.code)
    lim_up = round_tick(prev_close * (1.0 + pct), decimals)
    lim_dn = round_tick(prev_close * (1.0 - pct), decimals)
    locked_up = bar.open >= lim_up and bar.low >= lim_up
    locked_dn = bar.open <= lim_dn and bar.high <= lim_dn
    return lim_up, lim_dn, locked_up, locked_dn


def _try_limit_buy(bar: OhlcvBar, limit_p: float, decimals: int, lim_up: float, locked_up: bool, exec_cfg: ExecutionConfig) -> float | None:
    if locked_up or limit_p <= 0:
        return None
    tick = 10 ** (-decimals)
    if exec_cfg.strict:
        # Must either gap open below limit_p or penetrate limit_p by >= 1 tick
        if bar.open < limit_p:
            return round_tick(min(limit_p, min(lim_up, bar.open + tick)), decimals)
        if bar.low <= round_tick(limit_p - tick, decimals):
            return round_tick(limit_p, decimals)
        return None
    if bar.low <= limit_p:
        return round_tick(min(bar.open, limit_p), decimals)
    return None


def _try_limit_sell(bar: OhlcvBar, target_p: float, decimals: int, lim_dn: float, locked_dn: bool, exec_cfg: ExecutionConfig) -> float | None:
    if locked_dn:
        return None
    tick = 10 ** (-decimals)
    if exec_cfg.strict:
        if bar.open > target_p:
            return round_tick(max(target_p, max(lim_dn, bar.open - tick)), decimals)
        if bar.high >= round_tick(target_p + tick, decimals):
            return round_tick(target_p, decimals)
        return None
    if bar.high >= target_p:
        return round_tick(max(bar.open, target_p), decimals)
    return None


def _try_stop_sell(bar: OhlcvBar, stop_p: float, decimals: int, lim_dn: float, locked_dn: bool, exec_cfg: ExecutionConfig) -> float | None:
    if locked_dn or bar.low > stop_p:
        return None
    tick = 10 ** (-decimals) if exec_cfg.strict else 0.0
    raw = min(bar.open, stop_p) - tick
    return round_tick(max(lim_dn, raw), decimals)


def _try_open_buy(bar: OhlcvBar, decimals: int, lim_up: float, locked_up: bool, exec_cfg: ExecutionConfig) -> float | None:
    if locked_up:
        return None
    tick = 10 ** (-decimals) if exec_cfg.strict else 0.0
    return round_tick(min(lim_up, bar.open + tick), decimals)


def _try_open_sell(bar: OhlcvBar, decimals: int, lim_dn: float, locked_dn: bool, exec_cfg: ExecutionConfig) -> float | None:
    if locked_dn:
        return None
    tick = 10 ** (-decimals) if exec_cfg.strict else 0.0
    return round_tick(max(lim_dn, bar.open - tick), decimals)


def _compute_metrics(
    strategy: str,
    bars: list[OhlcvBar],
    warmup: int,
    initial_cash: float,
    equity_curve: list[float],
    exposed_days: int,
    ending_shares: int,
    ending_cash: float,
    fills: list[TradeFill],
    next_orders: list[str] | None = None,
    vacuum_days: int = 0,
) -> BacktestResult:
    active_slice = bars[warmup:] if len(bars) > warmup else bars
    active_eq = equity_curve[warmup:] if len(equity_curve) > warmup else equity_curve
    n_act = max(len(active_slice), 1)
    final_eq = round(active_eq[-1], 2) if active_eq else initial_cash
    tot_ret = (final_eq / initial_cash - 1.0) * 100.0 if initial_cash > 0 else 0.0

    # Nice-to-Have #5: suppress noisy annualized extrapolations on short windows (<2 trading years = 488 bars)
    ann: float | None = None
    calmar: float | None = None
    peak = initial_cash
    max_dd = 0.0
    for eq in active_eq:
        if eq > peak:
            peak = eq
        dd = (eq / peak - 1.0) * 100.0 if peak > 0 else 0.0
        if dd < max_dd:
            max_dd = dd
    if len(active_slice) >= 488 and final_eq > 0 and initial_cash > 0:
        years = len(active_slice) / 244.0
        ann = round(((final_eq / initial_cash) ** (1.0 / years) - 1.0) * 100.0, 2)
        if max_dd < -0.01:
            calmar = round(ann / abs(max_dd), 2)
    elif max_dd < -0.01:
        # Period return-to-drawdown ratio when sample < 488 sessions
        calmar = round(tot_ret / abs(max_dd), 2)

    fees = round(sum(f.fee for f in fills), 2)
    tim = round(100.0 * exposed_days / n_act, 1)
    miss_sh = round(100.0 * sum(1 for b in active_slice if b.shares is None) / n_act, 1)

    pos_wins = [f.realized_pnl for f in fills if f.side == "sell" and f.realized_pnl > 0]
    tot_pos_win = sum(pos_wins)
    max_win_share = round(100.0 * max(pos_wins) / tot_pos_win, 1) if tot_pos_win > 0 else 0.0

    return BacktestResult(
        strategy=strategy,
        code=bars[0].code if bars else "",
        start_day=active_slice[0].timestamp if active_slice else "",
        end_day=active_slice[-1].timestamp if active_slice else "",
        active_bars=len(active_slice),
        initial_cash=initial_cash,
        final_equity=final_eq,
        total_return_pct=round(tot_ret, 2),
        annualized_pct=ann,
        max_drawdown_pct=round(max_dd, 2),
        calmar=calmar,
        trade_count=len(fills),
        total_fees=fees,
        time_in_market_pct=tim,
        missing_shares_pct=miss_sh,
        max_single_win_share_pct=max_win_share,
        ending_shares=ending_shares,
        ending_cash=round(ending_cash, 2),
        vacuum_days_pct=round(100.0 * vacuum_days / n_act, 1),
        fills=fills,
        next_session_orders=next_orders or [],
    )


def backtest_buy_and_hold(
    bars: list[OhlcvBar],
    initial_cash: float = STANDARD_BENCHMARK_CASH,
    decimals: int = 3,
    kind: str = "etf",
    *,
    warmup: int = WARMUP_BARS,
    exec_cfg: ExecutionConfig = ExecutionConfig(),
) -> BacktestResult:
    """Aligned Buy & Hold benchmark entering at `bars[warmup].open` (M4 #5)."""
    if not bars:
        raise ValueError("回测K线为空")
    cash = initial_cash
    shares = 0
    fills: list[TradeFill] = []
    eq_curve: list[float] = []
    exposed = 0
    entry_idx = min(warmup, len(bars) - 1)

    for i, bar in enumerate(bars):
        if i == entry_idx and shares == 0:
            prev_c = bars[i - 1].close if i > 0 else bar.open
            lim_up, _, locked_up, _ = _bar_price_limits(bar, prev_c, decimals)
            fill_p = _try_open_buy(bar, decimals, lim_up, locked_up, exec_cfg)
            if fill_p is not None and fill_p > 0:
                max_lots = int((cash - 1.0) // (fill_p * 100.0))
                if max_lots > 0:
                    qty = max_lots * 100
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        shares += qty
                        fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, "同起点建仓持有"))
                else:
                    entry_idx = min(entry_idx + 1, len(bars) - 1)
            else:
                entry_idx = min(entry_idx + 1, len(bars) - 1)

        if i >= warmup and shares > 0:
            exposed += 1
        eq_curve.append(cash + shares * bar.close)

    return _compute_metrics("Buy&Hold(同窗口基准)", bars, warmup, initial_cash, eq_curve, exposed, shares, cash, fills)


def backtest_left_grid_d(
    bars: list[OhlcvBar],
    initial_cash: float = STANDARD_BENCHMARK_CASH,
    decimals: int = 3,
    kind: str = "etf",
    *,
    warmup: int = WARMUP_BARS,
    exec_cfg: ExecutionConfig = ExecutionConfig(),
    tier_drawdowns: tuple[float, ...] = (0.08, 0.12, 0.16, 0.20),
    rebound_take_pct: float = 0.055,
    stop_floor_drawdown: float = 0.25,
) -> BacktestResult:
    """Pure price-drawdown left-side staged limit-order baseline (zero same-bar open/low lookahead, M3)."""
    if not bars:
        raise ValueError("回测K线为空")
    cash = initial_cash
    total_shares = 0
    fills: list[TradeFill] = []
    eq_curve: list[float] = []
    exposed = 0
    tranche_budget = initial_cash / max(len(tier_drawdowns), 1)
    tranches: list[dict] = []
    used_tiers: set[int] = set()

    for i, bar in enumerate(bars):
        if i < warmup:
            eq_curve.append(cash + total_shares * bar.close)
            continue

        prev_c = bars[i - 1].close
        lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(bar, prev_c, decimals)
        ref_high = max(b.high for b in bars[i - 20 : i])
        if prev_c >= ref_high * 0.98 and not tranches:
            used_tiers.clear()

        stop_floor = round_tick(ref_high * (1.0 - stop_floor_drawdown), decimals)
        # M3 fix: strictly `i-1` close decides whether evening buy orders are placed!
        can_place_buys = prev_c >= stop_floor
        bought_today = False

        if can_place_buys:
            for t_idx, dd in enumerate(tier_drawdowns):
                if t_idx in used_tiers:
                    continue
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                fill_p = _try_limit_buy(bar, limit_buy, decimals, lim_up, locked_up, exec_cfg)
                if fill_p is not None:
                    lots = int(min(tranche_budget, cash - 1.0) // (fill_p * 100.0))
                    if lots > 0:
                        qty = lots * 100
                        amt = qty * fill_p
                        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                        if amt + fee <= cash:
                            cash -= amt + fee
                            total_shares += qty
                            tranches.append(
                                {"tier": t_idx, "shares": qty, "buy_price": fill_p, "buy_fee": fee, "buy_day_idx": i}
                            )
                            used_tiers.add(t_idx)
                            fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, f"网格买档#{t_idx+1}"))
                            bought_today = True
                    break

        sellable_tranches = [t for t in tranches if t["buy_day_idx"] < i]
        if not bought_today and sellable_tranches:
            for tr in list(sellable_tranches):
                target_sell = round_tick(tr["buy_price"] * (1.0 + rebound_take_pct), decimals)
                fill_p = _try_limit_sell(bar, target_sell, decimals, lim_dn, locked_dn, exec_cfg)
                if fill_p is not None:
                    qty = tr["shares"]
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - (qty * tr["buy_price"] + tr["buy_fee"])
                    cash += amt - fee
                    total_shares -= qty
                    tranches.remove(tr)
                    used_tiers.discard(tr["tier"])
                    fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, f"网格止盈#{tr['tier']+1}", pnl))
                    break

        if total_shares > 0:
            exposed += 1
        eq_curve.append(cash + total_shares * bar.close)

    next_orders: list[str] = []
    if len(bars) >= warmup:
        ref_high = max(b.high for b in bars[-20:])
        for t_idx, dd in enumerate(tier_drawdowns):
            if t_idx not in used_tiers:
                lp = round_tick(ref_high * (1.0 - dd), decimals)
                next_orders.append(f"买档#{t_idx+1}: {lp:.{decimals}f}")
                break
        for tr in tranches:
            sp = round_tick(tr["buy_price"] * (1.0 + rebound_take_pct), decimals)
            next_orders.append(f"卖档#{tr['tier']+1}: {tr['shares']}份 @ {sp:.{decimals}f}")

    return _compute_metrics(
        "D-Grid(纯价格左侧分档)", bars, warmup, initial_cash, eq_curve, exposed, total_shares, cash, fills, next_orders
    )


def _lagged_etf_flow_confirmed(bars: list[OhlcvBar], idx_prev: int) -> bool:
    """Strictly lagged ETF share expansion (`<= idx_prev - 1`). Never substitutes volume when shares missing (M2)."""
    s_now = bars[idx_prev - 1].shares if idx_prev >= 1 else None
    s_prev1 = bars[idx_prev - 2].shares if idx_prev >= 2 else None
    s_prev5 = bars[idx_prev - 6].shares if idx_prev >= 6 else None
    if s_now is None:
        return False
    if s_prev1 is not None and s_prev1 > 0 and s_now > s_prev1:
        return True
    if s_prev5 is not None and s_prev5 > 0 and (s_now / s_prev5 - 1.0) >= 0.005:
        return True
    return False


def backtest_naive_ma40_cap(
    bars: list[OhlcvBar],
    initial_cash: float = STANDARD_BENCHMARK_CASH,
    decimals: int = 3,
    kind: str = "etf",
    *,
    warmup: int = WARMUP_BARS,
    exec_cfg: ExecutionConfig = ExecutionConfig(),
    core_pct: float = 0.38,
) -> BacktestResult:
    """N2 matched baseline: simple MA40 trend filter + fixed 38% position cap + trailing exit, NO policy & NO tactical dips."""
    if not bars:
        raise ValueError("回测K线为空")
    cash = initial_cash
    core_shares = 0
    core_cost_yuan = 0.0
    core_buy_day = -1
    core_peak = 0.0
    fills: list[TradeFill] = []
    eq_curve: list[float] = []
    exposed = 0

    for i, bar in enumerate(bars):
        if i < warmup:
            eq_curve.append(cash)
            continue

        prev_c = bars[i - 1].close
        lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(bar, prev_c, decimals)
        prev_closes = [b.close for b in bars[i - 40 : i]]
        ma20 = sum(prev_closes[-20:]) / 20.0
        ma40 = sum(prev_closes) / 40.0
        ma20_prev = sum(b.close for b in bars[i - 21 : i - 1]) / 20.0
        trs = [
            max(
                bars[k].high - bars[k].low,
                abs(bars[k].high - bars[k - 1].close),
                abs(bars[k].low - bars[k - 1].close),
            )
            / (bars[k - 1].close if bars[k - 1].close > 0 else 1.0)
            for k in range(i - 14, i)
        ]
        atr_pct = max(0.015, min(0.055, sum(trs) / len(trs)))

        if core_shares > 0:
            core_peak = max(core_peak, bars[i - 1].high)
        trailing_hit = core_shares > 0 and core_peak > 0 and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        equity_prev = cash + core_shares * prev_c

        if trend_broken and core_shares > 0 and core_buy_day < i:
            fill_p = _try_open_sell(bar, decimals, lim_dn, locked_dn, exec_cfg)
            if fill_p is not None:
                qty = core_shares
                amt = qty * fill_p
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - core_cost_yuan
                cash += amt - fee
                core_shares = 0
                core_cost_yuan = 0.0
                core_peak = 0.0
                fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, "朴素MA40止盈/破位退出", pnl))
        elif trend_up and core_shares == 0:
            fill_p = _try_open_buy(bar, decimals, lim_up, locked_up, exec_cfg)
            if fill_p is not None and fill_p > 0:
                lots = int(min(cash - 1.0, equity_prev * core_pct) // (fill_p * 100.0))
                if lots > 0:
                    qty = lots * 100
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        core_shares = qty
                        core_cost_yuan = amt + fee
                        core_buy_day = i
                        core_peak = fill_p
                        fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, f"朴素MA40建仓({int(core_pct*100)}%)"))

        if core_shares > 0:
            exposed += 1
        eq_curve.append(cash + core_shares * bar.close)

    return _compute_metrics(
        f"Naive-MA40-Cap(朴素MA40+{int(core_pct*100)}%无政策无战术仓)",
        bars,
        warmup,
        initial_cash,
        eq_curve,
        exposed,
        core_shares,
        cash,
        fills,
    )


def backtest_retail_policy_shield(
    bars: list[OhlcvBar],
    policy_ctx: ASharePolicyContext,
    initial_cash: float = STANDARD_BENCHMARK_CASH,
    decimals: int = 3,
    kind: str = "etf",
    *,
    warmup: int = WARMUP_BARS,
    exec_cfg: ExecutionConfig = ExecutionConfig(),
    macro_mode: str = "original",  # "original" | "always_true" | "always_false"
    label: str | None = None,
) -> BacktestResult:
    """Primary verification strategy: 35%–42% trend core + policy-vacuum freeze + stop-first T+1 execution."""
    if not bars:
        raise ValueError("回测K线为空")
    cash = initial_cash
    core_shares = 0
    core_cost_yuan = 0.0
    core_buy_day = -1
    core_peak = 0.0
    tactical_tranches: list[dict] = []
    used_tiers: set[int] = set()
    fills: list[TradeFill] = []
    eq_curve: list[float] = []
    exposed = 0
    vacuum_days = 0
    tier_mults = (1.8, 2.7)

    for i, bar in enumerate(bars):
        if i < warmup:
            eq_curve.append(cash)
            continue

        prev_c = bars[i - 1].close
        lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(bar, prev_c, decimals)
        prior_days = [b.timestamp for b in bars[max(0, i - 12) : i]]
        if macro_mode == "always_true":
            macro_shield = True
        elif macro_mode == "always_false":
            macro_shield = False
        else:
            pol_ok, broad_ok, _ = policy_ctx.evaluate_prior_to(bar.timestamp, prior_days)
            macro_shield = pol_ok or broad_ok
        if not macro_shield:
            vacuum_days += 1

        prev_closes = [b.close for b in bars[i - 40 : i]]
        ma20 = sum(prev_closes[-20:]) / 20.0
        ma40 = sum(prev_closes) / 40.0
        ma20_prev = sum(b.close for b in bars[i - 21 : i - 1]) / 20.0

        trs = [
            max(
                bars[k].high - bars[k].low,
                abs(bars[k].high - bars[k - 1].close),
                abs(bars[k].low - bars[k - 1].close),
            )
            / (bars[k - 1].close if bars[k - 1].close > 0 else 1.0)
            for k in range(i - 14, i)
        ]
        atr_pct = max(0.015, min(0.055, sum(trs) / len(trs)))

        if core_shares > 0:
            core_peak = max(core_peak, bars[i - 1].high)
        trailing_hit = core_shares > 0 and core_peak > 0 and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        ref_high = max(b.high for b in bars[i - 20 : i])
        total_before = core_shares + sum(t["shares"] for t in tactical_tranches)
        equity_prev = cash + total_before * prev_c

        # STEP 1 (M4 #3): Evaluate protective stop-losses & trend-break exits FIRST (never skipped by buys!)
        exited_today = False
        if trend_broken and core_shares > 0 and core_buy_day < i:
            fill_p = _try_open_sell(bar, decimals, lim_dn, locked_dn, exec_cfg)
            if fill_p is not None:
                qty = core_shares
                amt = qty * fill_p
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - core_cost_yuan
                cash += amt - fee
                core_shares = 0
                core_cost_yuan = 0.0
                core_peak = 0.0
                fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, "底仓止盈/破位退出", pnl))
                exited_today = True

        for tr in list(tactical_tranches):
            if tr["buy_day_idx"] >= i:
                continue
            stop_loss_p = round_tick(tr["buy_price"] * 0.93, decimals)
            fill_p = _try_stop_sell(bar, stop_loss_p, decimals, lim_dn, locked_dn, exec_cfg)
            if fill_p is not None:
                qty = tr["shares"]
                amt = qty * fill_p
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - (qty * tr["buy_price"] + tr["buy_fee"])
                cash += amt - fee
                tactical_tranches.remove(tr)
                fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, f"护盾-7%止损#{tr['tier']+1}", pnl))
                exited_today = True

        # STEP 2: Entries (only using pre-session `prev_c` conditions — zero `bar.open` / `bar.low` lookahead, M3!)
        bought_today = False
        if not exited_today and trend_up and core_shares == 0:
            core_pct = 0.42 if macro_shield else 0.35
            core_budget = min(cash - 1.0, equity_prev * core_pct)
            fill_p = _try_open_buy(bar, decimals, lim_up, locked_up, exec_cfg)
            if fill_p is not None and fill_p > 0:
                lots = int(core_budget // (fill_p * 100.0))
                if lots > 0:
                    qty = lots * 100
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        core_shares = qty
                        core_cost_yuan = amt + fee
                        core_buy_day = i
                        core_peak = fill_p
                        fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, f"顺势底仓({int(core_pct*100)}%)"))
                        bought_today = True

        stop_floor = round_tick(ref_high * (1.0 - max(0.19, 4.0 * atr_pct)), decimals)
        allow_dip = _lagged_etf_flow_confirmed(bars, i - 1) and (prev_c >= ma40 or macro_shield) and prev_c >= stop_floor
        if not exited_today and not bought_today and allow_dip and len(tactical_tranches) < 2:
            tranche_budget = equity_prev * 0.15
            for t_idx, mult in enumerate(tier_mults):
                if t_idx in used_tiers:
                    continue
                min_dd = 0.065 * (t_idx + 1) if prev_c >= ma40 else (0.095 + 0.045 * t_idx)
                dd = min(0.20, max(min_dd, mult * atr_pct))
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                fill_p = _try_limit_buy(bar, limit_buy, decimals, lim_up, locked_up, exec_cfg)
                if fill_p is not None:
                    lots = int(min(tranche_budget, cash - 1.0) // (fill_p * 100.0))
                    if lots > 0:
                        qty = lots * 100
                        amt = qty * fill_p
                        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                        if amt + fee <= cash:
                            cash -= amt + fee
                            tactical_tranches.append(
                                {"tier": t_idx, "shares": qty, "buy_price": fill_p, "buy_fee": fee, "buy_day_idx": i}
                            )
                            used_tiers.add(t_idx)
                            fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, f"护盾低吸#{t_idx+1}"))
                            bought_today = True
                    break

        # STEP 3: Tactical profit-taking on previously held unlocked tranches (only if no buy/stop on this bar)
        if not exited_today and not bought_today and tactical_tranches:
            rebound_pct = max(0.045, 1.7 * atr_pct)
            for tr in [t for t in tactical_tranches if t["buy_day_idx"] < i]:
                target_sell = round_tick(tr["buy_price"] * (1.0 + rebound_pct), decimals)
                fill_p = _try_limit_sell(bar, target_sell, decimals, lim_dn, locked_dn, exec_cfg)
                if fill_p is not None:
                    qty = tr["shares"]
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - (qty * tr["buy_price"] + tr["buy_fee"])
                    cash += amt - fee
                    tactical_tranches.remove(tr)
                    used_tiers.discard(tr["tier"])
                    fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, f"护盾止盈#{tr['tier']+1}", pnl))
                    break

        if prev_c >= ref_high * 0.985 and not tactical_tranches:
            used_tiers.clear()

        total_shares = core_shares + sum(t["shares"] for t in tactical_tranches)
        if total_shares > 0:
            exposed += 1
        eq_curve.append(cash + total_shares * bar.close)

    next_orders: list[str] = []
    if len(bars) >= warmup:
        prior_days = [b.timestamp for b in bars[-11:]]
        pol_ok, broad_ok, macro_label = policy_ctx.evaluate_prior_to("9999-12-31", prior_days)
        ma40_now = sum(b.close for b in bars[-40:]) / 40.0
        is_bull = bars[-1].close >= ma40_now
        etf_ok = _lagged_etf_flow_confirmed(bars, len(bars) - 1)
        allow_next = etf_ok and (is_bull or pol_ok or broad_ok)
        sh_note = "近期份额未入库" if bars[-2].shares is None else ("份额承接通过" if etf_ok else "份额未扩份")
        next_orders.append(f"温度计:{macro_label}／{sh_note}／允许低吸={'是' if allow_next else '否'}")

    total_end_shares = core_shares + sum(t["shares"] for t in tactical_tranches)
    return _compute_metrics(
        label or "Trend-Cap-Shield(主验证·MA40趋势+35%-42%仓位上限)",
        bars,
        warmup,
        initial_cash,
        eq_curve,
        exposed,
        total_end_shares,
        cash,
        fills,
        next_orders,
        vacuum_days=vacuum_days,
    )


def backtest_policy_hunter(
    bars: list[OhlcvBar],
    policy_ctx: ASharePolicyContext,
    initial_cash: float = STANDARD_BENCHMARK_CASH,
    decimals: int = 3,
    kind: str = "etf",
    *,
    warmup: int = WARMUP_BARS,
    exec_cfg: ExecutionConfig = ExecutionConfig(),
    max_core_pct: float = 0.78,
    core_hard_stop_pct: float = 0.12,
    label: str | None = None,
) -> BacktestResult:
    """Shadow strategy: trend + policy-pit promotion with pyramid DISABLED and hard stop on promoted core.

    Set `max_core_pct=0.42` for Equal-Cap ablation against `Policy-Shield` (isolating timing vs beta!).
    """
    if not bars:
        raise ValueError("回测K线为空")
    cash = initial_cash
    core_shares = 0
    core_cost_yuan = 0.0
    core_buy_day = -1
    core_peak = 0.0
    tactical_tranches: list[dict] = []
    used_tiers: set[int] = set()
    fills: list[TradeFill] = []
    eq_curve: list[float] = []
    exposed = 0
    tier_mults = (1.6, 2.5)
    tranche_pct = min(0.22, max_core_pct * 0.35) if max_core_pct <= 0.45 else 0.22

    for i, bar in enumerate(bars):
        if i < warmup:
            eq_curve.append(cash)
            continue

        prev_c = bars[i - 1].close
        lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(bar, prev_c, decimals)
        prior_days = [b.timestamp for b in bars[max(0, i - 12) : i]]
        pol_ok, broad_ok, _ = policy_ctx.evaluate_prior_to(bar.timestamp, prior_days)
        macro_shield = pol_ok or broad_ok

        prev_closes = [b.close for b in bars[i - 40 : i]]
        ma20 = sum(prev_closes[-20:]) / 20.0
        ma40 = sum(prev_closes) / 40.0
        ma20_prev = sum(b.close for b in bars[i - 21 : i - 1]) / 20.0

        trs = [
            max(
                bars[k].high - bars[k].low,
                abs(bars[k].high - bars[k - 1].close),
                abs(bars[k].low - bars[k - 1].close),
            )
            / (bars[k - 1].close if bars[k - 1].close > 0 else 1.0)
            for k in range(i - 14, i)
        ]
        atr_pct = max(0.015, min(0.055, sum(trs) / len(trs)))

        # Pre-open promotion using strictly `i-1` close (respecting `max_core_pct` cap)
        total_before = core_shares + sum(t["shares"] for t in tactical_tranches)
        equity_prev = cash + total_before * prev_c
        if prev_c > ma20 and prev_c > ma40 and tactical_tranches:
            for tr in list(tactical_tranches):
                if tr["buy_day_idx"] < i and prev_c > tr["buy_price"]:
                    if (core_shares + tr["shares"]) * prev_c <= equity_prev * (max_core_pct + 0.06):
                        core_shares += tr["shares"]
                        core_cost_yuan += tr["shares"] * tr["buy_price"] + tr["buy_fee"]
                        core_buy_day = max(core_buy_day, tr["buy_day_idx"])
                        core_peak = max(core_peak, bars[i - 1].high, tr["buy_price"])
                        tactical_tranches.remove(tr)
                        used_tiers.discard(tr["tier"])

        if core_shares > 0:
            core_peak = max(core_peak, bars[i - 1].high)
        trail_drop = max(0.13, min(0.20, 3.4 * atr_pct))
        trailing_hit = core_shares > 0 and core_peak > 0 and prev_c < core_peak * (1.0 - trail_drop)
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.997 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.972 and ma20 < ma20_prev) or trailing_hit
        ref_high = max(b.high for b in bars[i - 20 : i])

        # STEP 1: Independent hard stop & trend-break exit FIRST (including promoted core hard stop!)
        exited_today = False
        if core_shares > 0 and core_buy_day < i:
            avg_core_cost = core_cost_yuan / core_shares
            core_stop_p = round_tick(avg_core_cost * (1.0 - core_hard_stop_pct), decimals)
            stop_fill = _try_stop_sell(bar, core_stop_p, decimals, lim_dn, locked_dn, exec_cfg)
            if stop_fill is not None:
                qty = core_shares
                amt = qty * stop_fill
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - core_cost_yuan
                cash += amt - fee
                core_shares = 0
                core_cost_yuan = 0.0
                core_peak = 0.0
                fills.append(TradeFill(bar.timestamp, "sell", qty, stop_fill, fee, "主仓硬止损保护", pnl))
                exited_today = True
            elif trend_broken:
                open_fill = _try_open_sell(bar, decimals, lim_dn, locked_dn, exec_cfg)
                if open_fill is not None:
                    qty = core_shares
                    amt = qty * open_fill
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - core_cost_yuan
                    cash += amt - fee
                    core_shares = 0
                    core_cost_yuan = 0.0
                    core_peak = 0.0
                    fills.append(TradeFill(bar.timestamp, "sell", qty, open_fill, fee, "主仓移动止盈/破位退出", pnl))
                    exited_today = True

        for tr in list(tactical_tranches):
            if tr["buy_day_idx"] >= i:
                continue
            stop_loss_p = round_tick(tr["buy_price"] * 0.925, decimals)
            fill_p = _try_stop_sell(bar, stop_loss_p, decimals, lim_dn, locked_dn, exec_cfg)
            if fill_p is not None:
                qty = tr["shares"]
                amt = qty * fill_p
                fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                pnl = amt - fee - (qty * tr["buy_price"] + tr["buy_fee"])
                cash += amt - fee
                tactical_tranches.remove(tr)
                fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, f"伏击仓-7.5%止损#{tr['tier']+1}", pnl))
                exited_today = True

        # STEP 2: Trend Core entry (pyramid OFF per audit Section 4)
        bought_today = False
        target_pct = max_core_pct if macro_shield else max(0.35, max_core_pct - 0.07)
        if not exited_today and trend_up and core_shares * prev_c < equity_prev * (target_pct * 0.70):
            add_budget = min(cash - 1.0, max(0.0, equity_prev * target_pct - core_shares * prev_c))
            fill_p = _try_open_buy(bar, decimals, lim_up, locked_up, exec_cfg)
            if fill_p is not None and fill_p > 0:
                lots = int(add_budget // (fill_p * 100.0))
                if lots > 0:
                    qty = lots * 100
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                    if amt + fee <= cash:
                        cash -= amt + fee
                        core_shares += qty
                        core_cost_yuan += amt + fee
                        core_buy_day = i
                        core_peak = max(core_peak, fill_p)
                        fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, f"顺势主仓({int(target_pct*100)}%)"))
                        bought_today = True

        # STEP 3: Policy-gated left-side dip ambush (strictly pre-session `prev_c >= stop_floor`, M3)
        stop_floor = round_tick(ref_high * (1.0 - max(0.20, 4.2 * atr_pct)), decimals)
        cur_invested = (core_shares + sum(t["shares"] for t in tactical_tranches)) * prev_c
        allow_dip = (
            _lagged_etf_flow_confirmed(bars, i - 1)
            and (prev_c >= ma40 or macro_shield)
            and prev_c >= stop_floor
            and cur_invested < equity_prev * max_core_pct
        )
        if not exited_today and not bought_today and allow_dip and len(tactical_tranches) < 2:
            tranche_budget = min(equity_prev * tranche_pct, max(0.0, equity_prev * max_core_pct - cur_invested))
            for t_idx, mult in enumerate(tier_mults):
                if t_idx in used_tiers:
                    continue
                min_dd = 0.055 * (t_idx + 1) if prev_c >= ma40 else (0.085 + 0.045 * t_idx)
                dd = min(0.20, max(min_dd, mult * atr_pct))
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                fill_p = _try_limit_buy(bar, limit_buy, decimals, lim_up, locked_up, exec_cfg)
                if fill_p is not None:
                    lots = int(min(tranche_budget, cash - 1.0) // (fill_p * 100.0))
                    if lots > 0:
                        qty = lots * 100
                        amt = qty * fill_p
                        fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                        if amt + fee <= cash:
                            cash -= amt + fee
                            tactical_tranches.append(
                                {"tier": t_idx, "shares": qty, "buy_price": fill_p, "buy_fee": fee, "buy_day_idx": i}
                            )
                            used_tiers.add(t_idx)
                            fills.append(TradeFill(bar.timestamp, "buy", qty, fill_p, fee, f"托底伏击#{t_idx+1}"))
                            bought_today = True
                    break

        # STEP 4: Weak-rebound harvest (<MA20 only; >=MA20 promotes to core)
        if not exited_today and not bought_today and tactical_tranches and prev_c < ma20:
            rebound_pct = max(0.06, 2.0 * atr_pct)
            for tr in [t for t in tactical_tranches if t["buy_day_idx"] < i]:
                target_sell = round_tick(tr["buy_price"] * (1.0 + rebound_pct), decimals)
                fill_p = _try_limit_sell(bar, target_sell, decimals, lim_dn, locked_dn, exec_cfg)
                if fill_p is not None:
                    qty = tr["shares"]
                    amt = qty * fill_p
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    pnl = amt - fee - (qty * tr["buy_price"] + tr["buy_fee"])
                    cash += amt - fee
                    tactical_tranches.remove(tr)
                    used_tiers.discard(tr["tier"])
                    fills.append(TradeFill(bar.timestamp, "sell", qty, fill_p, fee, f"弱反抽止盈#{tr['tier']+1}", pnl))
                    break

        if prev_c >= ref_high * 0.985 and not tactical_tranches:
            used_tiers.clear()

        total_shares = core_shares + sum(t["shares"] for t in tactical_tranches)
        if total_shares > 0:
            exposed += 1
        eq_curve.append(cash + total_shares * bar.close)

    strat_name = label or (
        "Trend-Cap-Hunter-EqualCap(同42%仓位上限对照)"
        if max_core_pct <= 0.45
        else f"Trend-Cap-Hunter(影子观察·{int(max_core_pct*100)}%上限无金字塔)"
    )
    total_end_shares = core_shares + sum(t["shares"] for t in tactical_tranches)
    return _compute_metrics(strat_name, bars, warmup, initial_cash, eq_curve, exposed, total_end_shares, cash, fills)


def run_macro_filter_ablation(
    bars: list[OhlcvBar],
    policy_ctx: ASharePolicyContext,
    meta: SecurityMeta,
    exec_cfg: ExecutionConfig,
    shifts: int = MC_TRIALS,
    seed: int = 20261224,
) -> dict[str, object]:
    """N1 3-way ablation: original vs macro_shield Always-True vs Always-False vs circularly shifted broad_sync_days."""
    res_orig = backtest_retail_policy_shield(
        bars, policy_ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg, macro_mode="original"
    )
    res_true = backtest_retail_policy_shield(
        bars, policy_ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg, macro_mode="always_true"
    )
    res_false = backtest_retail_policy_shield(
        bars, policy_ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg, macro_mode="always_false"
    )

    cal_days = sorted(policy_ctx.broad_computable_days)
    sync_set = set(policy_ctx.broad_sync_days)
    flags = [d in sync_set for d in cal_days]
    m = len(cal_days)
    rng = random.Random(seed)
    shifted_returns: list[float] = []
    if m > 20:
        for _ in range(shifts):
            offset = rng.randint(10, m - 10)
            rot_days = tuple(cal_days[idx] for idx in range(m) if flags[(idx - offset) % m])
            rot_ctx = ASharePolicyContext(
                hard_policy_days=policy_ctx.hard_policy_days,
                broad_sync_days=rot_days,
                broad_computable_days=policy_ctx.broad_computable_days,
            )
            r_rot = backtest_retail_policy_shield(
                bars, rot_ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg, macro_mode="original"
            )
            shifted_returns.append(r_rot.total_return_pct)

    shifted_sorted = sorted(shifted_returns)
    if shifted_sorted:
        p10 = shifted_sorted[int(0.10 * (len(shifted_sorted) - 1))]
        p50 = median(shifted_sorted)
        p90 = shifted_sorted[int(0.90 * (len(shifted_sorted) - 1))]
        orig_pctile = round(100.0 * sum(1 for x in shifted_sorted if x <= res_orig.total_return_pct) / len(shifted_sorted), 1)
    else:
        p10 = p50 = p90 = res_orig.total_return_pct
        orig_pctile = 50.0

    return {
        "vacuum_days_pct": res_orig.vacuum_days_pct,
        "orig_ret": res_orig.total_return_pct,
        "orig_dd": res_orig.max_drawdown_pct,
        "always_true_ret": res_true.total_return_pct,
        "always_true_dd": res_true.max_drawdown_pct,
        "always_false_ret": res_false.total_return_pct,
        "always_false_dd": res_false.max_drawdown_pct,
        "shift_p10": round(p10, 2),
        "shift_p50": round(p50, 2),
        "shift_p90": round(p90, 2),
        "orig_in_shift_pctile": orig_pctile,
    }
def backtest_random_matched_exposure(
    bars: list[OhlcvBar],
    target_exposure_pct: float,
    strategy_return_pct: float = 0.0,
    target_position_weight: float = 0.40,
    trials: int = MC_TRIALS,
    seed: int = 20261224,
    initial_cash: float = STANDARD_BENCHMARK_CASH,
    decimals: int = 3,
    kind: str = "etf",
    *,
    warmup: int = WARMUP_BARS,
    exec_cfg: ExecutionConfig = ExecutionConfig(),
) -> dict:
    """Monte Carlo random entry/exit baseline matching strategy time-in-market and position weight."""
    n = len(bars)
    if n <= warmup + 2:
        return {"trials": 0, "median_return_pct": 0.0, "median_max_dd_pct": 0.0}
    rng = random.Random(seed)
    p_in = max(0.02, min(0.98, target_exposure_pct / 100.0))
    # Average holding block ~15 sessions -> transition probabilities preserving stationary occupancy p_in
    p_exit = 1.0 / 15.0
    p_enter = (p_in * p_exit) / max(1.0 - p_in, 0.02)

    returns: list[float] = []
    max_dds: list[float] = []
    for _ in range(trials):
        cash = initial_cash
        shares = 0
        buy_day = -1
        peak = initial_cash
        worst_dd = 0.0
        for i in range(warmup, n):
            bar = bars[i]
            prev_c = bars[i - 1].close
            lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(bar, prev_c, decimals)
            if shares == 0:
                if rng.random() < p_enter:
                    fill_p = _try_open_buy(bar, decimals, lim_up, locked_up, exec_cfg)
                    if fill_p is not None and fill_p > 0:
                        lots = int(min(cash - 1.0, (cash * target_position_weight)) // (fill_p * 100.0))
                        if lots > 0:
                            qty = lots * 100
                            amt = qty * fill_p
                            fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                            if amt + fee <= cash:
                                cash -= amt + fee
                                shares = qty
                                buy_day = i
            elif buy_day < i and rng.random() < p_exit:
                fill_p = _try_open_sell(bar, decimals, lim_dn, locked_dn, exec_cfg)
                if fill_p is not None:
                    amt = shares * fill_p
                    fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
                    cash += amt - fee
                    shares = 0
            eq = cash + shares * bar.close
            if eq > peak:
                peak = eq
            dd = (eq / peak - 1.0) * 100.0
            if dd < worst_dd:
                worst_dd = dd
        final_eq = cash + shares * bars[-1].close
        returns.append((final_eq / initial_cash - 1.0) * 100.0)
        max_dds.append(worst_dd)

    pctile = round(100.0 * sum(1 for r in returns if r <= strategy_return_pct) / len(returns), 1)
    return {
        "trials": trials,
        "target_exposure_pct": round(target_exposure_pct, 1),
        "target_weight": target_position_weight,
        "median_return_pct": round(median(returns), 2),
        "median_max_dd_pct": round(median(max_dds), 2),
        "strategy_return_percentile": pctile,
    }


def replay_5m_handbook_tiers(
    bars_5m: list[OhlcvBar],
    *,
    initial_shares: int,
    initial_cost_price: float,
    budget_cap_yuan: float,
    already_spent_yuan: float,
    tiers: Sequence[tuple[str, float, float]],
    stop_floor: float,
    since_timestamp: str,
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=False),
) -> dict:
    """5-minute sequential intrabar replay of pre-configured staged buy-then-sell rules (all inputs required, M1/M5)."""
    relevant = [b for b in bars_5m if b.timestamp >= since_timestamp]
    cash_remaining = max(0.0, budget_cap_yuan - already_spent_yuan)
    total_shares = initial_shares
    current_day = ""
    sellable_old_shares = initial_shares
    bought_today = False
    completed_tiers: set[str] = set()
    active_rebound_target: tuple[str, float, int] | None = None
    events: list[str] = []
    min_low = min((b.low for b in relevant), default=0.0)
    max_high = max((b.high for b in relevant), default=0.0)

    for bar in relevant:
        bar_day = bar.timestamp[:10]
        if bar_day != current_day:
            current_day = bar_day
            sellable_old_shares = total_shares
            bought_today = False

        if bar.low < stop_floor:
            events.append(f"{bar.timestamp}: 下穿保护线 {stop_floor:.3f} (最低{bar.low:.3f})，暂停新增买单")
            continue

        if not bought_today and active_rebound_target is None:
            for label, buy_p, sell_p in tiers:
                if label in completed_tiers:
                    continue
                if bar.low <= buy_p:
                    fill_p = round_tick(min(bar.open, buy_p), 3)
                    cost = 100 * fill_p + calc_trade_fee(100 * fill_p, "buy", "etf", exec_cfg)
                    if cost <= cash_remaining:
                        cash_remaining -= cost
                        total_shares += 100
                        bought_today = True
                        completed_tiers.add(label)
                        active_rebound_target = (label, sell_p, 100)
                        events.append(f"{bar.timestamp}: 触达{label}档买入 100份 @ {fill_p:.3f} (含费{cost:.2f}元)")
                    else:
                        events.append(f"{bar.timestamp}: 触达{label}档 {buy_p:.3f} 但剩余额度不足({cash_remaining:.2f}元)")
                    break
            if bought_today:
                continue

        if active_rebound_target is not None:
            label, sell_p, qty = active_rebound_target
            if sellable_old_shares >= qty and bar.high >= sell_p:
                fill_p = round_tick(max(bar.open, sell_p), 3)
                net = qty * fill_p - calc_trade_fee(qty * fill_p, "sell", "etf", exec_cfg)
                sellable_old_shares -= qty
                total_shares -= qty
                active_rebound_target = None
                events.append(f"{bar.timestamp}: {label}档次笔触发，卖出可用老仓 {qty}份 @ {fill_p:.3f} (净收{net:.2f}元)")

    last_close = relevant[-1].close if relevant else initial_cost_price
    first_tier = tiers[0] if tiers else None
    return {
        "since": since_timestamp,
        "bars_checked": len(relevant),
        "period_low": min_low,
        "period_high": max_high,
        "last_bar_close": last_close,
        "ending_shares": total_shares,
        "remaining_buy_budget": round(cash_remaining, 2),
        "completed_tiers": sorted(completed_tiers),
        "first_tier_label": first_tier[0] if first_tier else None,
        "first_tier_buy_price": first_tier[1] if first_tier else None,
        "events": events,
    }


def simulate_two_bucket_verification_plan(
    *,
    current_quant_equity: float,
    initial_net_loss: float,
    monthly_disposable: float,
    min_verify_months: int,
    safe_floor_yuan: float,
    base_risk_limit: float,
    safe_cagr: float = 0.018,
    quant_cagr: float = 0.15,
    annual_salary_growth: float = 0.05,
    checkpoints_years: tuple[float, ...] = (0.5, 1.0, 2.0, 3.0, 5.0, 10.0),
) -> dict:
    """Scenario projection (all monetary inputs required from private profile; NOT a backtest result)."""
    q_eq = current_quant_equity
    s_eq = 0.0
    cum_quant_profit = initial_net_loss
    half_recovery_target = initial_net_loss * 0.5
    q_m = (1.0 + quant_cagr) ** (1.0 / 12.0) - 1.0
    s_m = (1.0 + safe_cagr) ** (1.0 / 12.0) - 1.0

    gate1_month: int | None = None
    gate2_month: int | None = None
    snapshots: list[dict] = []
    target_months = {int(round(y * 12)): y for y in checkpoints_years}
    max_m = max(target_months)

    for m in range(1, max_m + 1):
        yr_idx = (m - 1) // 12
        disp = monthly_disposable * ((1.0 + annual_salary_growth) ** yr_idx)

        q_gain = q_eq * q_m
        s_gain = s_eq * s_m
        q_eq += q_gain
        s_eq += s_gain
        cum_quant_profit += q_gain

        if m >= min_verify_months and cum_quant_profit >= half_recovery_target and gate1_month is None:
            gate1_month = m
        if m >= min_verify_months and cum_quant_profit > 0 and gate2_month is None:
            gate2_month = m

        if gate2_month is not None:
            to_q = disp * 0.80
            to_s = disp * 0.20
            s_eq += to_s
            smooth_transfer = min(disp * 0.60, max(0.0, s_eq - safe_floor_yuan))
            s_eq -= smooth_transfer
            q_eq += to_q + smooth_transfer
            stage = "阶段3:完全验证(80%月投+平滑转入)"
        elif gate1_month is not None:
            q_eq += disp * 0.50
            s_eq += disp * 0.50
            stage = "阶段2:半程解锁(各50%分流)"
        else:
            s_eq += disp
            stage = "阶段1:冻结观察(月投全进安全池)"

        if m in target_months:
            dyn_risk_limit = round(base_risk_limit + 0.50 * max(0.0, cum_quant_profit), 0)
            snapshots.append(
                {
                    "year": target_months[m],
                    "stage": stage,
                    "quant_pool_yuan": round(q_eq, 0),
                    "safe_pool_yuan": round(s_eq, 0),
                    "total_wealth_yuan": round(q_eq + s_eq, 0),
                    "pure_quant_net_pnl": round(cum_quant_profit, 0),
                    "dynamic_risk_limit": dyn_risk_limit,
                }
            )
    return {
        "quant_cagr": quant_cagr,
        "min_verify_months": min_verify_months,
        "monthly_disposable": monthly_disposable,
        "safe_floor": safe_floor_yuan,
        "gate1_month": gate1_month,
        "gate2_month": gate2_month,
        "snapshots": snapshots,
    }


def evaluate_personal_profile(profile_path: Path, feed: FastMultiSourceFeed) -> dict:
    """Evaluate external git-ignored TOML profile against live quotes & official NAVs (zero hardcoded holdings)."""
    cfg = tomllib.loads(profile_path.read_text(encoding="utf-8"))
    account = cfg["account"]
    seed_capital = float(account["initial_seed_capital_yuan"])
    base_risk_budget = float(account["base_max_loss_yuan"])
    cushion_ratio = float(account.get("profit_cushion_ratio", 0.50))

    exchange_items = cfg.get("exchange_holdings", [])
    watchlist = cfg.get("watchlist", [])
    funds = cfg.get("off_exchange_funds", [])
    recorded_items = cfg.get("recorded_holdings", [])
    realized_items = cfg.get("realized_trades", [])
    replay_cfg = cfg.get("intraday_replay")

    realized_pnl = round(
        sum(float(r["proceeds_yuan"]) - float(r["invested_yuan"]) for r in realized_items), 2
    )

    quote_codes = [item["code"] for item in exchange_items] + [w["code"] for w in watchlist]
    for f in funds:
        if f.get("proxy_etf"):
            quote_codes.append(f["proxy_etf"])
    live_quotes = feed.fetch_cross_verified(quote_codes)

    positions_report: list[dict] = []
    known_market_value = 0.0
    known_floating_pnl = 0.0
    known_cost_yuan = 0.0
    tech_exposure_yuan = 0.0

    for f in funds:
        code = f["code"]
        name = f["name"]
        snap_day = str(f.get("snapshot_day", ""))
        snap_val = float(f["snapshot_market_value"])
        snap_pnl = float(f["snapshot_floating_pnl"])

        nav_rows = feed.fetch_official_fund_nav(code, page_size=20)
        matched_snap_nav = next(
            (float(r["DWJZ"]) for r in nav_rows if str(r.get("FSRQ")) == snap_day and _safe_float(r.get("DWJZ")) > 0),
            None,
        )
        snap_nav = matched_snap_nav if matched_snap_nav is not None else float(f["snapshot_unit_nav"])
        est_shares = snap_val / snap_nav
        cost_yuan = snap_val - snap_pnl

        latest_nav = float(nav_rows[0]["DWJZ"])
        latest_day = str(nav_rows[0]["FSRQ"])
        daily_pct = _safe_float(nav_rows[0].get("JZZZL"))
        dec_series = [Decimal(str(r["DWJZ"])) for r in nav_rows[:10] if r.get("DWJZ")]
        review_sig = classify_fund_nav(dec_series) if len(dec_series) >= 10 else None

        cur_val = round(est_shares * latest_nav, 2)
        cur_pnl = round(cur_val - cost_yuan, 2)
        proxy_code = f.get("proxy_etf", "")
        proxy_chg = live_quotes[proxy_code].quote.change_pct if proxy_code in live_quotes else None
        intraday_est_yuan = round(cur_val * (proxy_chg / 100.0), 2) if proxy_chg is not None else None

        known_market_value += cur_val
        known_floating_pnl += cur_pnl
        known_cost_yuan += cost_yuan
        if f.get("is_tech", True):
            tech_exposure_yuan += cur_val

        positions_report.append(
            {
                "kind": "off_exchange_fund",
                "code": code,
                "name": name,
                "as_of": f"官方净值 {latest_day}",
                "price_or_nav": latest_nav,
                "daily_change_pct": daily_pct,
                "market_value": cur_val,
                "cost_yuan": round(cost_yuan, 2),
                "floating_pnl": cur_pnl,
                "one_pct_impact": round(cur_val * 0.01, 2),
                "proxy_etf": proxy_code or None,
                "proxy_change_pct": round(proxy_chg, 2) if proxy_chg is not None else None,
                "proxy_est_pnl_yuan": intraday_est_yuan,
                "nav_review_label": review_sig.label if review_sig else "未知",
            }
        )

    for item in exchange_items:
        code = item["code"]
        shares = int(item["shares"])
        cost_price = float(item["cost_price"])
        fee_paid = float(item.get("entry_fee", 0.10))
        cv = live_quotes.get(code)
        if cv is None:
            continue
        q = cv.quote
        cur_val = round(shares * q.last, 2)
        cost_yuan = round(shares * cost_price + fee_paid, 2)
        cur_pnl = round(cur_val - cost_yuan, 2)
        day_pnl = round(shares * (q.last - q.prev_close), 2) if q.prev_close > 0 else 0.0

        known_market_value += cur_val
        known_floating_pnl += cur_pnl
        known_cost_yuan += cost_yuan
        if item.get("is_tech", False):
            tech_exposure_yuan += cur_val

        positions_report.append(
            {
                "kind": "exchange",
                "code": code,
                "name": q.name,
                "as_of": f"{q.source} {q.quote_time.strftime('%Y-%m-%d %H:%M:%S')} ({q.latency_ms:.0f}ms)",
                "price_or_nav": q.last,
                "high": cv.high_envelope,
                "low": cv.low_envelope,
                "daily_change_pct": round(q.change_pct or 0.0, 2),
                "market_value": cur_val,
                "cost_yuan": cost_yuan,
                "floating_pnl": cur_pnl,
                "day_pnl": day_pnl,
                "one_pct_impact": round(cur_val * 0.01, 2),
                "tiers": item.get("buy_tiers", []),
            }
        )

    for rec in recorded_items:
        mv = round(float(rec["market_value"]), 2)
        pnl = round(float(rec["floating_pnl"]), 2)
        cost_y = round(mv - pnl, 2)
        tw = float(rec.get("tech_weight", 0.0))
        known_market_value += mv
        known_floating_pnl += pnl
        known_cost_yuan += cost_y
        tech_exposure_yuan += mv * tw
        positions_report.append(
            {
                "kind": "recorded",
                "code": "记录",
                "name": rec["name"],
                "as_of": rec.get("as_of", "档案记录"),
                "price_or_nav": None,
                "daily_change_pct": None,
                "market_value": mv,
                "cost_yuan": cost_y,
                "floating_pnl": pnl,
                "one_pct_impact": round(mv * 0.01, 2),
                "tech_weight": tw,
            }
        )

    positions_report.sort(key=lambda r: r["market_value"], reverse=True)
    net_total_pnl = round(known_floating_pnl + realized_pnl, 2)
    effective_risk_budget = round(base_risk_budget + cushion_ratio * max(0.0, net_total_pnl), 2)
    risk_headroom = round(effective_risk_budget + min(0.0, net_total_pnl), 2)

    cash_current_pool = round(max(0.0, seed_capital - known_market_value), 2)
    cash_principal = round(max(0.0, seed_capital + realized_pnl - known_cost_yuan), 2)
    net_equity = round(known_market_value + cash_principal, 2)

    replay_5m = None
    if isinstance(replay_cfg, dict) and replay_cfg.get("code"):
        bars_5m = feed.fetch_5m_bars(str(replay_cfg["code"]), datalen=96)
        if bars_5m:
            latest_day = bars_5m[-1].timestamp[:10]
            tiers_tups = tuple((str(t[0]), float(t[1]), float(t[2])) for t in replay_cfg.get("tiers", []))
            replay_5m = replay_5m_handbook_tiers(
                bars_5m,
                initial_shares=int(replay_cfg["initial_shares"]),
                initial_cost_price=float(replay_cfg["initial_cost_price"]),
                budget_cap_yuan=float(replay_cfg["budget_cap_yuan"]),
                already_spent_yuan=float(replay_cfg["already_spent_yuan"]),
                tiers=tiers_tups,
                stop_floor=float(replay_cfg["stop_floor"]),
                since_timestamp=f"{latest_day} 09:30:00",
            )
            replay_5m["code"] = str(replay_cfg["code"])

    return {
        "generated_at": local_now().isoformat(timespec="seconds"),
        "seed_capital_yuan": seed_capital,
        "realized_pnl_yuan": realized_pnl,
        "known_market_value": round(known_market_value, 2),
        "known_cost_yuan": round(known_cost_yuan, 2),
        "known_floating_pnl": round(known_floating_pnl, 2),
        "net_total_pnl": net_total_pnl,
        "cash_if_current_pool": cash_current_pool,
        "cash_if_principal": cash_principal,
        "current_net_equity": net_equity,
        "tech_exposure_yuan": round(tech_exposure_yuan, 2),
        "risk_budget_yuan": effective_risk_budget,
        "base_risk_budget_yuan": base_risk_budget,
        "risk_headroom_yuan": risk_headroom,
        "tech_drop_10pct_loss": round(tech_exposure_yuan * 0.10, 2),
        "tech_drop_20pct_loss": round(tech_exposure_yuan * 0.20, 2),
        "scaling_gate_unlocked": net_total_pnl > 0,
        "monthly_disposable": float(account.get("monthly_disposable_yuan", 0.0)),
        "min_verify_months": int(account.get("min_verification_months", 6)),
        "safe_floor_yuan": float(account.get("safe_reserve_floor_yuan", 0.0)),
        "safe_yield_annual": float(account.get("safe_yield_annual", 0.018)),
        "annual_add_growth": float(account.get("annual_contribution_growth", 0.05)),
        "positions": positions_report,
        "replay_5m": replay_5m,
    }


def render_markdown_report(
    feed_bench: dict,
    splits_found: dict[str, list[SplitEvent]],
    policy_summary: dict,
    strict_backtests: dict[str, list[BacktestResult]],
    loose_backtests: dict[str, list[BacktestResult]],
    random_baselines: dict[str, dict],
    ablation_results: dict[str, dict] | None = None,
    frozen_info: dict | None = None,
    profile_eval: dict | None = None,
    two_bucket_plan: dict | None = None,
) -> str:
    lines: list[str] = []
    lines.append(f"# 观潮量化回测与前瞻验证报告 · {local_now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"- 协议摘要哈希：`{protocol_manifest_digest()}`｜预热对齐窗口：`{WARMUP_BARS}` 根日线（含 Buy&Hold 同起点）")
    if frozen_info:
        lines.append(
            f"- 冻结台账（`research.sqlite`）：主 `{frozen_info.get('naive_id', 'Q003_NAIVE_MA40_CAP')}` v{frozen_info.get('naive_version', 1)} / "
            f"影子 `{frozen_info['rule_id']}` & `{frozen_info['shadow_id']}` v{frozen_info['version']}｜"
            f"`protocol_sha256={frozen_info['protocol_sha256']}`｜`source_sha256={frozen_info['source_sha256']}`"
        )
    lines.append("")
    lines.append("## 1. 多源实时行情连接池测速与盘口提取")
    if feed_bench.get("cold_ms") is not None and feed_bench.get("speedup") is not None:
        lines.append(
            f"- 预热后常驻连接池单次并发取价：**{feed_bench['warm_ms']:.1f} ms**（冷连接 `{feed_bench['cold_ms']:.1f} ms`，提速 **{feed_bench['speedup']:.1f}x**；注：云端新浪若返 403 则自动单源运行）"
        )
    else:
        lines.append(
            f"- 预热后常驻连接池单次并发取价：**{feed_bench['warm_ms']:.1f} ms**（冷连接探测**不可用**，跳过加速比计算；注：云端新浪若返 403 则自动单源运行）"
        )
    lines.append("")
    lines.append("| 代码 | 名称 | 最新价 | 日内高低 | 买一/卖一(点差) | IOPV(折溢价) | 源状态 | 行情时间 |")
    lines.append("|---|---|---:|---|---:|---:|---|---|")
    for code, cv in feed_bench["quotes"].items():
        q = cv.quote
        dec = q.decimals
        sp = f"{q.spread_bps:.1f}bp" if q.spread_bps is not None else "—"
        iopv_s = f"{q.iopv:.4f} ({q.premium_pct:+.2f}%)" if q.iopv is not None and q.premium_pct is not None else "—"
        agree_s = "双源一致" if (cv.agreed and not cv.warnings) else ";".join(cv.warnings or ("不一致",))
        lines.append(
            f"| {code} | {q.name} | {q.last:.{dec}f} | {cv.low_envelope:.{dec}f}–{cv.high_envelope:.{dec}f} | "
            f"{q.bid1:.{dec}f}/{q.ask1:.{dec}f} ({sp}) | {iopv_s} | {agree_s} | {q.quote_time.strftime('%H:%M:%S')} |"
        )

    lines.append("")
    lines.append("## 2. 除权份额对齐与 A 股稳市政策/宽基同步温度计")
    lines.append(
        f"- 冻结稳市政策命中日：**{policy_summary['policy_days_count']} 天**｜四大宽基组同步扩份（≥3组）日：**{policy_summary['broad_sync_count']} 天**（宽基全组可计算天数 `{policy_summary['broad_computable_count']}` 天）"
    )
    lines.append(f"- 当前最新滞后宏观判定：**{policy_summary['current_label']}**")
    for code, evs in splits_found.items():
        if evs:
            desc = "；".join(
                f"除权日 `{e.price_day}` (因子 `{e.factor:g}`，份额跳变日 `{e.shares_jump_day or '同日'}`)"
                for e in evs
            )
            lines.append(f"- **{code}**：{desc}")
        else:
            lines.append(f"- **{code}**：样本期内无除权跳变")

    lines.append("")
    lines.append("## 3. 严格撮合回测（穿透1最小价位 + 双边1跳滑点 + 止损优先 + 一字跌停顺延 + 同窗口起点）")
    lines.append(f"*(标准化本金 `{STANDARD_BENCHMARK_CASH:,.0f}` 元；有效样本不足 2 个完整交易年 `488` 天时不外推年化率)*")
    lines.append("")
    lines.append("| 标的 | 有效区间(天数) | 策略 | 总收益 | 年化 | 最大回撤 | 收益回撤比 | 笔数(总费) | 在场率 | 缺份额占比 | 单笔最大赢利占比 |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for code, res_list in strict_backtests.items():
        for r in res_list:
            ann_s = f"{r.annualized_pct:+.2f}%" if r.annualized_pct is not None else "样本短不年化"
            cal_s = f"{r.calmar:.2f}" if r.calmar is not None else "—"
            lines.append(
                f"| {code} | {r.start_day}~{r.end_day} ({r.active_bars}) | {r.strategy} | "
                f"{r.total_return_pct:+.2f}% | {ann_s} | {r.max_drawdown_pct:.2f}% | {cal_s} | "
                f"{r.trade_count} ({r.total_fees:.2f}) | {r.time_in_market_pct:.1f}% | "
                f"{r.missing_shares_pct:.1f}% | {r.max_single_win_share_pct:.1f}% |"
            )
        rb = random_baselines.get(code)
        if rb and rb["trials"] > 0:
            rb_label = rb.get("strategy_label", "主策略")
            lines.append(
                f"| {code} | 同上窗口 | Random-Baseline({rb['trials']}次同在场率{rb['target_exposure_pct']:.1f}%随机中位｜{rb_label}分位={rb['strategy_return_percentile']:.1f}%) | "
                f"{rb['median_return_pct']:+.2f}% | — | {rb['median_max_dd_pct']:.2f}% | — | — | {rb['target_exposure_pct']:.1f}% | — | — |"
            )

    if ablation_results:
        lines.append("")
        lines.append(f"## 3B. 宏观/宽基过滤器三向消融检验（恒真 / 恒假 / {MC_TRIALS}次循环平移）")
        lines.append("| 标的 | 真空期占比(vacuum_days_pct) | 原版总收益 / 回撤 | 恒真(Always-True)收益 / 回撤 | 恒假(Always-False)收益 / 回撤 | 循环平移收益 P10 / P50 / P90 | 原版在平移分布分位 |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|")
        for code, ab in ablation_results.items():
            lines.append(
                f"| {code} | {ab['vacuum_days_pct']:.1f}% | {ab['orig_ret']:+.2f}% / {ab['orig_dd']:.2f}% | "
                f"{ab['always_true_ret']:+.2f}% / {ab['always_true_dd']:.2f}% | "
                f"{ab['always_false_ret']:+.2f}% / {ab['always_false_dd']:.2f}% | "
                f"{ab['shift_p10']:+.2f}% / {ab['shift_p50']:+.2f}% / {ab['shift_p90']:+.2f}% | "
                f"{ab['orig_in_shift_pctile']:.1f}% |"
            )

    lines.append("")
    lines.append("## 4. 严格撮合 vs 宽松触价（0滑点）敏感度对照")
    lines.append("| 标的 | 策略 | 严格撮合总收益 / 最大回撤 | 宽松触价总收益 / 最大回撤 | 撮合摩擦差额 |")
    lines.append("|---|---|---|---|---:|")
    for code in strict_backtests:
        for rs, rl in zip(strict_backtests[code], loose_backtests[code]):
            diff = rs.total_return_pct - rl.total_return_pct
            lines.append(
                f"| {code} | {rs.strategy} | {rs.total_return_pct:+.2f}% / {rs.max_drawdown_pct:.2f}% | "
                f"{rl.total_return_pct:+.2f}% / {rl.max_drawdown_pct:.2f}% | {diff:+.2f} pct |"
            )

    if profile_eval is not None:
        lines.append("")
        lines.append("## 5. 私有档案实时穿透（本地 git-ignored 输出）")
        lines.append(
            f"- 初始种子设定：**{profile_eval['seed_capital_yuan']:,.2f} 元**｜已实现损益：**{profile_eval['realized_pnl_yuan']:+,.2f} 元**｜在持市值：**{profile_eval['known_market_value']:,.2f} 元**｜全账户净损益：**{profile_eval['net_total_pnl']:+,.2f} 元**"
        )
        lines.append(
            f"- 剩余风险预算：**{profile_eval['risk_headroom_yuan']:,.2f} 元**（上限 `{profile_eval['risk_budget_yuan']:,.2f}` 元）｜广义科技敞口：**{profile_eval['tech_exposure_yuan']:,.2f} 元**（跌20%压力损失 `{profile_eval['tech_drop_20pct_loss']:,.2f}` 元）"
        )
        rep = profile_eval.get("replay_5m")
        if rep:
            if rep["events"]:
                ev_text = "; ".join(rep["events"])
            elif rep["first_tier_buy_price"] is not None and rep["bars_checked"] > 0:
                gap = rep["period_low"] - rep["first_tier_buy_price"]
                ev_text = f"零触发（日内最低 {rep['period_low']:.3f} 距 {rep['first_tier_label']} 档 {rep['first_tier_buy_price']:.3f} 差 {gap:+.3f} 元）"
            else:
                ev_text = "零触发"
            lines.append(
                f"- `{rep['code']}` 当日 5 分钟顺序回放（`{rep['bars_checked']}` 根，区间 `{rep['period_low']:.3f}–{rep['period_high']:.3f}`）：{ev_text}｜剩余额度 `{rep['remaining_buy_budget']:.2f}` 元"
            )

    if two_bucket_plan is not None:
        lines.append("")
        lines.append("## 6. 双池隔离情景推演（外部假定回报率推演，非回测实证结论）")
        lines.append(
            f"- *声明：下表假定验证通过后策略实现 `{int(two_bucket_plan['quant_cagr']*100)}%` 净年化、安全池 `{1.8:.1f}%` 年化，仅用于资金流分流机制示意，不构成收益预测。*"
        )
        lines.append("| 节点(年) | 阶段 | 策略池(元) | 安全池(元) | 合计(元) | 纯策略累计净损益 | 动态风险上限 |")
        lines.append("|---:|---|---:|---:|---:|---:|---:|")
        for s in two_bucket_plan["snapshots"]:
            lines.append(
                f"| {s['year']:g} | {s['stage']} | {s['quant_pool_yuan']:,.0f} | {s['safe_pool_yuan']:,.0f} | "
                f"{s['total_wealth_yuan']:,.0f} | {s['pure_quant_net_pnl']:+,.0f} | {s['dynamic_risk_limit']:,.0f} |"
            )

    return "\n".join(lines) + "\n"


def run_strategy_suite(
    bars: list[OhlcvBar],
    policy_ctx: ASharePolicyContext,
    meta: SecurityMeta,
    exec_cfg: ExecutionConfig,
) -> list[BacktestResult]:
    return [
        backtest_buy_and_hold(bars, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg),
        backtest_naive_ma40_cap(bars, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg),
        backtest_left_grid_d(bars, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg),
        backtest_retail_policy_shield(bars, policy_ctx, STANDARD_BENCHMARK_CASH, meta.decimals, meta.kind, exec_cfg=exec_cfg),
        backtest_policy_hunter(
            bars,
            policy_ctx,
            STANDARD_BENCHMARK_CASH,
            meta.decimals,
            meta.kind,
            exec_cfg=exec_cfg,
            max_core_pct=0.42,
            label="Trend-Cap-Hunter-EqualCap(同42%仓位上限对照)",
        ),
        backtest_policy_hunter(
            bars,
            policy_ctx,
            STANDARD_BENCHMARK_CASH,
            meta.decimals,
            meta.kind,
            exec_cfg=exec_cfg,
            max_core_pct=0.78,
            label="Trend-Cap-Hunter(影子观察·78%上限无金字塔)",
        ),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="观潮多源实时行情与零前视T+1量化回测引擎")
    parser.add_argument("--profile", type=Path, default=None, help="本地 git-ignored 私有配置 TOML 路径")
    parser.add_argument("--output", type=Path, default=None, help="输出报告路径")
    parser.add_argument("--codes", default="588170,512480,515980,562500,510300", help="场内回测标的列表")
    parser.add_argument("--show-projections", action="store_true", help="显式开启双池情景推演表（非回测结论）")
    parser.add_argument("--freeze-protocol", action="store_true", help="将源码与全部参数JSON哈希冻结写入research.sqlite")
    args = parser.parse_args(argv)

    frozen_info = freeze_protocol_to_research_db() if args.freeze_protocol else None

    target_codes = [c.strip() for c in args.codes.split(",") if c.strip()]
    bench_symbols = ",".join(classify_security(c).symbol for c in target_codes)
    t0 = time.perf_counter()
    try:
        with requests.get(f"https://qt.gtimg.cn/q={bench_symbols}", timeout=(3.0, 5.0)):
            pass
        cold_ms: float | None = (time.perf_counter() - t0) * 1000.0
    except requests.RequestException:
        cold_ms = None

    with FastMultiSourceFeed() as feed:
        feed.warm_up(target_codes)
        t1 = time.perf_counter()
        quotes = feed.fetch_cross_verified(target_codes)
        warm_ms = (time.perf_counter() - t1) * 1000.0
        feed_bench = {
            "cold_ms": cold_ms,
            "warm_ms": warm_ms,
            "speedup": (cold_ms / max(warm_ms, 1.0)) if cold_ms is not None else None,
            "quotes": quotes,
        }

        policy_ctx = load_ashare_policy_context()
        splits_found: dict[str, list[SplitEvent]] = {}
        strict_backtests: dict[str, list[BacktestResult]] = {}
        loose_backtests: dict[str, list[BacktestResult]] = {}
        random_baselines: dict[str, dict] = {}
        ablation_results: dict[str, dict] = {}
        ref_days: list[str] = []

        strict_cfg = ExecutionConfig(strict=True)
        loose_cfg = ExecutionConfig(strict=False)

        for code in target_codes:
            meta = classify_security(code)
            bars, splits = load_readonly_history(code, supplement_feed=feed)
            if not ref_days and len(bars) >= 12:
                ref_days = [b.timestamp for b in bars[-11:]]
            splits_found[code] = splits
            s_res = run_strategy_suite(bars, policy_ctx, meta, strict_cfg)
            l_res = run_strategy_suite(bars, policy_ctx, meta, loose_cfg)
            strict_backtests[code] = s_res
            loose_backtests[code] = l_res
            naive_res = s_res[1]
            rb = backtest_random_matched_exposure(
                bars,
                target_exposure_pct=naive_res.time_in_market_pct,
                strategy_return_pct=naive_res.total_return_pct,
                target_position_weight=float(FROZEN_STRATEGY_CONSTANTS["naive_ma40_core_pct"]),
                trials=MC_TRIALS,
                decimals=meta.decimals,
                kind=meta.kind,
                exec_cfg=strict_cfg,
            )
            rb["strategy_label"] = "Naive-MA40-Cap主策略"
            random_baselines[code] = rb
            ablation_results[code] = run_macro_filter_ablation(bars, policy_ctx, meta, strict_cfg)

        _, _, cur_macro_label = policy_ctx.evaluate_prior_to("9999-12-31", ref_days)
        policy_summary = {
            "policy_days_count": len(policy_ctx.hard_policy_days),
            "broad_sync_count": len(policy_ctx.broad_sync_days),
            "broad_computable_count": len(policy_ctx.broad_computable_days),
            "current_label": cur_macro_label,
        }

        profile_eval = None
        two_bucket_plan = None
        if args.profile and args.profile.is_file():
            profile_eval = evaluate_personal_profile(args.profile, feed)
            if args.show_projections and profile_eval["monthly_disposable"] > 0:
                two_bucket_plan = simulate_two_bucket_verification_plan(
                    current_quant_equity=profile_eval["current_net_equity"],
                    initial_net_loss=profile_eval["net_total_pnl"],
                    monthly_disposable=profile_eval["monthly_disposable"],
                    min_verify_months=profile_eval["min_verify_months"],
                    safe_floor_yuan=profile_eval["safe_floor_yuan"],
                    base_risk_limit=profile_eval["base_risk_budget_yuan"],
                    safe_cagr=profile_eval["safe_yield_annual"],
                    annual_salary_growth=profile_eval["annual_add_growth"],
                )

        report_md = render_markdown_report(
            feed_bench,
            splits_found,
            policy_summary,
            strict_backtests,
            loose_backtests,
            random_baselines,
            ablation_results=ablation_results,
            frozen_info=frozen_info,
            profile_eval=profile_eval,
            two_bucket_plan=two_bucket_plan,
        )
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(report_md, encoding="utf-8")
        print(report_md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
