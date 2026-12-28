"""Fast local batch quote client backed by Eastmoney `push2` with Tencent fallback.

IMPORTANT:
- **仅限本地分析 / 离线补数工具使用**。
- 云端机房 IP 实测东方财富 `push2` 连续返回 HTTP 502，**严禁接入云端 `etf_monitor/` 或部署定时任务**。
- 不依赖任何私人持仓数据，不修改 `tools/quant_engine.py`、`tools/paper_forward*.py` 或任何监控/发布流程。
- 实测字段核对（2026-12-28，对照腾讯 `qt.gtimg.cn`）：
  - `f31` == 买一价（`parts[9]`），`f32` == 卖一价（`parts[19]`），指数返回 `"-"`。
  - `f51`/`f52` 在 ETF 与指数上均返回 `"-"`，故不请求亦不使用。
  - `f441` == ETF IOPV（`parts[78]`），指数返回 `"-"`。
  - `f124` 为 Unix 秒时间戳，转换为 `Asia/Shanghai` ISO 字符串。
"""
from __future__ import annotations

import argparse
import json
import math
import re
import time
from datetime import datetime
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter

TZ_SHANGHAI = ZoneInfo("Asia/Shanghai")

EASTMONEY_PUSH2_URL = "https://push2.eastmoney.com/api/qt/ulist.np/get"
EASTMONEY_FIELDS = "f1,f2,f3,f4,f5,f6,f12,f13,f14,f15,f16,f17,f18,f31,f32,f124,f441"
EASTMONEY_REFERER = "https://quote.eastmoney.com/"

TENCENT_QUOTE_URL = "https://qt.gtimg.cn/q="
TENCENT_REFERER = "https://gu.qq.com/"

DEFAULT_BATCH_SIZE = 50
DEFAULT_TIMEOUT = 6.0
DEFAULT_COOLDOWN_SECONDS = 60.0
DEFAULT_COOLDOWN_THRESHOLD = 2
COOLDOWN_HTTP_CODES: frozenset[int] = frozenset({403, 429, 502, 503, 504})

SOURCE_EASTMONEY = "eastmoney_push2"
SOURCE_TENCENT = "tencent_fallback"

_PREFIX_CODE_RE = re.compile(r"^(sh|sz)(\d{6})$", re.IGNORECASE)
_BARE_CODE_RE = re.compile(r"^(\d{6})$")


def to_eastmoney_secid(code: str) -> tuple[str, str, str]:
    """Map an A-share/ETF/index code to `(tencent_symbol, eastmoney_secid, code6)`.

    Supports explicit `sh`/`sz` prefixes (e.g. `sh000300` -> `1.000300`, `sz399001` -> `0.399001`)
    and 6-digit bare codes (`5`/`6`/`9` -> `1.` Shanghai, `0`/`1`/`2`/`3` -> `0.` Shenzhen).
    """
    raw = str(code or "").strip()
    m_pre = _PREFIX_CODE_RE.match(raw)
    if m_pre:
        mkt = m_pre.group(1).lower()
        code6 = m_pre.group(2)
        market_id = "1" if mkt == "sh" else "0"
        return f"{mkt}{code6}", f"{market_id}.{code6}", code6

    m_bare = _BARE_CODE_RE.match(raw)
    if m_bare:
        code6 = m_bare.group(1)
        first = code6[0]
        if first in ("5", "6", "9"):
            return f"sh{code6}", f"1.{code6}", code6
        if first in ("0", "1", "2", "3"):
            return f"sz{code6}", f"0.{code6}", code6
    raise ValueError(f"无法识别的证券代码: {raw!r}")


def _to_float_opt(val: object) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str):
        s = val.strip()
        if not s or s == "-":
            return None
        try:
            f = float(s)
        except ValueError:
            return None
    elif isinstance(val, (int, float)):
        f = float(val)
    else:
        return None
    return f if math.isfinite(f) else None


def _to_int_opt(val: object) -> int | None:
    f = _to_float_opt(val)
    return None if f is None else int(round(f))


def _to_positive_float_opt(val: object) -> float | None:
    f = _to_float_opt(val)
    return f if (f is not None and f > 0) else None


def _format_em_timestamp(raw: object) -> str | None:
    ts = _to_int_opt(raw)
    if ts is None or ts <= 0:
        return None
    try:
        return datetime.fromtimestamp(ts, tz=TZ_SHANGHAI).isoformat(timespec="seconds")
    except (OSError, OverflowError, ValueError):
        return None


def _format_tx_timestamp(raw: str) -> str | None:
    s = str(raw or "").strip()
    if len(s) != 14 or not s.isdigit():
        return None
    try:
        dt = datetime.strptime(s, "%Y%m%d%H%M%S").replace(tzinfo=TZ_SHANGHAI)
        return dt.isoformat(timespec="seconds")
    except ValueError:
        return None


def _infer_decimals_from_price_str(raw: str) -> int | None:
    s = str(raw or "").strip()
    if not s or s == "-":
        return None
    if "." in s:
        return len(s.split(".", 1)[1])
    return 0


def _parse_eastmoney_row(row: Mapping[str, object], latency_ms: float) -> tuple[str, dict[str, object]] | None:
    code6 = str(row.get("f12") or "").strip()
    mkt = row.get("f13")
    if not code6 or mkt not in (0, 1, "0", "1"):
        return None
    secid = f"{int(mkt)}.{code6}"
    name_raw = row.get("f14")
    name = "" if name_raw in (None, "-") else str(name_raw).strip()
    parsed: dict[str, object] = {
        "code": code6,
        "name": name,
        "decimals": _to_int_opt(row.get("f1")),
        "last_price": _to_float_opt(row.get("f2")),
        "change_pct": _to_float_opt(row.get("f3")),
        "change": _to_float_opt(row.get("f4")),
        "volume_lots": _to_int_opt(row.get("f5")),
        "amount_yuan": _to_float_opt(row.get("f6")),
        "high": _to_float_opt(row.get("f15")),
        "low": _to_float_opt(row.get("f16")),
        "open": _to_float_opt(row.get("f17")),
        "prev_close": _to_float_opt(row.get("f18")),
        "bid1": _to_positive_float_opt(row.get("f31")),
        "ask1": _to_positive_float_opt(row.get("f32")),
        "iopv": _to_positive_float_opt(row.get("f441")),
        "quote_time": _format_em_timestamp(row.get("f124")),
        "source": SOURCE_EASTMONEY,
        "latency_ms": round(latency_ms, 1),
    }
    return secid, parsed


def _parse_tencent_line(line: str, latency_ms: float) -> tuple[str, dict[str, object]] | None:
    line = line.strip()
    if "=" not in line or '"' not in line:
        return None
    lhs, rhs = line.split("=", 1)
    sym = lhs.strip().removeprefix("v_").lower()
    if not sym:
        return None
    chunks = rhs.split('"', 2)
    if len(chunks) < 2:
        return None
    parts = chunks[1].split("~")
    if len(parts) < 38:
        return None
    code6 = parts[2].strip()
    amt_wan = _to_float_opt(parts[37])
    iopv_raw = parts[78] if len(parts) > 78 else ""
    parsed: dict[str, object] = {
        "code": code6,
        "name": parts[1].strip(),
        "decimals": _infer_decimals_from_price_str(parts[3]),
        "last_price": _to_float_opt(parts[3]),
        "change_pct": _to_float_opt(parts[32]),
        "change": _to_float_opt(parts[31]),
        "volume_lots": _to_int_opt(parts[6]),
        "amount_yuan": round(amt_wan * 10_000.0, 2) if amt_wan is not None else None,
        "high": _to_float_opt(parts[33]),
        "low": _to_float_opt(parts[34]),
        "open": _to_float_opt(parts[5]),
        "prev_close": _to_float_opt(parts[4]),
        "bid1": _to_positive_float_opt(parts[9]),
        "ask1": _to_positive_float_opt(parts[19]),
        "iopv": _to_positive_float_opt(iopv_raw),
        "quote_time": _format_tx_timestamp(parts[30]),
        "source": SOURCE_TENCENT,
        "latency_ms": round(latency_ms, 1),
    }
    return sym, parsed


class LocalQuoteClient:
    """Reusable HTTP session client for local-only Eastmoney push2 batch quotes + Tencent fallback."""

    def __init__(
        self,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        batch_size: int = DEFAULT_BATCH_SIZE,
        cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS,
        cooldown_threshold: int = DEFAULT_COOLDOWN_THRESHOLD,
        session: requests.Session | None = None,
        clock=time.monotonic,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size 必须 >= 1")
        self.timeout = float(timeout)
        self.batch_size = int(batch_size)
        self.cooldown_seconds = float(cooldown_seconds)
        self.cooldown_threshold = int(cooldown_threshold)
        self._clock = clock
        self._owns_session = session is None
        if session is None:
            sess = requests.Session()
            adapter = HTTPAdapter(pool_connections=4, pool_maxsize=8)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            sess.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
            self.session = sess
        else:
            self.session = session
        self._consecutive_cooldown_errors = 0
        self._cooldown_until = 0.0

    def __enter__(self) -> "LocalQuoteClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_session:
            self.session.close()

    @property
    def cooldown_remaining_seconds(self) -> float:
        rem = self._cooldown_until - self._clock()
        return max(0.0, rem)

    @property
    def in_cooldown(self) -> bool:
        return self.cooldown_remaining_seconds > 0.0

    def _record_em_status_error(self, status_code: int) -> None:
        if status_code in COOLDOWN_HTTP_CODES:
            self._consecutive_cooldown_errors += 1
            if self._consecutive_cooldown_errors >= self.cooldown_threshold:
                self._cooldown_until = self._clock() + self.cooldown_seconds

    def _fetch_eastmoney_batch(self, secids: Sequence[str]) -> tuple[dict[str, dict[str, object]], float]:
        t0 = time.perf_counter()
        resp = self.session.get(
            EASTMONEY_PUSH2_URL,
            params={
                "fltt": "2",
                "invt": "2",
                "fields": EASTMONEY_FIELDS,
                "secids": ",".join(secids),
            },
            headers={"Referer": EASTMONEY_REFERER},
            timeout=self.timeout,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        if resp.status_code != 200:
            self._record_em_status_error(resp.status_code)
            raise RuntimeError(f"东财 push2 返回 HTTP {resp.status_code}")
        payload = resp.json()
        if not isinstance(payload, Mapping):
            raise ValueError("东财 push2 响应非 JSON 对象")
        data = payload.get("data")
        diff = data.get("diff") if isinstance(data, Mapping) else None
        if not isinstance(diff, list):
            return {}, latency_ms
        # Successful JSON payload resets error streak
        self._consecutive_cooldown_errors = 0
        out: dict[str, dict[str, object]] = {}
        for row in diff:
            if not isinstance(row, Mapping):
                continue
            parsed = _parse_eastmoney_row(row, latency_ms)
            if parsed is not None:
                secid, item = parsed
                out[secid] = item
        return out, latency_ms

    def _fetch_tencent_batch(self, tx_symbols: Sequence[str]) -> tuple[dict[str, dict[str, object]], float]:
        t0 = time.perf_counter()
        resp = self.session.get(
            TENCENT_QUOTE_URL + ",".join(tx_symbols),
            headers={"Referer": TENCENT_REFERER},
            timeout=self.timeout,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        if resp.status_code != 200:
            raise RuntimeError(f"腾讯行情返回 HTTP {resp.status_code}")
        resp.encoding = "gbk"
        out: dict[str, dict[str, object]] = {}
        for line in resp.text.splitlines():
            parsed = _parse_tencent_line(line, latency_ms)
            if parsed is not None:
                sym, item = parsed
                out[sym] = item
        return out, latency_ms

    def fetch(
        self,
        codes: Sequence[str],
        *,
        allow_fallback: bool = True,
    ) -> dict[str, dict[str, object]]:
        """Fetch quotes keyed by the caller's original code strings (preserving request order)."""
        if not codes:
            return {}
        entries: list[tuple[str, str, str, str]] = []
        seen_keys: set[str] = set()
        for raw in codes:
            key = str(raw).strip()
            if not key or key in seen_keys:
                continue
            seen_keys.add(key)
            tx_sym, secid, code6 = to_eastmoney_secid(key)
            entries.append((key, tx_sym, secid, code6))

        results: dict[str, dict[str, object]] = {}

        # Primary source: Eastmoney push2 (unless currently in cooldown)
        if not self.in_cooldown:
            for start in range(0, len(entries), self.batch_size):
                chunk = entries[start : start + self.batch_size]
                secids = list(dict.fromkeys(secid for _k, _tx, secid, _c6 in chunk))
                try:
                    em_map, _lat = self._fetch_eastmoney_batch(secids)
                except (requests.RequestException, ValueError, RuntimeError):
                    if not allow_fallback:
                        raise
                    continue
                for key, _tx, secid, _c6 in chunk:
                    if secid in em_map:
                        results[key] = dict(em_map[secid])

        # Fallback source: Tencent qt.gtimg.cn for any missing keys
        missing = [e for e in entries if e[0] not in results]
        if missing and allow_fallback:
            for start in range(0, len(missing), self.batch_size):
                chunk = missing[start : start + self.batch_size]
                tx_syms = list(dict.fromkeys(tx for _k, tx, _sid, _c6 in chunk))
                try:
                    tx_map, _lat = self._fetch_tencent_batch(tx_syms)
                except (requests.RequestException, ValueError, RuntimeError):
                    continue
                for key, tx, _sid, _c6 in chunk:
                    if tx in tx_map:
                        results[key] = dict(tx_map[tx])

        # Return in caller's original request order
        return {key: results[key] for key, _tx, _sid, _c6 in entries if key in results}


def fetch_local_snapshots(
    codes: Sequence[str],
    *,
    allow_fallback: bool = True,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, dict[str, object]]:
    """Convenience one-shot wrapper around `LocalQuoteClient` (local use only)."""
    with LocalQuoteClient(timeout=timeout) as client:
        return client.fetch(codes, allow_fallback=allow_fallback)


def _fmt_num(val: object, ndigits: int = 3, *, signed: bool = False, suffix: str = "") -> str:
    f = _to_float_opt(val)
    if f is None:
        return "-"
    fmt = f"{{:{'+' if signed else ''}.{ndigits}f}}{{}}"
    return fmt.format(f, suffix)


def _fmt_table(quotes: Mapping[str, Mapping[str, object]]) -> str:
    headers = ("代码", "名称", "现价", "涨跌幅", "成交额(亿)", "IOPV", "行情时间", "来源", "耗时(ms)")
    rows: list[tuple[str, ...]] = []
    for key, q in quotes.items():
        dec = int(q["decimals"]) if isinstance(q.get("decimals"), int) else 3
        amt = _to_float_opt(q.get("amount_yuan"))
        amt_yi = f"{amt / 1e8:.2f}" if amt is not None else "-"
        rows.append(
            (
                str(q.get("code") or key),
                str(q.get("name") or "-"),
                _fmt_num(q.get("last_price"), dec),
                _fmt_num(q.get("change_pct"), 2, signed=True, suffix="%"),
                amt_yi,
                _fmt_num(q.get("iopv"), 4),
                str(q.get("quote_time") or "-"),
                str(q.get("source") or "-"),
                _fmt_num(q.get("latency_ms"), 1),
            )
        )
    if not rows:
        return "无返回行情。"
    widths = [max(len(h), *(len(r[i]) for r in rows)) for i, h in enumerate(headers)]
    lines = [" | ".join(headers[i].ljust(widths[i]) for i in range(len(headers)))]
    lines.append("-+-".join("-" * w for w in widths))
    for r in rows:
        lines.append(" | ".join(r[i].ljust(widths[i]) for i in range(len(headers))))
    return "\n".join(lines)


def _run_bench(codes: Sequence[str], *, timeout: float) -> dict[str, object]:
    entries = [to_eastmoney_secid(c) for c in codes]
    secids = list(dict.fromkeys(sid for _tx, sid, _c6 in entries))
    tx_syms = list(dict.fromkeys(tx for tx, _sid, _c6 in entries))

    with LocalQuoteClient(timeout=timeout) as cold_client:
        em_cold_map, em_cold_ms = cold_client._fetch_eastmoney_batch(secids)
        em_warm_map, em_warm_ms = cold_client._fetch_eastmoney_batch(secids)
        tx_map, tx_ms = cold_client._fetch_tencent_batch(tx_syms)

    return {
        "codes": list(codes),
        "eastmoney_cold_ms": round(em_cold_ms, 1),
        "eastmoney_cold_count": len(em_cold_map),
        "eastmoney_warm_ms": round(em_warm_ms, 1),
        "eastmoney_warm_count": len(em_warm_map),
        "tencent_ms": round(tx_ms, 1),
        "tencent_count": len(tx_map),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tools.local_quotes",
        description="观潮本地极速行情工具（东财 push2 主源 + 腾讯兜底，严禁接入云端监控）",
    )
    parser.add_argument("codes", nargs="+", help="证券代码列表（如 588170 510300 562500 sh000300）")
    parser.add_argument("--json", action="store_true", help="输出 JSON 格式")
    parser.add_argument("--no-fallback", action="store_true", help="禁用腾讯兜底，东财失败时直接报错")
    parser.add_argument("--bench", action="store_true", help="对比东财冷/热与腾讯请求耗时")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help=f"超时秒数（默认 {DEFAULT_TIMEOUT}）")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.bench:
        bench = _run_bench(args.codes, timeout=args.timeout)
        if args.json:
            print(json.dumps(bench, ensure_ascii=False, indent=2))
        else:
            print(
                f"基准对比（{len(bench['codes'])} 只标的）："
                f"东财冷={bench['eastmoney_cold_ms']}ms ({bench['eastmoney_cold_count']}条)｜"
                f"东财热={bench['eastmoney_warm_ms']}ms ({bench['eastmoney_warm_count']}条)｜"
                f"腾讯={bench['tencent_ms']}ms ({bench['tencent_count']}条)"
            )
        return 0

    quotes = fetch_local_snapshots(
        args.codes,
        allow_fallback=not args.no_fallback,
        timeout=args.timeout,
    )
    if args.json:
        print(json.dumps(quotes, ensure_ascii=False, indent=2))
    else:
        print(_fmt_table(quotes))
    return 0 if quotes else 1


if __name__ == "__main__":
    raise SystemExit(main())
