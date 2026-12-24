from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from importlib import import_module
from threading import Lock
from time import monotonic
from typing import Iterable, Protocol

import requests

from .core import SHANGHAI, local_now

LOG = logging.getLogger(__name__)

PRICE_SCALE = 10000
CODE_PATTERN = re.compile(r"^[0-9]{6}$")
TENCENT_IDX_TOTAL_SHARES = 72
TENCENT_IDX_PREMIUM_PCT = 77
TENCENT_IDX_IOPV = 78
TENCENT_IDX_PREV_NAV = 81

# 已知场外联接基金 -> 对应场内 ETF 提示（须由用户确认，不自动替换）
FEEDER_HINTS: dict[str, dict[str, str]] = {
    "024418": {
        "feeder_code": "024418",
        "feeder_name": "华夏科创半导体材料设备主题 ETF 联接",
        "etf_code": "588170",
        "etf_name": "科创半导体 ETF 华夏",
    },
}

MORNING_START = time(9, 30, 0)
MORNING_END = time(11, 30, 0)
AFTERNOON_START = time(13, 0, 0)
AFTERNOON_END = time(15, 0, 0)
SESSION_GRACE = timedelta(seconds=30)
DEFAULT_MAX_STALENESS = timedelta(seconds=30)
FUTURE_TOLERANCE = timedelta(seconds=3)


class QuoteError(RuntimeError):
    pass


class UnsupportedSecurityError(ValueError):
    def __init__(self, message: str, *, suggestion: dict[str, str] | None = None):
        super().__init__(message)
        self.suggestion = suggestion


@dataclass(frozen=True)
class SecurityMeta:
    code: str
    market: str      # "sh" | "sz"
    kind: str        # "etf" | "stock"
    decimals: int    # 3 for ETF, 2 for A-share stock

    @property
    def symbol(self) -> str:
        return f"{self.market}{self.code}"


@dataclass(frozen=True)
class QuoteSnapshot:
    code: str
    market: str
    name: str
    kind: str
    decimals: int
    last_price: int          # fixed-point int (yuan * PRICE_SCALE)
    prev_close: int          # fixed-point int (yuan * PRICE_SCALE)
    quote_time: datetime     # Beijing naive datetime
    sample_time: datetime    # Beijing naive datetime
    status: str              # "trading" | "suspended" | "closed" | "unknown"
    source: str
    volume: float = 0.0                  # normalized to shares (股/份)
    open_price: int = 0                  # fixed-point int (yuan * PRICE_SCALE)
    high_price: int = 0                  # fixed-point int (yuan * PRICE_SCALE)
    low_price: int = 0                   # fixed-point int (yuan * PRICE_SCALE)
    amount: float = 0.0                  # turnover in RMB yuan
    bid1_price: int = 0                  # fixed-point int (yuan * PRICE_SCALE)
    ask1_price: int = 0                  # fixed-point int (yuan * PRICE_SCALE)
    iopv: int = 0                        # ETF real-time IOPV (yuan * PRICE_SCALE, 4 decimals)
    premium_bps: int | None = None       # ETF (last / iopv - 1) in basis points
    total_shares: int | None = None      # ETF exchange-published total shares

    def __post_init__(self) -> None:
        if self.quote_time.tzinfo is not None:
            object.__setattr__(self, "quote_time", self.quote_time.astimezone(SHANGHAI).replace(tzinfo=None))
        if self.sample_time.tzinfo is not None:
            object.__setattr__(self, "sample_time", self.sample_time.astimezone(SHANGHAI).replace(tzinfo=None))


class QuoteProvider(Protocol):
    name: str

    def fetch_snapshots(self, codes: Iterable[str], *, now: datetime | None = None) -> dict[str, QuoteSnapshot]: ...


def classify_security(code: str) -> SecurityMeta:
    cleaned = str(code or "").strip()
    if not CODE_PATTERN.fullmatch(cleaned):
        raise UnsupportedSecurityError("证券代码须为 6 位数字")
    if cleaned in FEEDER_HINTS:
        hint = FEEDER_HINTS[cleaned]
        raise UnsupportedSecurityError(
            f"{cleaned} 为场外联接基金，无场内实时成交价；如需跟踪对应场内 ETF，请确认选择 {hint['etf_code']}（{hint['etf_name']}）",
            suggestion=hint,
        )
    if cleaned.startswith(("51", "52", "56", "588", "589")):
        return SecurityMeta(cleaned, "sh", "etf", 3)
    if cleaned.startswith(("159",)):
        return SecurityMeta(cleaned, "sz", "etf", 3)
    if cleaned.startswith(("60", "688", "689")):
        return SecurityMeta(cleaned, "sh", "stock", 2)
    if cleaned.startswith(("00", "30")):
        return SecurityMeta(cleaned, "sz", "stock", 2)
    raise UnsupportedSecurityError(f"暂不支持证券代码 {cleaned}（首版支持沪深场内 ETF 及 A 股个股）")


def parse_price_int(value: str | Decimal | int | float, decimals: int) -> int:
    if isinstance(value, bool):
        raise ValueError("价格无效")
    raw = str(value).strip()
    if not raw:
        raise ValueError("请输入目标价格")
    try:
        dec = Decimal(raw)
    except InvalidOperation:
        raise ValueError("目标价格须为有效数字") from None
    if not dec.is_finite() or dec <= 0:
        raise ValueError("目标价格须为大于 0 的数字")
    normalized = dec.normalize()
    exponent = normalized.as_tuple().exponent
    frac_digits = max(0, -exponent) if isinstance(exponent, int) else 0
    if frac_digits > decimals:
        label = "场内 ETF" if decimals == 3 else "A 股个股"
        raise ValueError(f"{label} 价格最多保留 {decimals} 位小数，当前输入超出精度，请调整后再保存")
    scaled = dec * PRICE_SCALE
    if scaled != int(scaled):
        raise ValueError("价格超出支持的最小精度")
    return int(scaled)


def price_from_quote(value: str | Decimal | float, *, allow_zero: bool = False) -> int:
    raw = str(value or "").strip()
    if not raw:
        return 0
    try:
        dec = Decimal(raw)
    except InvalidOperation:
        return 0
    if not dec.is_finite() or dec < 0 or (not allow_zero and dec <= 0):
        return 0
    return int((dec * PRICE_SCALE).quantize(Decimal("1")))


def format_price(price_int: int, decimals: int) -> str:
    dec = Decimal(price_int) / Decimal(PRICE_SCALE)
    return f"{dec:.{decimals}f}"


def in_monitor_window(now: datetime) -> str | None:
    """Return active monitoring session ('morning' / 'afternoon') including 30s end-of-session grace."""
    t = now.time()
    morning_grace_end = (datetime.combine(now.date(), MORNING_END) + SESSION_GRACE).time()
    afternoon_grace_end = (datetime.combine(now.date(), AFTERNOON_END) + SESSION_GRACE).time()
    if MORNING_START <= t <= morning_grace_end:
        return "morning"
    if AFTERNOON_START <= t <= afternoon_grace_end:
        return "afternoon"
    return None


def is_lunch_break(now: datetime) -> bool:
    t = now.time()
    morning_grace_end = (datetime.combine(now.date(), MORNING_END) + SESSION_GRACE).time()
    return morning_grace_end < t < AFTERNOON_START


def validate_snapshot(
    snapshot: QuoteSnapshot,
    expected_code: str,
    session_day: date,
    now: datetime,
    *,
    last_seen: tuple[datetime, int] | None = None,
    max_staleness: timedelta = DEFAULT_MAX_STALENESS,
) -> tuple[bool, str | None]:
    if snapshot.code != expected_code:
        return False, "错码"
    if snapshot.last_price <= 0:
        return False, "零价或无效价"
    if snapshot.status == "suspended":
        return False, "停牌"
    if snapshot.status != "trading":
        return False, f"非交易状态({snapshot.status})"
    if snapshot.quote_time.date() != session_day:
        return False, "非当日行情"
    if snapshot.quote_time > now + FUTURE_TOLERANCE:
        return False, "未来时间"

    qt = snapshot.quote_time.time()
    in_morning = MORNING_START <= qt <= MORNING_END
    in_afternoon = AFTERNOON_START <= qt <= AFTERNOON_END
    if not (in_morning or in_afternoon):
        return False, "非交易时段行情"

    active_session = in_monitor_window(now)
    if active_session is None:
        return False, "当前非监控时段"
    if active_session == "afternoon" and in_morning:
        return False, "午后收到上午旧行情"
    if active_session == "morning" and in_afternoon:
        return False, "上午收到午后异常行情"

    age = now - snapshot.quote_time
    if age > max_staleness:
        return False, f"行情延迟({int(age.total_seconds())}s)"

    if last_seen is not None:
        prev_time, prev_price = last_seen
        if snapshot.quote_time < prev_time:
            return False, "行情时间倒退"
        if snapshot.quote_time == prev_time and snapshot.last_price == prev_price:
            return False, "重复行情"

    return True, None


class _BackoffState:
    def __init__(self, initial: int = 15, maximum: int = 300):
        self.initial = initial
        self.maximum = maximum
        self.lock = Lock()
        self.cooldown = 0
        self.retry_at = 0.0

    def check(self, label: str) -> None:
        with self.lock:
            if monotonic() < self.retry_at:
                raise QuoteError(f"{label}处于退避期")

    def fail(self, label: str) -> None:
        with self.lock:
            self.cooldown = min(self.maximum, max(self.initial, self.cooldown * 2))
            self.retry_at = monotonic() + self.cooldown
            LOG.warning("%s请求失败，退避 %d 秒", label, self.cooldown)

    def succeed(self) -> None:
        with self.lock:
            self.cooldown = 0
            self.retry_at = 0.0


def _build_pooled_session() -> requests.Session:
    sess = requests.Session()
    adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8)
    sess.mount("https://", adapter)
    sess.mount("http://", adapter)
    return sess


class TencentQuoteProvider:
    name = "tencent"
    url = "https://qt.gtimg.cn/q="

    def __init__(self, timeout: tuple[float, float] = (3.0, 6.0), *, session: requests.Session | None = None):
        self.timeout = timeout
        self.backoff = _BackoffState()
        self._owns_session = session is None
        self._session = session if session is not None else _build_pooled_session()
        self._sess_lock = Lock()

    def close(self) -> None:
        if self._owns_session:
            with self._sess_lock:
                self._session.close()

    def __enter__(self) -> TencentQuoteProvider:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def _get_with_stale_reconnect(self, url: str) -> requests.Response:
        # Single-threaded polling contract; lock guards session swap on idle socket reset.
        try:
            with self._sess_lock:
                sess = self._session
            return sess.get(url, timeout=self.timeout, allow_redirects=False)
        except requests.Timeout:
            # S5: Do not double-wait on real ConnectTimeout/ReadTimeout before entering backoff.
            raise
        except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
            if not self._owns_session:
                raise
            # After 90-minute lunch break, peer may reset idle keep-alive socket; swap once before backoff.
            with self._sess_lock:
                self._session.close()
                self._session = _build_pooled_session()
                sess = self._session
            return sess.get(url, timeout=self.timeout, allow_redirects=False)

    def fetch_snapshots(self, codes: Iterable[str], *, now: datetime | None = None) -> dict[str, QuoteSnapshot]:
        metas = [classify_security(code) for code in dict.fromkeys(codes)]
        if not metas:
            return {}
        self.backoff.check("腾讯实时行情")
        symbols = ",".join(meta.symbol for meta in metas)
        try:
            response = self._get_with_stale_reconnect(self.url + symbols)
            response.raise_for_status()
            text = response.content.decode("gbk", errors="replace")
        except requests.RequestException as exc:
            self.backoff.fail("腾讯实时行情")
            raise QuoteError(f"腾讯实时行情请求失败 ({type(exc).__name__})") from None
        self.backoff.succeed()
        sample_time = now if now is not None else local_now()
        return parse_tencent_payload(text, metas, sample_time, source=self.name)


def parse_tencent_payload(
    text: str,
    metas: list[SecurityMeta],
    sample_time: datetime,
    *,
    source: str = "tencent",
) -> dict[str, QuoteSnapshot]:
    by_symbol = {meta.symbol: meta for meta in metas}
    result: dict[str, QuoteSnapshot] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("v_") or '="' not in line:
            continue
        head, _, rest = line.partition('="')
        symbol = head[2:]
        meta = by_symbol.get(symbol)
        if meta is None:
            continue
        body = rest.rstrip('";')
        parts = body.split("~")
        if len(parts) < 33:
            continue
        name = parts[1].strip()
        code = parts[2].strip()
        last_price = price_from_quote(parts[3], allow_zero=True)
        prev_close = price_from_quote(parts[4], allow_zero=True)
        open_price = price_from_quote(parts[5], allow_zero=True)
        high_price = price_from_quote(parts[33], allow_zero=True) if len(parts) > 33 else 0
        low_price = price_from_quote(parts[34], allow_zero=True) if len(parts) > 34 else 0
        bid1_price = price_from_quote(parts[9], allow_zero=True) if len(parts) > 9 else 0
        ask1_price = price_from_quote(parts[19], allow_zero=True) if len(parts) > 19 else 0
        try:
            # Tencent reports volume in lots (100 shares); normalize to shares to match Sina.
            volume = float(parts[6] or 0.0) * 100.0
        except ValueError:
            volume = 0.0
        amount = 0.0
        if len(parts) > 35 and "/" in parts[35]:
            sub = parts[35].split("/")
            if len(sub) >= 3:
                try:
                    amount = float(sub[2] or 0.0)
                except ValueError:
                    amount = 0.0
        if amount <= 0.0 and len(parts) > 37:
            try:
                amount = float(parts[37] or 0.0) * 10000.0
            except ValueError:
                amount = 0.0
        iopv = 0
        premium_bps: int | None = None
        total_shares: int | None = None
        if meta.kind == "etf" and len(parts) > TENCENT_IDX_IOPV:
            raw_sh = parts[TENCENT_IDX_TOTAL_SHARES].strip()
            if raw_sh.isdigit() and int(raw_sh) > 0:
                total_shares = int(raw_sh)
            cand_iopv = price_from_quote(parts[TENCENT_IDX_IOPV], allow_zero=True)
            ref_p = last_price if last_price > 0 else prev_close
            if cand_iopv > 0 and (ref_p <= 0 or (ref_p // 2) <= cand_iopv <= (ref_p * 3 // 2)):
                iopv = cand_iopv
                if last_price > 0:
                    premium_bps = int(round((last_price / iopv - 1.0) * 10000))
        ts_raw = parts[30].strip()
        try:
            quote_time = datetime.strptime(ts_raw, "%Y%m%d%H%M%S")
        except ValueError:
            continue
        status_flag = parts[40].strip() if len(parts) > 40 else ""
        if status_flag in {"D", "S"} or (last_price <= 0 and open_price <= 0):
            status = "suspended"
        elif last_price > 0:
            status = "trading"
        else:
            status = "unknown"
        if not name:
            continue
        result[meta.code] = QuoteSnapshot(
            code=code,
            market=meta.market,
            name=name,
            kind=meta.kind,
            decimals=meta.decimals,
            last_price=last_price,
            prev_close=prev_close,
            quote_time=quote_time,
            sample_time=sample_time,
            status=status,
            source=source,
            volume=volume,
            open_price=open_price,
            high_price=high_price,
            low_price=low_price,
            amount=amount,
            bid1_price=bid1_price,
            ask1_price=ask1_price,
            iopv=iopv,
            premium_bps=premium_bps,
            total_shares=total_shares,
        )
    return result


class SinaQuoteProvider:
    name = "sina"
    url = "https://hq.sinajs.cn/list="

    def __init__(self, timeout: tuple[float, float] = (3.0, 6.0), *, session: requests.Session | None = None):
        self.timeout = timeout
        self.backoff = _BackoffState()
        self._owns_session = session is None
        self._session = session if session is not None else _build_pooled_session()
        self._sess_lock = Lock()

    def close(self) -> None:
        if self._owns_session:
            with self._sess_lock:
                self._session.close()

    def __enter__(self) -> SinaQuoteProvider:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def _get_with_stale_reconnect(self, url: str) -> requests.Response:
        headers = {"Referer": "https://finance.sina.com.cn"}
        try:
            with self._sess_lock:
                sess = self._session
            return sess.get(url, headers=headers, timeout=self.timeout, allow_redirects=False)
        except requests.Timeout:
            raise
        except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
            if not self._owns_session:
                raise
            with self._sess_lock:
                self._session.close()
                self._session = _build_pooled_session()
                sess = self._session
            return sess.get(url, headers=headers, timeout=self.timeout, allow_redirects=False)

    def fetch_snapshots(self, codes: Iterable[str], *, now: datetime | None = None) -> dict[str, QuoteSnapshot]:
        metas = [classify_security(code) for code in dict.fromkeys(codes)]
        if not metas:
            return {}
        self.backoff.check("新浪实时行情")
        symbols = ",".join(meta.symbol for meta in metas)
        try:
            response = self._get_with_stale_reconnect(self.url + symbols)
            response.raise_for_status()
            text = response.content.decode("gbk", errors="replace")
        except requests.RequestException as exc:
            self.backoff.fail("新浪实时行情")
            raise QuoteError(f"新浪实时行情请求失败 ({type(exc).__name__})") from None
        self.backoff.succeed()
        sample_time = now if now is not None else local_now()
        return parse_sina_payload(text, metas, sample_time, source=self.name)


def parse_sina_payload(
    text: str,
    metas: list[SecurityMeta],
    sample_time: datetime,
    *,
    source: str = "sina",
) -> dict[str, QuoteSnapshot]:
    by_symbol = {meta.symbol: meta for meta in metas}
    result: dict[str, QuoteSnapshot] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("var hq_str_") or '="' not in line:
            continue
        head, _, rest = line.partition('="')
        symbol = head[len("var hq_str_"):]
        meta = by_symbol.get(symbol)
        if meta is None:
            continue
        body = rest.rstrip('";')
        parts = body.split(",")
        if len(parts) < 32:
            continue
        name = parts[0].strip()
        open_price = price_from_quote(parts[1], allow_zero=True)
        prev_close = price_from_quote(parts[2], allow_zero=True)
        last_price = price_from_quote(parts[3], allow_zero=True)
        high_price = price_from_quote(parts[4], allow_zero=True)
        low_price = price_from_quote(parts[5], allow_zero=True)
        bid1_price = price_from_quote(parts[6], allow_zero=True)
        ask1_price = price_from_quote(parts[7], allow_zero=True)
        try:
            volume = float(parts[8] or 0.0)
        except ValueError:
            volume = 0.0
        try:
            amount = float(parts[9] or 0.0)
        except ValueError:
            amount = 0.0
        try:
            quote_time = datetime.fromisoformat(f"{parts[30].strip()} {parts[31].strip()}")
        except ValueError:
            continue
        flag = parts[32].strip() if len(parts) > 32 else "00"
        if flag in {"03", "04"} or (last_price <= 0 and open_price <= 0):
            status = "suspended"
        elif last_price > 0:
            status = "trading"
        else:
            status = "unknown"
        if not name:
            continue
        result[meta.code] = QuoteSnapshot(
            code=meta.code,
            market=meta.market,
            name=name,
            kind=meta.kind,
            decimals=meta.decimals,
            last_price=last_price,
            prev_close=prev_close,
            quote_time=quote_time,
            sample_time=sample_time,
            status=status,
            source=source,
            volume=volume,
            open_price=open_price,
            high_price=high_price,
            low_price=low_price,
            amount=amount,
            bid1_price=bid1_price,
            ask1_price=ask1_price,
        )
    return result


class FallbackQuoteProvider:
    def __init__(self, primary: QuoteProvider, fallback: QuoteProvider):
        self.primary = primary
        self.fallback = fallback
        self.name = f"{primary.name}+{fallback.name}"

    def close(self) -> None:
        for p in (self.primary, self.fallback):
            close_fn = getattr(p, "close", None)
            if callable(close_fn):
                close_fn()

    def fetch_snapshots(self, codes: Iterable[str], *, now: datetime | None = None) -> dict[str, QuoteSnapshot]:
        code_list = list(dict.fromkeys(codes))
        if not code_list:
            return {}
        result: dict[str, QuoteSnapshot] = {}
        primary_error: Exception | None = None
        try:
            result.update(self.primary.fetch_snapshots(code_list, now=now))
        except QuoteError as exc:
            primary_error = exc
        missing = [code for code in code_list if code not in result]
        if missing:
            try:
                result.update(self.fallback.fetch_snapshots(missing, now=now))
            except QuoteError:
                if primary_error is not None and not result:
                    raise primary_error
        return result


def make_quote_provider(spec: str = "tencent,sina") -> QuoteProvider:
    cleaned = (spec or "tencent,sina").strip()
    if "," in cleaned:
        parts = [make_quote_provider(part) for part in cleaned.split(",") if part.strip()]
        provider = parts[0]
        for nxt in parts[1:]:
            provider = FallbackQuoteProvider(provider, nxt)
        return provider
    if cleaned == "tencent":
        return TencentQuoteProvider()
    if cleaned == "sina":
        return SinaQuoteProvider()
    module, separator, factory = cleaned.partition(":")
    if not separator:
        raise ValueError("实时行情源须为 tencent、sina、tencent,sina 或 模块名:工厂名")
    return getattr(import_module(module), factory)()
