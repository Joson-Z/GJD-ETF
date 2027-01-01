"""Offline market observations. Prices are per unit in the ledger currency (CNY).

currency is the QDII's original currency, never an implicit FX conversion. Returns
are ratios. Calendar days and instants are compared in fixed UTC+08:00.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from pathlib import Path

from .events import local_path
from .models import CALC, LedgerError, iso, key, loads, number, require

ZONE = timezone(timedelta(hours=8))
DEFAULT_MAX_NAV_GAP_DAYS = 12
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                   r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-5][0-9])")
COMMON = {"symbol", "valuation_tag", "price", "value_day", "observed_at", "source"}
REQUIRED = {
    "LIVE_QUOTE": {"quote_time"},
    "PROXY_EST": {"proxy_symbol", "base_nav", "base_nav_day", "proxy_return", "coverage_note"},
    "OFFICIAL_NAV": {"nav_day"},
    "LAGGED_QDII": {"nav_day", "currency"},
}
ALLOWED = {
    "etf": ("LIVE_QUOTE",),
    "money_fund": ("LIVE_QUOTE",),
    "otc_fund": ("OFFICIAL_NAV", "PROXY_EST"),
    "qdii": ("LAGGED_QDII",),
}


def instant(value):
    require(isinstance(value, str) and STAMP.fullmatch(value), "explicit timestamp offset required")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(ZONE).isoformat()
    except (ValueError, OverflowError):
        raise LedgerError("invalid timestamp") from None


def signed(value):
    if isinstance(value, str):
        negative = value.startswith("-")
        magnitude = number(value[1:] if negative else value)
    else:
        require(type(value) in (int, Decimal), "decimal ratio required")
        raw = Decimal(value)
        negative, magnitude = raw.is_signed(), number(raw.copy_abs())
    # Equal duplicate rows must hash identically even for Decimal("-0").
    return magnitude.copy_negate() if negative and magnitude else magnitude


@dataclass(frozen=True)
class Observation:
    symbol: str
    valuation_tag: str
    price: Decimal
    value_day: str
    observed_at: str
    source: str
    quote_time: str | None = None
    nav_day: str | None = None
    currency: str = "CNY"
    corporate_action_flag: bool = False
    reported_daily_return: Decimal | None = None
    proxy_symbol: str | None = None
    base_nav: Decimal | None = None
    base_nav_day: str | None = None
    proxy_return: Decimal | None = None
    coverage_note: str | None = None


def _parse(row, day, seen):
    tag = key(row.get("valuation_tag"))
    require(tag in REQUIRED, "unknown valuation tag")
    required = COMMON | REQUIRED[tag]
    optional = {"price_currency"}
    if tag == "OFFICIAL_NAV":
        optional.update(("corporate_action_flag", "reported_daily_return"))
    require(required <= row.keys() <= required | optional, "wrong observation fields")
    require(row.get("price_currency", "CNY") == "CNY", "convert price to ledger currency first")
    require(day <= seen[:10], "observation precedes value day")
    symbol = key(row["symbol"])
    price = number(row["price"], positive=True)
    fields = {}
    if tag == "LIVE_QUOTE":
        time = instant(row["quote_time"])
        require(time[:10] == day and time <= seen, "inconsistent quote time")
        fields["quote_time"] = time
    elif tag == "PROXY_EST":
        proxy, note = key(row["proxy_symbol"]), row["coverage_note"]
        base, rate = number(row["base_nav"], positive=True), signed(row["proxy_return"])
        base_day = iso(row["base_nav_day"])
        require(proxy != symbol and base_day < day and rate > -1, "invalid proxy basis")
        require(isinstance(note, str) and note.strip() and len(note) <= 256, "proxy coverage required")
        # Allow half a tick for four-place NAV disclosure.
        require(abs(price - base * (1 + rate)) <= Decimal("0.00005"), "proxy price mismatch")
        fields.update(proxy_symbol=proxy, base_nav=base, base_nav_day=base_day,
                      proxy_return=rate, coverage_note=note)
    else:
        require(iso(row["nav_day"]) == day, "inconsistent NAV day")
        fields["nav_day"] = day
        if tag == "OFFICIAL_NAV":
            flag = row.get("corporate_action_flag", False)
            require(type(flag) is bool, "boolean corporate action flag required")
            fields["corporate_action_flag"] = flag
            if "reported_daily_return" in row:
                fields["reported_daily_return"] = signed(row["reported_daily_return"])
        else:
            currency = row["currency"]
            require(isinstance(currency, str) and re.fullmatch("[A-Z]{3}", currency),
                    "three-letter currency required")
            fields["currency"] = currency
    return Observation(symbol, tag, price, day, seen, key(row["source"]), **fields)


def _rows(source):
    if isinstance(source, (str, Path)):
        path = local_path(source)
        require(path.suffix.lower() in (".json", ".jsonl"), "market JSON or JSONL required")
        with path.open(encoding="utf-8-sig") as stream:
            if path.suffix.lower() == ".jsonl":
                for line in stream:
                    if line.strip():
                        yield loads(line)
                return
            source = loads(stream.read())
    if isinstance(source, dict):
        if set(source) == {"observations"}:
            source = source["observations"]
        elif "symbol" in source:
            source = [source]
        else:
            for symbol, group in source.items():
                for row in group if isinstance(group, (list, tuple)) else [group]:
                    require(isinstance(row, dict) and row.get("symbol") == symbol,
                            "inconsistent symbol map")
                    yield row
            return
    require(isinstance(source, (tuple, list)), "market rows required")
    yield from source


def load_observations(source, as_of, cutoff_at):
    """Coalesce equivalent timestamps within one symbol, tag and value day."""
    cutoff = instant(cutoff_at)
    require(iso(as_of) <= cutoff[:10], "as_of beyond cutoff")
    visible = {}
    with localcontext(CALC):
        for row in _rows(source):
            require(isinstance(row, dict), "market object required")
            seen = instant(row.get("observed_at"))
            if seen > cutoff:
                continue
            day = iso(row.get("value_day"))
            if day > as_of:
                continue
            obs = _parse(row, day, seen)
            k = (obs.symbol, obs.valuation_tag, obs.value_day, seen)
            require(visible.setdefault(k, obs) == obs, "conflicting observations at one instant")
    return tuple(visible[k] for k in sorted(visible))


class MarketFeed:
    """Use the latest visible revision, without turning a late tick into a new quote."""
    def __init__(self, source, as_of, cutoff_at, *, max_nav_gap_days=DEFAULT_MAX_NAV_GAP_DAYS):
        require(type(max_nav_gap_days) is int and max_nav_gap_days > 0, "invalid comparison NAV window")
        self.max_nav_gap_days = max_nav_gap_days
        self.records = {}
        for obs in load_observations(source, as_of, cutoff_at):
            by_day = self.records.setdefault((obs.symbol, obs.valuation_tag), {})
            prior = by_day.get(obs.value_day)
            # Rows are ordered by observation time within each day and label.
            # Revisions of the same tick are valid. An older tick cannot supersede it.
            if prior and obs.quote_time and obs.quote_time < prior.quote_time:
                continue
            by_day[obs.value_day] = obs

    def select(self, symbol, asset_type):
        tags = ALLOWED[asset_type]
        options = []
        for tag in tags:
            series = self.records.get((symbol, tag))
            if series:
                options.append(series[max(series)])
        # Most recent day first. On a tie the official observation wins, even
        # if it needs review and a later proxy estimate looks plausible.
        return max(options, key=lambda x: x.value_day, default=None)

    def previous_nav(self, obs):
        series = self.records.get((obs.symbol, "OFFICIAL_NAV"), {})
        prior = max((day for day in series if day < obs.value_day), default=None)
        if prior is None:
            return None
        gap = (date.fromisoformat(obs.value_day) - date.fromisoformat(prior)).days
        return series[prior] if gap <= self.max_nav_gap_days else None
