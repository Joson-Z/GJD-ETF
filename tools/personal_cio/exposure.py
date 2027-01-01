"""Dated, offline exposure labels. No inferred constituent weights or extra proxy holdings."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, localcontext
import re

from .ledger import fingerprint
from .market_feed import instant
from .models import CALC, ZERO, dumps, iso, key, number, require
from .valuation import _check


@dataclass(frozen=True)
class LotTrace:
    lot_id: str
    confirmed_date: str
    shares: Decimal
    locked_shares: Decimal


@dataclass(frozen=True)
class Exposure:
    symbol: str
    asset_type: str
    value: Decimal | None
    weight: Decimal | None
    lots: tuple[LotTrace, ...]
    proxy_group: str | None
    proxy_source: str | None
    proxy_observed_at: str | None
    sectors: tuple[str, ...]
    source: str | None
    effective_day: str | None
    observed_at: str | None
    fx_currency: str | None
    fx_weight: Decimal | None
    issues: tuple[str, ...]


@dataclass(frozen=True)
class Group:
    name: str
    symbols: tuple[str, ...]
    known_value: Decimal
    weight: Decimal | None
    unpriced: tuple[str, ...]


@dataclass(frozen=True)
class Exposures:
    day: str
    cutoff_at: str
    snapshot_hash: str
    mapping_hash: str
    denominator: Decimal | None
    assets: tuple[Exposure, ...]
    proxies: tuple[Group, ...]
    sectors: tuple[Group, ...]
    unknown_values: tuple[str, ...]
    unknown_proxies: tuple[str, ...]
    unknown_sectors: tuple[str, ...]
    proxy_coverage: Decimal | None
    sector_coverage: Decimal | None


def names(values):
    require(isinstance(values, (list, tuple)), "list of names required")
    return tuple(sorted({key(x) for x in values}))


def _labels(snapshot, mappings):
    required = {"effective_day", "observed_at", "source", "symbol"}
    allowed = required | {"proxy_symbol", "sectors", "fx_currency", "fx_weight"}
    visible = {}
    for row in mappings:
        require(isinstance(row, dict), "mapping object required")
        day, seen = iso(row.get("effective_day")), instant(row.get("observed_at"))
        if day > snapshot.as_of or seen > snapshot.cutoff_at:
            continue
        require(required <= row.keys() <= allowed, "invalid mapping fields")
        symbol = key(row["symbol"])
        info = dict(row, source=key(row["source"]), observed_at=seen, sectors=names(row.get("sectors", ())))
        if "proxy_symbol" in row:
            key(row["proxy_symbol"])
        if "fx_currency" in row or "fx_weight" in row:
            currency = row.get("fx_currency")
            require(isinstance(currency, str) and re.fullmatch("[A-Z]{3}", currency) and currency != "CNY",
                    "foreign currency required")
            info["fx_weight"] = number(row.get("fx_weight"))
            require(info["fx_weight"] <= 1, "invalid FX exposure fraction")
        stamp = symbol, day, seen
        require(visible.setdefault(stamp, info) == info, "conflicting mapping versions")
    return {k[0]: visible[k] for k in sorted(visible)}


def _asset(item, lots, info, total):
    p = lots[0]
    proxy = info.get("proxy_symbol")
    issues = []
    if item.market_value is None:
        issues.append(p.review_reason or p.missing_reason or "stale")
    if p.proxy_symbol and proxy and proxy != p.proxy_symbol:
        proxy = None
        issues.append("conflicting_proxy")
    elif p.proxy_symbol:
        proxy = p.proxy_symbol
    elif proxy is None:
        if p.asset_type == "otc_fund":
            issues.append("unknown_proxy")
        else:
            proxy = p.symbol
    if not info.get("sectors"):
        issues.append("unknown_sector")
    if p.asset_type == "qdii" and "fx_weight" not in info:
        issues.append("unknown_fx")
    weight = item.market_value / total if total and item.market_value is not None else None
    mapped = proxy is not None and proxy == info.get("proxy_symbol")
    return Exposure(
        item.symbol, p.asset_type, item.market_value, weight,
        tuple(LotTrace(x.lot_id, x.confirmed_date, x.shares, x.locked_shares) for x in lots),
        proxy, p.proxy_source or (info["source"] if mapped else None),
        p.proxy_observed_at or (info["observed_at"] if mapped else None),
        info.get("sectors", ()), info.get("source"),
        info.get("effective_day"), info.get("observed_at"), info.get("fx_currency"),
        info.get("fx_weight"), tuple(issues))


def _groups(assets, denominator, by_sector):
    buckets = {}
    for x in assets:
        labels = x.sectors if by_sector else (x.proxy_group,) if x.proxy_group else ()
        for label in labels:
            buckets.setdefault(label, []).append(x)
    result = []
    for label, items in sorted(buckets.items()):
        known = sum((x.value for x in items if x.value is not None), ZERO)
        missing = tuple(x.symbol for x in items if x.value is None)
        weight = known/denominator if denominator and not missing else None
        result.append(Group(label, tuple(x.symbol for x in items), known, weight, missing))
    return tuple(result)


def build_exposures(snapshot, mappings=()):
    """Labels are complete replacements on (effective_day, observed_at), cut off at the mark."""
    _check(snapshot)
    labels = _labels(snapshot, mappings)
    lots = {}
    for p in snapshot.positions:
        lots.setdefault(p.symbol, []).append(p)
    total = snapshot.total_net_assets
    with localcontext(CALC):
        assets = tuple(_asset(s, lots[s.symbol], labels.get(s.symbol, {}), total) for s in snapshot.symbols)
        # A proxy must be a terminal label. Do not collapse cycles or multi-hop guesses.
        links = {x.symbol: x.proxy_group for x in assets}
        for target in links.values():
            require(target not in links or links[target] == target, "nonterminal proxy mapping")

        def coverage(attr):
            # Each symbol contributes once even if several sector labels overlap.
            return (sum((x.value for x in assets if getattr(x, attr)), ZERO)/snapshot.total_market_value
                    if snapshot.total_market_value else None)

        return Exposures(
            snapshot.as_of, snapshot.cutoff_at, snapshot.snapshot_hash, fingerprint(dumps(labels)),
            total, assets, _groups(assets, total, False), _groups(assets, total, True),
            tuple(x.symbol for x in assets if x.value is None),
            tuple(x.symbol for x in assets if x.proxy_group is None),
            tuple(x.symbol for x in assets if not x.sectors), coverage("proxy_group"), coverage("sectors"))
