"""Synthetic scenario shocks applied once to each position, independent of cash availability."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import Decimal, localcontext

from .exposure import names
from .ledger import fingerprint
from .market_feed import signed
from .models import CALC, ZERO, dumps, key, require
from .risk import RiskReport


@dataclass(frozen=True)
class Impact:
    symbol: str
    original: Decimal | None
    price_return: Decimal | None
    fx_return: Decimal | None
    change: Decimal | None
    stressed: Decimal | None
    unavailable_to_sell: bool
    unlocked_exchange_value: Decimal | None
    issues: tuple[str, ...]


@dataclass(frozen=True)
class ScenarioResult:
    name: str
    as_of: str
    cutoff_at: str
    snapshot_hash: str
    risk_hash: str
    scenario_hash: str
    assumptions: tuple[tuple[str, tuple], ...]
    reference_only: bool
    complete: bool
    impacts: tuple[Impact, ...]
    unknown_symbols: tuple[str, ...]
    unmatched_shocks: tuple[str, ...]
    known_change: Decimal
    total_loss: Decimal | None
    stressed_net_assets: Decimal | None
    scenario_return: Decimal | None
    usable_cash: Decimal
    cash_shortfall: Decimal | None
    breaches: tuple[str, ...]
    unknown_rules: tuple[str, ...]
    report_hash: str


def _rates(data):
    require(isinstance(data, dict), "shock map required")
    rates = {key(name): signed(value) for name, value in data.items()}
    require(all(value >= -1 for value in rates.values()), "shock below total loss")
    return rates


def _impact(asset, rates, blocked, matched):
    issues, price = [], []
    if asset.value is None:
        issues.append("unverified_value")
    if rates["proxy"] and asset.proxy_group is None:
        issues.append("unknown_proxy")
    if rates["sector"] and not asset.sectors:
        issues.append("unknown_sector")
    for layer, labels in (("asset", (asset.symbol,)), ("proxy", (asset.proxy_group,)),
                          ("sector", asset.sectors)):
        for name in labels:
            if name in rates[layer]:
                price.append(rates[layer][name])
                matched.add((layer, name))
    if len(set(price)) > 1:
        issues.append("conflicting_shocks")
    shock = None if issues else next(iter(price), ZERO)
    fx = ZERO
    if rates["fx"]:
        if "unknown_fx" in asset.issues:
            issues.append("unknown_fx")
            fx = None
        elif asset.fx_currency in rates["fx"]:
            matched.add(("fx", asset.fx_currency))
            fx = rates["fx"][asset.fx_currency] * asset.fx_weight
    change = stressed = liquid = None
    if not issues:
        # Input market value is already CNY. FX here is only the scenario increment.
        stressed = asset.value * (1 + shock) * (1 + fx)
        change = stressed - asset.value
    if blocked or asset.asset_type not in ("etf", "money_fund"):
        liquid = ZERO
    elif stressed is not None:
        shares = sum((x.shares for x in asset.lots), ZERO)
        locked = sum((x.locked_shares for x in asset.lots), ZERO)
        liquid = stressed * (shares - locked) / shares
    return Impact(asset.symbol, asset.value, shock, fx, change, stressed, blocked, liquid, tuple(issues))


def stress_test(report, scenario):
    """An uncovered position or unused shock suppresses the portfolio result, never cash alerts."""
    require(isinstance(report, RiskReport), "risk report required")
    payload = asdict(report)
    digest = payload.pop("report_hash")
    require(digest == fingerprint(dumps(payload)), "risk report integrity failure")
    layers = ("asset", "proxy", "sector", "fx")
    require(isinstance(scenario, dict) and scenario.keys() <= {"name", "untradable", *layers},
            "invalid scenario fields")
    label = key(scenario.get("name"))
    blocked = names(scenario.get("untradable", ()))
    exposure = report.exposure
    require(set(blocked) <= {x.symbol for x in exposure.assets}, "unheld trading restriction")
    with localcontext(CALC):
        rates = {name: _rates(scenario.get(name, {})) for name in layers}
        require(blocked or any(rates.values()), "empty stress scenario")
        assumptions = tuple((k, tuple(sorted(v.items()))) for k, v in rates.items()) + (
            ("untradable", blocked),)
        matched = set()
        impacts = tuple(_impact(x, rates, x.symbol in blocked, matched) for x in exposure.assets)
        unused = tuple(sorted(f"{layer}/{key}" for layer in layers for key in rates[layer]
                              if (layer, key) not in matched))
        unknown = tuple(x.symbol for x in impacts if x.issues)
        value = exposure.denominator
        complete = value is not None and not (unknown or unused)
        change = sum((x.change for x in impacts if x.change is not None), ZERO)
        data = dict(
            name=label, as_of=exposure.day, cutoff_at=exposure.cutoff_at,
            snapshot_hash=exposure.snapshot_hash, risk_hash=digest,
            scenario_hash=fingerprint(dumps((label, assumptions))), assumptions=assumptions,
            reference_only=report.reference_only, complete=complete, impacts=impacts,
            unknown_symbols=unknown, unmatched_shocks=unused, known_change=change,
            total_loss=-change if complete else None,
            stressed_net_assets=value+change if complete else None,
            scenario_return=change/value if complete and value else None,
            usable_cash=report.usable_cash, cash_shortfall=report.cash_shortfall,
            breaches=report.breaches, unknown_rules=report.unknown)
        return ScenarioResult(**data, report_hash=fingerprint(dumps(data)))
