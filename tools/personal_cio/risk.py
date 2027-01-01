"""Explicit synthetic risk policy. Results are review prompts, never executable instructions."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext

from .exposure import Exposures, build_exposures, names
from .ledger import fingerprint
from .models import CALC, ZERO, dumps, key, number, require


@dataclass(frozen=True)
class Check:
    rule: str
    subject: str
    actual: Decimal | None
    comparison: str
    limit: Decimal | None
    status: str
    reason: str
    warning: Decimal | None = None


@dataclass(frozen=True)
class RiskReport:
    exposure: Exposures
    policy_version: str | None
    policy_hash: str
    reference_only: bool
    available_cash: Decimal
    reserved_cash: Decimal
    usable_cash: Decimal
    cash_shortfall: Decimal | None
    principal_loss: Decimal | None
    budget_used: Decimal | None
    loss_budget: Decimal | None
    realized_buffer: Decimal
    checks: tuple[Check, ...]
    breaches: tuple[str, ...]
    warnings: tuple[str, ...]
    unknown: tuple[str, ...]
    cooldown_review: bool
    status: str
    report_hash: str


def _policy(data):
    if not data:
        require(data is None or isinstance(data, dict), "policy object required")
        return {}
    ceilings = {"max_symbol", "max_sector", "max_proxy", "max_exploration"}
    warnings = {"warn_symbol", "warn_sector", "warn_proxy"}
    periods = {"min_holding_days", "validation_days", "required_days"}
    amounts = {"principal", "loss_budget", "realized_buffer", "minimum_cash", "reserved_cash"}
    require(isinstance(data, dict) and data.keys() <= ceilings | warnings | amounts | periods |
            {"version", "exploration_symbols", "warn_loss_budget"}, "invalid policy fields")
    clean = {"version": key(data.get("version"))}
    for field in amounts & data.keys():
        clean[field] = number(data[field], positive=field in ("principal", "loss_budget"))
    for field in (ceilings | warnings) & data.keys():
        clean[field] = number(data[field])
        require(clean[field] <= 1, "weight limit must be a ratio")
    for field in warnings & data.keys():
        cap = field.replace("warn_", "max_")
        require(cap in clean and clean[field] < clean[cap], "inconsistent warning threshold")
    if "warn_loss_budget" in data:
        clean["warn_loss_budget"] = number(data["warn_loss_budget"])
        require(clean["warn_loss_budget"] < 1, "invalid loss budget warning")
    for field in periods & data.keys():
        minimum = 1 if field == "required_days" else 0
        require(type(data[field]) is int and data[field] >= minimum,
                "calendar or validated days required")
        clean[field] = data[field]
    if "exploration_symbols" in data:
        clean["exploration_symbols"] = names(data["exploration_symbols"])
    return clean


def _check(rule, subject, value, limit, *, floor=False, warning=None, gap=None):
    sign = ">=" if floor else "<="
    if limit is None:
        status, why = "unknown", "not_configured"
    elif value is None:
        status, why = "unknown", gap or "unavailable"
    elif (value < limit if floor else value > limit):
        status, why = "breach", "below_floor" if floor else "above_limit"
    elif gap:
        status, why = "unknown", gap
    elif warning is not None and value >= warning:
        status, why = "warning", "warning_threshold"
    else:
        status, why = "ok", "within_limit"
    return Check(rule, subject, value, sign, limit, status, why, warning)


def _limits(exposure, policy):
    for label, items, missing in (
            ("symbol", exposure.assets, exposure.unknown_values),
            ("proxy", exposure.proxies, exposure.unknown_proxies),
            ("sector", exposure.sectors, exposure.unknown_sectors)):
        cap, warn = policy.get("max_"+label), policy.get("warn_"+label)
        for row in items:
            name = row.symbol if label == "symbol" else row.name
            yield _check(label, name, row.weight, cap, warning=warn,
                         gap="missing_denominator" if row.weight is None else None)
        for symbol in missing:
            if label != "symbol":
                yield _check(label, symbol, None, cap, gap="mapping_missing")
    minimum = policy.get("min_holding_days")
    for asset in exposure.assets:
        if minimum is None or asset.asset_type not in ("otc_fund", "qdii"):
            continue
        for lot in asset.lots:
            held = (date.fromisoformat(exposure.day)-date.fromisoformat(lot.confirmed_date)).days
            yield Check("holding_days", lot.lot_id, Decimal(held), ">=", Decimal(minimum),
                        "advisory" if held < minimum else "ok", "check_terms_before_redemption")

    required, elapsed = policy.get("required_days"), policy.get("validation_days")
    cap = policy.get("max_exploration")
    if required is None or elapsed is None or "exploration_symbols" not in policy:
        yield _check("exploration", "portfolio", None, cap, gap="stage_or_members_missing")
    elif elapsed >= required:
        yield Check("exploration", "portfolio", Decimal(elapsed), ">=", Decimal(required),
                    "not_applicable", "validation_window_complete")
    else:
        subset = [a for a in exposure.assets if a.symbol in policy["exploration_symbols"]]
        weight = (sum((a.value for a in subset), ZERO)/exposure.denominator
                  if exposure.denominator else None)
        yield _check("exploration", "portfolio", weight, cap, gap="missing_denominator" if weight is None else None)


def evaluate_risk(snapshot, *, policy=None, mappings=()):
    """Capital and realized buffer are explicit inputs, not estimates from a partial journal."""
    p = _policy(policy)
    exposure = build_exposures(snapshot, mappings)
    with localcontext(CALC):
        reserve, floor = p.get("reserved_cash", ZERO), p.get("minimum_cash")
        usable = snapshot.cash.available_cash - reserve
        gap = None if floor is None else max(ZERO, floor - usable)
        checks = [_check("cash", "portfolio", usable, floor, floor=True)]
        principal, limit = p.get("principal"), p.get("loss_budget")
        buffer = p.get("realized_buffer", ZERO)
        total = exposure.denominator
        principal_loss = used = None
        if total is not None and principal is not None:
            principal_loss = max(ZERO, principal-total)
            if limit is not None:
                # Buffer is already part of equity. Include it on both sides of the budget.
                used = max(ZERO, principal+buffer-total)/(limit+buffer)
        checks.append(_check("loss_budget", "portfolio", used, Decimal(1) if limit else None,
                             warning=p.get("warn_loss_budget"),
                             gap="principal_or_equity_missing" if used is None else None))
        checks.extend(_limits(exposure, p))

        def matching(state):
            return tuple(f"{x.rule}/{x.subject}" for x in checks if x.status == state)

        breaches, warnings, unknown = matching("breach"), matching("warning"), matching("unknown")
        if not snapshot.valuation_complete:
            unknown += ("valuation/"+snapshot.valuation_status,)
        status = "breach" if breaches else "unknown" if unknown else "warning" if warnings else "ok"
        data = dict(
            exposure=exposure, policy_version=p.get("version"), policy_hash=fingerprint(dumps(p)),
            reference_only=snapshot.valuation_status != "complete_official",
            available_cash=snapshot.cash.available_cash, reserved_cash=reserve, usable_cash=usable,
            cash_shortfall=gap, principal_loss=principal_loss, budget_used=used,
            loss_budget=limit, realized_buffer=buffer,
            checks=tuple(checks), breaches=breaches, warnings=warnings, unknown=unknown,
            cooldown_review=bool(breaches), status=status)
        return RiskReport(**data, report_hash=fingerprint(dumps(data)))
