"""B1 values. One reporting currency, calendar dates and exact decimal inputs."""
from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, is_dataclass
from datetime import date
from decimal import Context, Decimal, ROUND_HALF_EVEN

ZERO = Decimal(0)
CALC = Context(prec=60, rounding=ROUND_HALF_EVEN)
ASSETS = {"etf", "otc_fund", "qdii", "money_fund"}


class LedgerError(ValueError):
    """Only fixed, non-sensitive rule descriptions may be displayed by the CLI."""


def require(condition, message):
    if not condition:
        raise LedgerError(message)


def iso(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value),
            "ISO date required")
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        raise LedgerError("invalid calendar date") from None


def key(value):
    require(isinstance(value, str) and re.fullmatch(r"[\w.\-:]{1,96}", value), "invalid key")
    return value


def number(value, *, positive=False):
    require(type(value) in (str, int, Decimal), "use decimal text, not float")
    if isinstance(value, str):
        require(re.fullmatch(r"[0-9]{1,18}(?:\.[0-9]{1,12})?", value), "invalid precision")
    d = Decimal(value)
    require(d.is_finite() and d.adjusted() < 18 and d.as_tuple().exponent >= -12
            and (d > 0 if positive else d >= 0), "out of range")
    return d if d else ZERO


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate field")
    return obj


def loads(text):
    return json.loads(text, parse_float=Decimal, parse_constant=reject_constant,
                      object_pairs_hook=unique)


def reject_constant(_):
    raise ValueError("invalid decimal")


def encode(value):
    if is_dataclass(value):
        return asdict(value)
    if isinstance(value, Decimal):
        s = format(value, "f")
        return s.rstrip("0").rstrip(".") if "." in s else s
    raise TypeError("unsupported value")


def dumps(obj):
    return json.dumps(obj, default=encode, sort_keys=True, ensure_ascii=False,
                      allow_nan=False, separators=(",", ":"))


def prices_for(prices):
    require(isinstance(prices, dict), "price map required")
    return {key(s): number(v, positive=True) for s, v in prices.items() if v is not None}


@dataclass(frozen=True)
class Cash:
    available_cash: Decimal
    frozen_cash: Decimal
    in_transit_cash: Decimal
    receivable_cash: Decimal
    external_net_flow: Decimal  # cumulative, never part of the four asset balances

    @property
    def assets(self):
        return self.available_cash + self.frozen_cash + self.in_transit_cash + self.receivable_cash


@dataclass(frozen=True)
class Lot:
    lot_id: str
    account: str
    symbol: str
    asset_type: str
    share_class: str
    confirmed_date: str
    shares: Decimal
    cost_basis: Decimal  # remaining gross principal; fees expensed separately
    fee: Decimal  # original paid fee, audit only
    source_event_id: str
    locked_shares: Decimal = ZERO


@dataclass(frozen=True)
class Claim:
    event_id: str
    account: str
    symbol: str
    amount: Decimal
    status: str
    asset_type: str = ""
    share_class: str = ""


@dataclass(frozen=True)
class Allocation:
    lot_id: str
    shares: Decimal
    cost_basis: Decimal


@dataclass(frozen=True)
class Redemption:
    event_id: str
    account: str
    symbol: str
    allocations: tuple[Allocation, ...]


@dataclass(frozen=True)
class Disposal:
    event_id: str
    source_id: str
    proceeds: Decimal
    fee: Decimal
    allocations: tuple[Allocation, ...]


@dataclass(frozen=True)
class Checkpoint:
    event_id: str
    day: str
    reason: str
    prior_equity: Decimal
    verified_equity: Decimal
    sealed_historical_diff: Decimal
    unrealized_reset: Decimal


@dataclass(frozen=True)
class Snapshot:
    as_of: str
    corrected_through: str | None
    cash: Cash
    accounts: tuple[tuple[str, Decimal], ...]
    lots: tuple[Lot, ...]
    pending_subscriptions: tuple[Claim, ...]
    pending_redemptions: tuple[Redemption, ...]
    unsettled: tuple[Claim, ...]
    disposals: tuple[Disposal, ...]
    checkpoints: tuple[Checkpoint, ...]
    missing_valuation_symbols: tuple[str, ...]
    valuation_complete: bool
    market_value: Decimal | None
    net_assets: Decimal | None
    unrealized: Decimal | None
    realized: Decimal
    income: Decimal
    fees: Decimal
    applied_ids: tuple[str, ...]


@dataclass(frozen=True)
class Daily:
    day: str
    status: str
    balanced: bool
    externally_verified: bool
    opening: Decimal | None
    closing: Decimal | None
    reported_close: Decimal | None
    external_net_flow: Decimal
    realized: Decimal
    unrealized_change: Decimal | None
    income: Decimal
    fees: Decimal
    sealed_historical_diff: Decimal
    difference: Decimal | None
    rounding_diff: Decimal | None
    unexplained_diff: Decimal | None
    missing_valuation_symbols: tuple[str, ...]
    snapshot: Snapshot
