"""Closed event vocabulary shared by JSONL, CSV and replay."""
import csv
from pathlib import Path

from .models import ASSETS, iso, key, loads, number, prices_for, require

# Required and optional fields. Principal / gross proceeds do not include fees.
SCHEMA = {
    "open_account": ("account", ""),
    "deposit": ("account amount", ""),
    "withdraw": ("account amount", ""),
    "transfer": ("account amount to_account", ""),
    "money_market_yield": ("account amount", ""),
    "buy": ("account symbol asset_type shares amount", "fee share_class"),
    "sell": ("account symbol shares amount", "lot_id fee"),
    "subscribe": ("account symbol asset_type amount", "share_class"),
    "confirm": ("ref shares amount", "fee"),
    "dividend": ("account symbol amount", "record_date"),
    "dividend_pay": ("ref", ""),
    "reinvest": ("ref shares", "fee"),
    "redeem_apply": ("account symbol shares", "lot_id"),
    "redeem_confirm": ("ref amount", "fee"),
    "redeem_settle": ("ref", ""),
    "switch": ("account symbol shares amount to_symbol to_asset_type to_shares", "lot_id fee to_share_class"),
    "split": ("symbol ratio", ""),
    "cancel": ("ref", ""),
    "amend": ("ref changes", ""),
    "statement": ("equity", ""),
    "checkpoint": ("balances prices equity reason", "positions"),
}
BASE = {"event_id", "day", "kind"}
MUTABLE = {"fee", "amount", "shares", "ratio", "to_shares"}


def local_path(value):
    """Only local files. The project's data tree is closed except for scratch work."""
    path = Path(value)
    require(not path.as_posix().startswith("//"), "network paths disabled")
    path = path.resolve()
    require(not path.as_posix().startswith("//"), "network paths disabled")
    data = Path(__file__).resolve().parents[2] / "data"
    require(not path.is_relative_to(data) or path.is_relative_to(data / "_scratch" / "personal-cio-b1"),
            "restricted data path")
    return path


def position(row, day):
    require(isinstance(row, dict) and set(row) == {
        "lot_id", "account", "symbol", "asset_type", "share_class", "confirmed_date",
        "shares", "cost_basis", "fee"}, "full position required")
    require(iso(row["confirmed_date"]) <= day and key(row["asset_type"]) in ASSETS,
            "bad position metadata")
    return {k: number(v, positive=k == "shares") if k in ("shares", "cost_basis", "fee")
            else key(v) for k, v in row.items()}


def normalize(row):
    require(isinstance(row, dict) and BASE <= row.keys(), "missing event fields")
    e = dict(row)
    kind = key(e["kind"])
    require(kind in SCHEMA, "unknown kind")
    required, optional = (set(s.split()) for s in SCHEMA[kind])
    require(required <= e.keys() <= required | optional | BASE | {"recorded_on"},
            "wrong fields for " + kind)
    iso(e["day"])
    require(iso(e.setdefault("recorded_on", e["day"])) >= e["day"], "premature posting")
    if "fee" in optional:
        e.setdefault("fee", "0")
    for name in ("share_class", "to_share_class"):
        if name in optional:
            e.setdefault(name, "default")
    for field, value in e.items():
        if field in MUTABLE | {"equity"}:
            e[field] = number(value, positive=field not in {"fee", "equity"})
        elif field == "record_date":
            require(iso(value) <= e["day"], "future record date")
        elif field == "changes":
            require(isinstance(value, dict) and value and value.keys() <= MUTABLE | {"equity"},
                    "bad amendment")
            e[field] = {k: number(v, positive=k not in {"fee", "equity"}) for k, v in value.items()}
        elif field == "balances":
            require(isinstance(value, dict) and value, "missing balances")
            e[field] = {key(k): number(v) for k, v in value.items()}
        elif field == "prices":
            e[field] = prices_for(value)
        elif field == "positions":
            require(isinstance(value, list), "positions must be a list")
            e[field] = [position(p, e["day"]) for p in value]
        elif field == "reason":
            require(isinstance(value, str) and value.strip() and len(value) <= 256, "reason required")
        elif field in ("asset_type", "to_asset_type"):
            require(key(value) in ASSETS, "invalid asset type")
        elif field not in ("day", "recorded_on"):
            key(value)
    if kind in {"checkpoint", "cancel", "amend"}:
        require(e["day"] == e["recorded_on"], "audit events require actual recording day")
    return e


def read_rows(path):
    path = local_path(path)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        if path.suffix.lower() == ".jsonl":
            for line in stream:
                if line.strip():
                    yield loads(line)
        else:
            require(path.suffix.lower() == ".csv", "expected JSONL or CSV")
            rows = csv.DictReader(stream, strict=True)
            fields = rows.fieldnames or []
            require(BASE <= set(fields) and len(fields) == len(set(fields)), "bad CSV header")
            for row in rows:
                require(None not in row and None not in row.values(), "ragged CSV")
                yield {k: loads(v) if k in {"balances", "prices", "changes", "positions"} else v
                       for k, v in row.items() if v != ""}
