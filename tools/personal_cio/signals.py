"""B4 public observations and explicit plans, without any network or live account access."""
from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path
import re

from .events import local_path
from .ledger import fingerprint
from .market_feed import instant
from .models import dumps, iso, key, loads, require

SOURCES = {"five_strategies", "market_radar", "fund_review", "price_alerts", "registered_plans"}
STAGES = {"quote", "near", "triggered", "paper_settled", "actual_filled"}
DIRECTIONS = {"exit", "reduce", "add", "watch", "risk"}
REQUIRED = {"signal_id", "source", "symbol", "direction", "stage", "signal_day",
            "observed_at", "expires_at", "summary"}
OPTIONAL = {"strategy_group", "condition", "plan_version", "next_check"}
TERMINAL = {"paper_settled", "actual_filled"}


@dataclass(frozen=True)
class Signal:
    signal_id: str
    source: str
    symbol: str
    direction: str
    stage: str
    signal_day: str
    observed_at: str
    expires_at: str
    summary: str
    strategy_group: str | None
    condition: str | None
    plan_version: str | None
    next_check: str | None
    state_hash: str
    row_hash: str


@dataclass(frozen=True)
class Item:
    signal_ids: tuple[str, ...]
    symbols: tuple[str, ...]
    members: tuple[Signal, ...]
    direction: str
    stage: str
    group: str | None
    expires_at: str
    review: bool


@dataclass(frozen=True)
class SignalMatch:
    items: tuple[Item, ...]
    open_items: tuple[Item, ...]
    new_events: tuple[Item, ...]
    expired_signals: tuple[Signal, ...]
    closed_signals: tuple[Signal, ...]
    filtered_count: int
    unregistered: tuple[str, ...]
    exit_symbols: tuple[str, ...]
    transitions: tuple[tuple[str, str, str], ...]


def _rows(source):
    if isinstance(source, (str, Path)):
        path = local_path(source)
        require(path.suffix.lower() in (".json", ".jsonl"), "expected offline signal file")
        with path.open(encoding="utf-8-sig") as stream:
            if path.suffix.lower() == ".jsonl":
                for line in stream:
                    if line.strip():
                        yield loads(line)
                return
            source = loads(stream.read())
    if isinstance(source, dict):
        source = source["signals"] if set(source) == {"signals"} else [source]
    require(isinstance(source, (tuple, list)), "signal list required")
    yield from source


def _text(value):
    require(isinstance(value, str) and 0 < len(value.strip()) <= 256, "invalid signal text")
    return " ".join(value.split())


def _parse(row, cutoff):
    require(isinstance(row, dict), "signal object required")
    seen = instant(row.get("observed_at"))
    if seen > cutoff:
        return None
    day = iso(row.get("signal_day"))
    if day > cutoff[:10]:
        return None
    require(REQUIRED <= row.keys() <= REQUIRED | OPTIONAL, "invalid signal fields")
    origin, stage = key(row["source"]), key(row["stage"])
    direction, symbol = key(row["direction"]), key(row["symbol"])
    require(origin in SOURCES and stage in STAGES and direction in DIRECTIONS, "unknown signal type")
    require(stage != "actual_filled" or origin == "registered_plans", "local confirmation required")
    require(stage != "paper_settled" or origin == "five_strategies", "paper stage requires simulation")
    expires = instant(row["expires_at"])
    require(day <= seen[:10] and seen <= expires, "invalid signal validity window")
    extra = {}
    for name in OPTIONAL:
        value = row.get(name)
        if value is not None:
            if name == "next_check":
                value = instant(value)
                require(seen <= value <= expires, "invalid next check")
            else:
                value = _text(value) if name == "condition" else key(value)
        extra[name] = value
    # Refresh timestamps and wording do not create repeat notifications.
    state = (origin, symbol, direction, stage, extra["strategy_group"],
             extra["plan_version"], extra["condition"])
    summary = _text(row["summary"])
    return Signal(key(row["signal_id"]), origin, symbol, direction, stage, day, seen, expires, summary,
                  **extra, state_hash=fingerprint(dumps(state)),
                  row_hash=fingerprint(dumps((state, day, seen, expires, summary, extra["next_check"]))))


def _safe(signal, include_amounts):
    # Free-form text is untrusted. Public signals and settlement evidence are always templated.
    def safe(value):
        if not value or signal.source != "registered_plans" or signal.stage in TERMINAL:
            return None
        if re.search(r"(?i)://|www\.|成交|免|费|[🟢🟡🔴⚪]", value):
            return None
        if not include_amounts and re.search(r"[\d零〇一二两三四五六七八九十百千万亿圆元￥¥$]", value):
            return None
        return value
    fallback = "按登记记录核对" if signal.source == "registered_plans" else "只读信号"
    return replace(signal, summary=safe(signal.summary) or fallback,
                   condition=safe(signal.condition))


def _groups(signals, proxies):
    groups = {}
    for s in signals:
        if s.source == "five_strategies" and s.strategy_group:
            ident = ("trend", s.strategy_group, proxies.get(s.symbol) or s.symbol,
                     s.direction, s.stage, s.signal_day)
        else:
            ident = ("single", s.signal_id)
        groups.setdefault(ident, []).append(s)
    result = []
    for ident, rows in groups.items():
        first = rows[0]
        review = first.stage == "triggered" and first.source in (
            "registered_plans", "fund_review", "price_alerts")
        result.append(Item(tuple(x.signal_id for x in rows), tuple(sorted({x.symbol for x in rows})),
                           tuple(rows), first.direction, first.stage,
                           ident[2] if ident[0] == "trend" else None, min(x.expires_at for x in rows),
                           review))
    return tuple(sorted(result, key=lambda i: (not i.review, i.stage != "near", i.signal_ids)))


def _prior(items, cutoff):
    result = {}
    for group in items:
        require(isinstance(group, Item), "previous signal group required")
        for s in group.members:
            require(isinstance(s, Signal) and s.observed_at <= cutoff, "invalid previous signal")
            require(instant(s.observed_at) == s.observed_at and instant(s.expires_at) == s.expires_at
                    and s.observed_at <= s.expires_at and iso(s.signal_day) <= s.observed_at[:10]
                    and s.source in SOURCES and s.stage in STAGES and s.direction in DIRECTIONS,
                    "invalid previous signal evidence")
            require((s.stage != "actual_filled" or s.source == "registered_plans")
                    and (s.stage != "paper_settled" or s.source == "five_strategies"),
                    "invalid previous settlement evidence")
            require(result.setdefault(s.signal_id, s) == s, "conflicting previous signals")
    return result


def match_signals(snapshot, risk, signals=(), *, registered_plans=(), prior_open_items=(),
                  prior_expired=(), prior_closed=(), cutoff_at=None, include_amounts=False):
    """Select the last visible version per immutable source/symbol/id; carry unresolved versions."""
    cutoff = instant(snapshot.cutoff_at if cutoff_at is None else cutoff_at)
    require(cutoff >= snapshot.cutoff_at and risk.exposure.snapshot_hash == snapshot.snapshot_hash,
            "signal snapshot mismatch")
    require(type(include_amounts) is bool, "explicit presentation mode required")
    require(all(isinstance(s, Signal) and s.stage in TERMINAL for s in prior_closed),
            "invalid closed evidence")
    previous = _prior((*prior_open_items, *_groups((*prior_expired, *prior_closed), {})), cutoff)
    closed = {k: _safe(v, include_amounts) for k, v in previous.items() if v.stage in TERMINAL}
    terminal_ids = set(closed)
    current = {k: v for k, v in previous.items() if v.stage not in TERMINAL}
    versions = {(s.signal_id, s.observed_at): s.row_hash for s in previous.values()}
    identities = {k: (s.source, s.symbol) for k, s in previous.items()}
    for source, plans_only in ((signals, False), (registered_plans, True)):
        for row in _rows(source):
            s = _parse(row, cutoff)
            if s is None:
                continue
            require(not plans_only or s.source == "registered_plans", "expected registered plan")
            uid = s.signal_id
            identity = (s.source, s.symbol)
            require(identities.setdefault(uid, identity) == identity, "signal identity changed")
            require(versions.setdefault((uid, s.observed_at), s.row_hash) == s.row_hash,
                    "conflicting signal versions")
            if s.stage in TERMINAL:
                terminal_ids.add(uid)
            if uid in closed:
                require(s.observed_at <= closed[uid].observed_at or s.stage == closed[uid].stage,
                        "a resolved plan requires a new id")
                if s.observed_at > closed[uid].observed_at:
                    closed[uid] = _safe(s, include_amounts)
                continue
            if uid in previous and previous[uid].observed_at > s.observed_at:
                continue
            if uid not in current or current[uid].observed_at <= s.observed_at:
                current[uid] = s

    held = {p.symbol for p in snapshot.positions}
    planned = {s.symbol for s in current.values() if s.source == "registered_plans"
               and s.stage not in TERMINAL and s.expires_at >= cutoff}
    proxies = {x.symbol: x.proxy_group for x in risk.exposure.assets}
    active, expired, transitions, exits = [], [], [], set()
    filtered = 0
    for uid, signal in sorted(current.items()):
        s = _safe(signal, include_amounts)
        require(uid not in terminal_ids or s.stage in TERMINAL, "a resolved plan requires a new id")
        if s.symbol not in held | planned and s.source != "registered_plans":
            filtered += 1
            continue
        if s.stage in TERMINAL:
            closed[uid] = s
            if s.expires_at < cutoff:
                continue
        elif s.expires_at < cutoff:
            expired.append(s)
            continue
        active.append(s)
        old = previous.get(uid)
        if (old is None and s.stage != "quote") or (old and old.state_hash != s.state_hash):
            transitions.append((uid, old.stage if old else "none", s.stage))
        if s.direction in ("exit", "reduce") and s.stage not in TERMINAL and (
                s.source == "registered_plans" or
                (s.stage == "triggered" and s.source in ("fund_review", "price_alerts"))):
            exits.add(s.symbol)
    items = _groups(active, proxies)
    changed = {t[0] for t in transitions}
    registered = planned | {s.symbol for s in expired if s.source == "registered_plans"}
    return SignalMatch(items, tuple(i for i in items if i.stage not in TERMINAL),
                       tuple(i for i in items if changed.intersection(i.signal_ids)),
                       tuple(expired), tuple(closed[k] for k in sorted(closed)), filtered, tuple(sorted(held-registered)),
                       tuple(sorted(exits & held)), tuple(transitions))
