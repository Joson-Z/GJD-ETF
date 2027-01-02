"""Offline B3 attribution. A display bridge never upgrades B1 accounting evidence."""
from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal, localcontext

from .book import Book
from .ledger import Ledger, fingerprint
from .models import CALC, ZERO, dumps, require
from .reconcile import reconcile
from .valuation import (CapturedValuation, ValuationRevision, diff_valuations, journal_view,
                        statement_only_revisions, verified_prices, visible_journal)


@dataclass(frozen=True)
class Contribution:
    symbol: str
    layer: str
    opening_tag: str | None
    closing_tag: str | None
    gross_realized: Decimal
    unrealized_change: Decimal | None
    distributions: Decimal
    fees: Decimal
    anchor_reset: Decimal
    bridge_pnl: Decimal | None
    daily_pnl: Decimal | None
    event_ids: tuple[str, ...]
    nav_from: str | None = None
    nav_to: str | None = None
    currency: str | None = None
    lag_days: int | None = None


@dataclass(frozen=True)
class Attribution:
    start: str
    end: str
    start_cutoff: str
    end_cutoff: str
    opening_hash: str
    closing_hash: str
    config_hash: str
    accounting_status: str
    externally_verified: bool
    opening_verified: bool
    journal_captured: bool
    reference_only: bool
    opening: Decimal | None
    closing: Decimal | None
    external_net_flow: Decimal
    sealed_difference: Decimal
    investment_pnl: Decimal | None
    cash_interest: Decimal
    confirmed: Decimal
    estimated: Decimal
    lagged_bridge: Decimal
    contributions: tuple[Contribution, ...]
    top_three: tuple[str, ...]
    coverage: Decimal | None
    remaining_pnl: Decimal
    unallocated: Decimal | None
    unknown_symbols: tuple[str, ...]
    revisions: tuple[ValuationRevision, ...]
    revision_from_hash: str | None
    period_return: Decimal | None
    blocked_by: tuple[str, ...]
    pre_close_opening: tuple[str, ...]
    report_hash: str


@dataclass(frozen=True)
class CurvePoint:
    day: str
    snapshot_hash: str
    index: Decimal | None
    high: Decimal | None
    drawdown: Decimal | None
    worst_drawdown: Decimal | None
    reference_only: bool
    blocked_by: tuple[str, ...]


@dataclass
class _Change:
    gross: Decimal = ZERO
    income: Decimal = ZERO
    fees: Decimal = ZERO
    reset: Decimal = ZERO
    ids: tuple = ()


def _anchor_marks(book, prices):
    marks = {}
    for lot in book.lots.values():
        pnl = lot.shares * prices[lot.symbol] - lot.cost_basis
        marks[lot.symbol] = marks.get(lot.symbol, ZERO) + pnl
    return marks


def _post_interval(rows, start):
    """Follow actual B1 allocations, including disposed lots and reference-only events."""
    book = Book()
    changes, flow_days = {}, set()
    interest = ZERO
    for row in rows:
        if row["day"] <= start:
            book.post(row)
            continue
        kind, ref = row["kind"], row.get("ref")
        if kind in ("deposit", "withdraw"):
            flow_days.add(row["day"])
        if kind == "checkpoint":
            before = _anchor_marks(book, row["prices"])
            book.post(row)
            after = _anchor_marks(book, row["prices"])
            for symbol in before.keys() | after.keys():
                change = changes.setdefault(symbol, _Change())
                change.reset += after.get(symbol, ZERO) - before.get(symbol, ZERO)
                change.ids += (row["event_id"],)
            continue
        symbol = row.get("symbol")
        if kind == "confirm":
            symbol = book.subs[ref].symbol
        elif kind == "redeem_confirm":
            symbol = book.redemptions[ref].symbol
        elif kind == "reinvest":
            symbol = book.claims[ref].symbol
        realized, income, fees = book.realized, book.income, book.fees
        book.post(row)
        if kind == "money_market_yield":
            interest += book.income - income
        elif symbol and kind not in ("subscribe", "redeem_apply"):
            change = changes.setdefault(symbol, _Change())
            change.gross += book.realized - realized
            change.income += book.income - income
            change.fees += book.fees - fees
            change.ids += (row["event_id"],)
            if kind == "switch":
                changes.setdefault(row["to_symbol"], _Change()).ids += (row["event_id"],)
    return changes, interest, flow_days


def _contribution(symbol, a, b, change, *, comparable):
    first, last = a.get(symbol), b.get(symbol)
    start_tag = first.valuation_tag if first else None
    end_tag = last.valuation_tag if last else None
    marks = [p for p in (first, last) if p]
    layer = "confirmed"
    if not comparable or any(p.status != "OK" for p in marks):
        layer = "unknown"
    elif "LAGGED_QDII" in (start_tag, end_tag):
        if first and last:
            if last.nav_day < first.nav_day or last.currency != first.currency:
                layer = "unknown"
            elif first.nav_day == last.nav_day:
                layer = "lagged_unchanged" if first.unit_price == last.unit_price else "lagged_revision"
            else:
                layer = "lagged_interval"
        else:
            layer = "lagged_entry_exit"
    elif "PROXY_EST" in (start_tag, end_tag):
        layer = "estimated"
    floating = pnl = None
    if layer != "unknown":
        # Absent at one endpoint means a newly opened or fully disposed position.
        floating = ((last.unrealized_pnl if last else ZERO)
                    - (first.unrealized_pnl if first else ZERO) - change.reset)
        pnl = change.gross + floating + change.income - change.fees
    mark = last or first
    return Contribution(
        symbol, layer, start_tag, end_tag, change.gross, floating, change.income, change.fees,
        change.reset, pnl, pnl if layer in ("confirmed", "estimated") else None, change.ids,
        first.nav_day if first else None, last.nav_day if last else None,
        mark.currency if mark else None, mark.lag_days if mark else None)


def _aggregate(snapshot):
    # Position contains per-lot NAV provenance. Use one mark and sum only the P&L.
    grouped = {}
    for p in snapshot.positions:
        if p.symbol in grouped and p.status == "OK":
            p = replace(p, unrealized_pnl=grouped[p.symbol].unrealized_pnl + p.unrealized_pnl)
        grouped[p.symbol] = p
    return grouped


def _policy(snap):
    return snap.max_qdii_lag_days, snap.max_nav_gap_days, snap.return_tolerance


def attribute(ledger, previous, current, *, flows_at_close=False, earlier_mark=None):
    """Amounts over (previous, current]. Explicit close-only external flows permit a return."""
    require(isinstance(ledger, Ledger) and ledger.readonly, "read-only B1 ledger required")
    require(type(flows_at_close) is bool, "flow timing must be explicit")
    events = ledger.history()
    with localcontext(CALC):
        return _attribute(events, previous, current, flows_at_close, earlier_mark)


def _attribute(events, previous, current, flows_at_close, earlier_mark):
    opening_prices, closing_prices = verified_prices(previous), verified_prices(current)
    start, end = previous.as_of, current.as_of
    require(start < end and previous.cutoff_at <= current.cutoff_at, "unordered attribution endpoints")
    require(_policy(previous) == _policy(current), "incompatible valuation policies")
    config_hash = fingerprint(dumps(("B3.1", _policy(current), flows_at_close)))
    endpoints = [previous, current] if earlier_mark is None else [previous, earlier_mark, current]
    captured = all(isinstance(v, CapturedValuation) for v in endpoints)
    if captured:
        for a, b in zip(endpoints, endpoints[1:]):
            require(a.cutoff_at < b.cutoff_at and a.journal_receipt.event_count <= b.journal_receipt.event_count,
                    "unordered journal captures")
    revisions = ()
    if earlier_mark is not None:
        require(_policy(current) == _policy(earlier_mark), "revision policy mismatch")
        if captured and earlier_mark.ledger_hash != current.ledger_hash:
            revisions = statement_only_revisions(earlier_mark, current, events)
        else:
            revisions = diff_valuations(earlier_mark, current)
    events = visible_journal(events, current)
    if earlier_mark is not None:
        visible_journal(events, earlier_mark)
    horizon = current.corrected_through
    prior_rows, prior_hash = journal_view(visible_journal(events, previous), start, previous.corrected_through)
    rows, current_hash = journal_view(events, end, horizon)
    require(prior_hash == previous.ledger_hash and current_hash == current.ledger_hash,
            "journal version mismatch")
    # Replaying a late correction into the opening lots is a restatement, not a gain.
    consistent = journal_view(events, start, horizon or end)[1] == previous.ledger_hash
    bridge = reconcile(events, end, closing_prices, opening_prices,
                       previous_day=start, corrected_through=horizon)
    changes, interest, flow_days = _post_interval(rows, start)
    a, b = _aggregate(previous), _aggregate(current)
    entries = tuple(_contribution(s, a, b, changes.get(s, _Change()), comparable=consistent)
                    for s in sorted(a.keys() | b.keys() | changes.keys()))
    missing = tuple(e.symbol for e in entries if e.layer == "unknown")
    flow = current.cash.external_net_flow - previous.cash.external_net_flow
    opening, closing = previous.total_net_assets, current.total_net_assets
    blockers = []
    if not consistent:
        blockers.append("restated_opening")
    if missing or opening is None or closing is None:
        blockers.append("unverified_marks")
    pnl = residual = None
    if not blockers:
        pnl = closing - opening - flow - bridge.sealed_historical_diff
        residual = pnl - interest - sum((e.bridge_pnl for e in entries), ZERO)
        if residual:
            blockers.append("unallocated")
    prior_reported = [r["equity"] for r in prior_rows
                      if r["day"] == start and r["kind"] in ("statement", "checkpoint")]
    opening_verified = bool(consistent and prior_reported and previous.valuation_status == "complete_official"
                            and all(abs(v - opening) <= Decimal("0.02") for v in prior_reported))
    status = bridge.status if consistent else "incomplete"
    if status == "unexplained_diff" or (
            prior_reported and previous.valuation_status == "complete_official"
            and abs(prior_reported[-1] - opening) > Decimal("0.02")):
        blockers.append("statement_mismatch")
        if status != "incomplete":
            status = "unexplained_diff"
    if any(r["kind"] == "checkpoint" and r["day"] > start for r in rows):
        blockers.append("checkpoint_rebase")
    if opening is not None and opening <= ZERO:
        blockers.append("nonpositive_opening")
    if flow_days and (not flows_at_close or flow_days != {end}):
        blockers.append("unknown_flow_timing")
    if pnl is not None and opening + pnl <= ZERO:
        blockers.append("depleted_base")

    ranked = sorted((e for e in entries if e.daily_pnl), key=lambda e: (-abs(e.daily_pnl), e.symbol))
    gross = sum((abs(e.daily_pnl) for e in ranked), ZERO)
    top = sum((abs(e.daily_pnl) for e in ranked[:3]), ZERO)
    reference = any(x.valuation_status != "complete_official" for x in (previous, current))
    payload = dict(
        start=start, end=end, start_cutoff=previous.cutoff_at, end_cutoff=current.cutoff_at,
        opening_hash=previous.snapshot_hash, closing_hash=current.snapshot_hash, config_hash=config_hash,
        accounting_status=status, externally_verified=status in ("verified", "rounding_diff"),
        opening_verified=opening_verified, journal_captured=captured,
        reference_only=reference, opening=opening, closing=closing, external_net_flow=flow,
        sealed_difference=bridge.sealed_historical_diff, investment_pnl=pnl, cash_interest=interest,
        confirmed=sum((e.daily_pnl for e in entries if e.layer == "confirmed"), ZERO),
        estimated=sum((e.daily_pnl for e in entries if e.layer == "estimated"), ZERO),
        lagged_bridge=sum((e.bridge_pnl for e in entries if e.layer.startswith("lagged_")), ZERO),
        contributions=entries, top_three=tuple(e.symbol for e in ranked[:3]),
        coverage=top/gross if gross else None, remaining_pnl=sum((e.daily_pnl for e in ranked[3:]), ZERO),
        unallocated=residual, unknown_symbols=missing, revisions=revisions,
        revision_from_hash=earlier_mark.snapshot_hash if earlier_mark else None,
        period_return=None if blockers else pnl/opening, blocked_by=tuple(blockers),
        pre_close_opening=tuple(sorted({p.symbol for p in previous.positions
                                        if p.quote_time and p.quote_time[11:16] < "15:00"})))
    return Attribution(**payload, report_hash=fingerprint(dumps(payload)))


def return_curve(ledger, snapshots, *, flows_at_close=False):
    """Use one journal read. A break stays visible until the caller starts a new series."""
    require(isinstance(ledger, Ledger) and ledger.readonly, "read-only B1 ledger required")
    require(type(flows_at_close) is bool, "flow timing must be explicit")
    series = tuple(snapshots)
    require(len(series) >= 2, "two snapshots required")
    events = ledger.history()
    first = series[0]
    reference = first.valuation_status != "complete_official"
    blocked = () if first.total_net_assets and first.total_net_assets > ZERO else ("invalid_base",)
    index = high = None if blocked else Decimal(1)
    worst = None if blocked else ZERO
    result = [CurvePoint(first.as_of, first.snapshot_hash, index, high, worst, worst, reference, blocked)]
    with localcontext(CALC):
        for previous, current in zip(series, series[1:]):
            item = _attribute(events, previous, current, flows_at_close, None)
            reference |= item.reference_only
            blocked = blocked or item.blocked_by
            if blocked:
                result.append(CurvePoint(item.end, item.closing_hash, None, None, None, None,
                                         reference, blocked))
                continue
            index *= 1 + item.period_return
            high = max(index, high)
            drawdown = index/high - 1
            worst = min(worst, drawdown)
            result.append(CurvePoint(item.end, item.closing_hash, index, high, drawdown, worst,
                                     reference, ()))
    return tuple(result)
