"""B2 read-only, point-in-time valuation of a fixed B1 journal version."""
from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import date
from decimal import Decimal, localcontext

from .ledger import Ledger, fingerprint
from .market_feed import DEFAULT_MAX_NAV_GAP_DAYS, MarketFeed, Observation, instant
from .models import CALC, ZERO, Cash, Claim, Lot, Redemption, dumps, iso, number, require
from .reconcile import project, reconcile, replay

VERIFIED = ("LIVE_QUOTE", "OFFICIAL_NAV")


@dataclass(frozen=True)
class JournalReceipt:
    """Commit to a journal prefix at capture. The caller supplies the trusted clock."""
    cutoff_at: str
    event_count: int
    prefix_hash: str


def _receipt(events, cutoff):
    require(not events or events[-1]["recorded_on"] <= cutoff[:10], "future journal event at capture")
    return JournalReceipt(cutoff, len(events), fingerprint(dumps(("B1-prefix-v1", cutoff, events))))


def capture_journal(ledger, cutoff_at):
    """Capture the entire visible append-only journal, never a caller-selected row count."""
    require(isinstance(ledger, Ledger) and ledger.readonly, "read-only B1 ledger required")
    return _receipt(ledger.history(), instant(cutoff_at))


def _visible(events, receipt, cutoff):
    if receipt is None:
        return events
    require(type(receipt) is JournalReceipt and receipt.cutoff_at == cutoff
            and type(receipt.event_count) is int and 0 <= receipt.event_count <= len(events),
            "invalid journal receipt boundary")
    prefix = events[:receipt.event_count]
    require(receipt == _receipt(prefix, cutoff), "journal receipt mismatch")
    return prefix


def visible_journal(events, snapshot):
    return _visible(events, getattr(snapshot, "journal_receipt", None), snapshot.cutoff_at)


def verify_prior_capture(ledger, receipt):
    """Reject previous reports from different journals even when row counts agree."""
    require(isinstance(ledger, Ledger) and ledger.readonly and type(receipt) is JournalReceipt,
            "expected prior journal capture")
    _visible(ledger.history(), receipt, instant(receipt.cutoff_at))


@dataclass(frozen=True, kw_only=True)
class Position(Lot):
    valuation_tag: str | None
    unit_price: Decimal | None
    market_value: Decimal | None
    unrealized_pnl: Decimal | None
    source: str | None
    value_day: str | None
    observed_at: str | None
    status: str
    missing_reason: str | None = None
    is_stale: bool = False
    review_required: bool = False
    review_reason: str | None = None
    quote_time: str | None = None
    currency: str | None = None
    nav_day: str | None = None
    lag_days: int | None = None
    corporate_action_flag: bool = False
    reported_daily_return: Decimal | None = None
    previous_nav: Observation | None = None
    proxy_symbol: str | None = None
    coverage_note: str | None = None
    base_nav: Decimal | None = None
    base_nav_day: str | None = None
    proxy_return: Decimal | None = None
    proxy_source: str | None = None
    proxy_observed_at: str | None = None


@dataclass(frozen=True)
class SymbolValue:
    symbol: str
    shares: Decimal
    locked_shares: Decimal
    cost_basis: Decimal
    valuation_tag: str | None
    unit_price: Decimal | None
    market_value: Decimal | None
    status: str
    proxy_symbol: str | None


@dataclass(frozen=True)
class ValuationSnapshot:
    as_of: str
    cutoff_at: str
    corrected_through: str | None
    ledger_hash: str
    max_qdii_lag_days: int
    max_nav_gap_days: int
    return_tolerance: Decimal
    positions: tuple[Position, ...]
    symbols: tuple[SymbolValue, ...]
    confirmed_market_value: Decimal
    estimated_market_value: Decimal
    lagged_market_value: Decimal
    confirmed_net_assets: Decimal | None
    total_market_value: Decimal | None
    total_net_assets: Decimal | None
    cash: Cash
    accounts: tuple[tuple[str, Decimal], ...]
    pending_subscriptions: tuple[Claim, ...]
    pending_redemptions: tuple[Redemption, ...]
    unsettled: tuple[Claim, ...]
    missing_symbols: tuple[str, ...]
    stale_symbols: tuple[str, ...]
    review_required_symbols: tuple[str, ...]
    valuation_complete: bool
    valuation_status: str
    price_currency: str = "CNY"
    snapshot_hash: str = ""


@dataclass(frozen=True, kw_only=True)
class CapturedValuation(ValuationSnapshot):
    """Bound snapshots include the receipt. Legacy day-only hashes stay byte-for-byte stable."""
    journal_receipt: JournalReceipt


def digest(snapshot):
    payload = asdict(snapshot)
    del payload["snapshot_hash"]
    return fingerprint(dumps(payload))


def journal_view(events, as_of, corrected_through):
    rows, ids = project(events, as_of, corrected_through)
    return rows, fingerprint(dumps((rows, ids)))


def nav_evidence_issue(obs, previous, tolerance=Decimal("0.0005")):
    """Review the disclosed return before any private corporate-action reconciliation."""
    if obs.valuation_tag != "OFFICIAL_NAV":
        return None
    reason = "corporate_action" if obs.corporate_action_flag else None
    rate = obs.reported_daily_return
    if rate is not None:
        if previous is None:
            # A distribution can explain a jump but cannot supply a missing baseline.
            return "missing_comparison_nav"
        with localcontext(CALC):
            if abs(obs.price - previous.price * (1 + rate)) > previous.price * tolerance:
                reason = "reported_return_mismatch"
    return reason


def _review(obs, previous, tolerance, actions, accounts):
    reason = nav_evidence_issue(obs, previous, tolerance)
    if not reason or reason == "missing_comparison_nav":
        return reason
    relevant = [e for e in actions if e["day"] == obs.value_day and e.get("symbol") == obs.symbol]
    if any(e["kind"] == "split" for e in relevant):
        return None
    paid = {e["account"] for e in relevant if e["kind"] == "dividend"}
    return None if accounts <= paid else reason


def _mark(group, feed, day, lag_limit, tolerance, actions):
    first = group[0]
    obs = feed.select(first.symbol, first.asset_type)
    if obs is None:
        for lot in group:
            yield Position(**asdict(lot), valuation_tag=None, unit_price=None, market_value=None,
                           unrealized_pnl=None, source=None, value_day=None, observed_at=None,
                           status="MISSING", missing_reason="no_eligible_observation")
        return

    lag = (date.fromisoformat(day) - date.fromisoformat(obs.value_day)).days
    stale = lag > (lag_limit if obs.valuation_tag == "LAGGED_QDII" else 0)
    previous = feed.previous_nav(obs) if obs.reported_daily_return is not None else None
    reason = _review(obs, previous, tolerance, actions, {lot.account for lot in group})
    # Keep same-day proxy provenance for exposure grouping even after NAV confirmation.
    proxy = None
    if first.asset_type == "otc_fund":
        proxy = feed.records.get((obs.symbol, "PROXY_EST"), {}).get(obs.value_day)
    metadata = {}
    if proxy:
        metadata = dict(proxy_symbol=proxy.proxy_symbol, coverage_note=proxy.coverage_note,
                        base_nav=proxy.base_nav, base_nav_day=proxy.base_nav_day,
                        proxy_return=proxy.proxy_return, proxy_source=proxy.source,
                        proxy_observed_at=proxy.observed_at)
    for lot in group:
        value = None if stale or reason else lot.shares * obs.price
        yield Position(
            **asdict(lot), valuation_tag=obs.valuation_tag, unit_price=obs.price, market_value=value,
            unrealized_pnl=None if value is None else value - lot.cost_basis, source=obs.source,
            value_day=obs.value_day, observed_at=obs.observed_at, quote_time=obs.quote_time,
            currency=obs.currency, nav_day=obs.nav_day, lag_days=lag, is_stale=stale,
            review_required=bool(reason), review_reason=reason, previous_nav=previous,
            corporate_action_flag=obs.corporate_action_flag, reported_daily_return=obs.reported_daily_return,
            status="REVIEW_REQUIRED" if reason else "STALE" if stale else "OK", **metadata)


def _symbol(group):
    first = group[0]
    qty = sum((lot.shares for lot in group), ZERO)
    value = None
    if first.status == "OK":
        value = sum((lot.market_value for lot in group), ZERO)
        require(value == qty * first.unit_price, "lot and symbol valuation mismatch")
    return SymbolValue(first.symbol, qty, sum((lot.locked_shares for lot in group), ZERO),
                       sum((lot.cost_basis for lot in group), ZERO), first.valuation_tag,
                       first.unit_price, value, first.status, first.proxy_symbol)


def build_valuation(ledger, as_of, cutoff_at, observations, *, corrected_through=None,
                    max_qdii_lag_days=5, return_tolerance="0.0005",
                    max_nav_gap_days=DEFAULT_MAX_NAV_GAP_DAYS, journal_receipt=None):
    """Without an explicit receipt callers must supply a frozen, day-based B1 journal."""
    require(isinstance(ledger, Ledger) and ledger.readonly, "read-only B1 ledger required")
    cutoff = instant(cutoff_at)
    horizon = iso(corrected_through) if corrected_through is not None else iso(as_of)
    require(iso(as_of) <= horizon <= cutoff[:10], "invalid correction horizon")
    require(type(max_qdii_lag_days) is int and max_qdii_lag_days >= 0, "invalid QDII window")
    tolerance = number(return_tolerance)
    feed = MarketFeed(observations, as_of, cutoff, max_nav_gap_days=max_nav_gap_days)
    events = _visible(ledger.history(), journal_receipt, cutoff)
    journal = replay(events, as_of, {}, corrected_through)
    rows, ledger_hash = journal_view(events, as_of, corrected_through)
    actions = [row for row in rows if row["kind"] in ("dividend", "split")]
    groups = {}
    for lot in journal.lots:
        groups.setdefault(lot.symbol, []).append(lot)

    with localcontext(CALC):
        positions, symbols = [], []
        for symbol in sorted(groups):
            group = tuple(_mark(groups[symbol], feed, as_of, max_qdii_lag_days, tolerance, actions))
            positions.extend(group)
            symbols.append(_symbol(group))
        missing = tuple(s.symbol for s in symbols if s.status == "MISSING")
        stale = tuple(sorted({p.symbol for p in positions if p.is_stale}))
        review = tuple(sorted({p.symbol for p in positions if p.review_required}))
        complete = not (missing or stale or review)
        totals = {tag: ZERO for tag in (*VERIFIED, "PROXY_EST", "LAGGED_QDII")}
        for s in symbols:
            if s.market_value is not None:
                totals[s.valuation_tag] += s.market_value
        confirmed = totals["LIVE_QUOTE"] + totals["OFFICIAL_NAV"]
        estimated, lagged = totals["PROXY_EST"], totals["LAGGED_QDII"]
        market = confirmed + estimated + lagged if complete else None
        cash = journal.cash
        status = ("review_required" if review else "incomplete_missing" if missing
                  else "incomplete_stale" if stale else "complete_with_estimates"
                  if estimated or lagged else "complete_official")
        # A pending order is already represented by frozen cash, never by invented units.
        data = dict(
            as_of=as_of, cutoff_at=cutoff, corrected_through=corrected_through, ledger_hash=ledger_hash,
            max_qdii_lag_days=max_qdii_lag_days, max_nav_gap_days=max_nav_gap_days,
            return_tolerance=tolerance, positions=tuple(positions),
            symbols=tuple(symbols), confirmed_market_value=confirmed, estimated_market_value=estimated,
            lagged_market_value=lagged, total_market_value=market,
            confirmed_net_assets=confirmed + cash.assets - cash.frozen_cash if complete else None,
            total_net_assets=market + cash.assets if complete else None, cash=cash,
            accounts=journal.accounts, pending_subscriptions=journal.pending_subscriptions,
            pending_redemptions=journal.pending_redemptions, unsettled=journal.unsettled,
            missing_symbols=missing, stale_symbols=stale, review_required_symbols=review,
            valuation_complete=complete, valuation_status=status)
        result = (ValuationSnapshot(**data) if journal_receipt is None else
                  CapturedValuation(**data, journal_receipt=journal_receipt))
        return replace(result, snapshot_hash=digest(result))


@dataclass(frozen=True)
class ValuationRevision:
    symbol: str
    shares: Decimal
    old_tag: str | None
    new_tag: str | None
    old_unit_price: Decimal | None
    new_unit_price: Decimal | None
    old_market_value: Decimal | None
    new_market_value: Decimal | None
    difference: Decimal | None
    estimated_to_confirmed: bool
    old_status: str
    new_status: str


def _check(snapshot):
    require(isinstance(snapshot, ValuationSnapshot) and snapshot.snapshot_hash == digest(snapshot),
            "snapshot integrity failure")
    with localcontext(CALC):
        for item in (*snapshot.positions, *snapshot.symbols):
            if item.status == "OK":
                require(item.market_value == item.shares * item.unit_price, "valuation identity failed")


def diff_valuations(earlier, later):
    """One row per held symbol, including unchanged marks. No invented zero for unknown values."""
    _check(earlier)
    _check(later)
    require(earlier.as_of == later.as_of and earlier.cutoff_at <= later.cutoff_at,
            "expected ordered cutoffs on one value day")
    require(earlier.ledger_hash == later.ledger_hash, "ledger changed between valuations")
    return _price_changes(earlier, later)


def statement_only_revisions(earlier, later, events):
    """Allow only an independently captured same-day statement between two marks.

    Unlike diff_valuations, this requires the original journal to identify the
    exact intervening rows. Never substitute a later receipt into an earlier mark.
    """
    _check(earlier)
    _check(later)
    require(isinstance(earlier, CapturedValuation) and isinstance(later, CapturedValuation)
            and earlier.as_of == later.as_of and earlier.cutoff_at < later.cutoff_at
            and earlier.corrected_through == later.corrected_through, "ledger changed between valuations")
    closing = visible_journal(events, later)
    opening = visible_journal(closing, earlier)
    appended = closing[len(opening):]
    require(appended and all(r["kind"] == "statement" and r["day"] == later.as_of for r in appended),
            "ledger changed between valuations")
    for mark, prefix in ((earlier, opening), (later, closing)):
        require(journal_view(prefix, mark.as_of, mark.corrected_through)[1] == mark.ledger_hash,
                "journal version mismatch")
    require(earlier.cash == later.cash and earlier.accounts == later.accounts
            and [(s.symbol, s.shares, s.locked_shares, s.cost_basis) for s in earlier.symbols] ==
                [(s.symbol, s.shares, s.locked_shares, s.cost_basis) for s in later.symbols],
            "statement changed the portfolio")
    return _price_changes(earlier, later)


def _price_changes(earlier, later):
    before = {s.symbol: s for s in earlier.symbols}
    revisions = []
    with localcontext(CALC):
        for new in later.symbols:
            old = before[new.symbol]
            delta = None
            if old.market_value is not None and new.market_value is not None:
                delta = new.market_value - old.market_value
            upgraded = (old.valuation_tag == "PROXY_EST" and new.valuation_tag == "OFFICIAL_NAV"
                        and old.status == new.status == "OK")
            revisions.append(ValuationRevision(
                new.symbol, new.shares, old.valuation_tag, new.valuation_tag,
                old.unit_price, new.unit_price, old.market_value, new.market_value,
                delta, upgraded, old.status, new.status))
    return tuple(revisions)


def verified_prices(snapshot):
    """Only same-day confirmed marks may be used for accounting."""
    _check(snapshot)
    return {s.symbol: s.unit_price for s in snapshot.symbols
            if s.status == "OK" and s.valuation_tag in VERIFIED}


def reconcile_valuations(ledger, previous, current, *, reported_close=None, tolerance="0.02"):
    """Check both journal versions and reconcile from a single immutable read."""
    require(isinstance(ledger, Ledger) and ledger.readonly, "read-only B1 ledger required")
    opening, closing = verified_prices(previous), verified_prices(current)
    events = visible_journal(ledger.history(), current)
    visible_journal(events, previous)
    horizon = current.corrected_through
    for snap in (previous, current):
        require(journal_view(events, snap.as_of, horizon)[1] == snap.ledger_hash,
                "valuation and accounting journal versions differ")
    result = reconcile(events, current.as_of, closing, opening, previous_day=previous.as_of,
                       reported_close=reported_close, tolerance=tolerance, corrected_through=horizon)
    if result.status != "incomplete":
        require(previous.valuation_complete and current.valuation_complete
                and result.opening == previous.total_net_assets and result.closing == current.total_net_assets,
                "valuation and accounting balances differ")
    return result
