"""Two clocks: event day and first recorded day. No price carry-forward."""
from datetime import date, timedelta
from decimal import localcontext

from .book import Book
from .models import CALC, ZERO, Daily, iso, number, prices_for, require


def project(events, as_of, corrected_through=None):
    """Return effective rows in day/insertion order. Amendments retain the original posting key."""
    cutoff = iso(as_of)
    horizon = iso(corrected_through) if corrected_through is not None else cutoff
    require(horizon >= cutoff, "correction horizon before as_of")
    rows, latest, ids = {}, {}, []
    sealed = None
    for e in events:
        if e["recorded_on"] > horizon:
            continue
        kind, uid = e["kind"], e["event_id"]
        if kind == "amend":
            ref = e["ref"]
            require(ref in latest, "amend must reference latest revision")
            original = latest.pop(ref)
            target = rows[original]
            require(not sealed or target["day"] > sealed, "closed history")
            require(e["changes"].keys() <= target.keys(), "unknown amended field")
            require(any(target[k] != v for k, v in e["changes"].items()), "empty revision")
            rows[original] = dict(target, **e["changes"])
            latest[uid] = original
            if target["day"] <= cutoff:
                ids.append(uid)
            continue
        require(not sealed or e["day"] > sealed, "event inside closed history")
        if kind == "checkpoint":
            sealed = e["day"]
        elif kind != "cancel":
            latest[uid] = uid
        rows[uid] = e
        if e["day"] <= cutoff:
            ids.append(uid)
    return sorted((e for e in rows.values() if e["day"] <= cutoff),
                  key=lambda e: e["day"]), tuple(ids)


def replay(events, day, prices, corrected_through=None):
    with localcontext(CALC):
        book = Book()
        effective, ids = project(events, day, corrected_through)
        for row in effective:
            book.post(row)
        return book.snapshot(day, corrected_through, prices_for(prices), ids)


def validate(events):
    """Check every historical version before accepting the whole import transaction."""
    with localcontext(CALC):
        book = Book()
        last = None
        for i, e in enumerate(events):
            day = e["recorded_on"]
            require(last is None or day >= last, "recorded_on cannot backdate an append")
            require(last is None or events[i-1]["kind"] != "checkpoint" or day > last,
                    "checkpoint closes day")
            if e["kind"] == "amend" or e["day"] != day:
                book = Book()
                for row in project(events[:i+1], day)[0]:
                    book.post(row)
            else:
                book.post(e)
            last = day


def reconcile(events, day, prices, previous_prices, *, previous_day=None, reported_close=None,
              tolerance="0.02", corrected_through=None):
    """Bridge closing snapshots over (previous_day, day], defaulting to one calendar day."""
    iso(day)
    if previous_day is None:
        require(day != date.min.isoformat(), "previous day unavailable")
        prior = (date.fromisoformat(day) - timedelta(days=1)).isoformat()
    else:
        prior = iso(previous_day)
    require(prior < day, "previous day must precede close")
    with localcontext(CALC):
        tol = number(tolerance)
        reported = None if reported_close is None else number(reported_close)
        for e in project(events, day, corrected_through)[0]:
            if e["day"] == day and e["kind"] in {"statement", "checkpoint"}:
                require(reported is None or reported == e["equity"], "conflicting external closes")
                reported = e["equity"]
        a = replay(events, prior, previous_prices, corrected_through)
        b = replay(events, day, prices, corrected_through)
        missing = tuple(sorted(set(a.missing_valuation_symbols) | set(b.missing_valuation_symbols)))
        flow = b.cash.external_net_flow - a.cash.external_net_flow
        realized, income, fees = b.realized - a.realized, b.income - a.income, b.fees - a.fees
        anchors = b.checkpoints[len(a.checkpoints):]
        sealed = sum((x.sealed_historical_diff for x in anchors), ZERO)
        unreal = diff = rounding = unexplained = None
        status = "incomplete"
        if not missing:
            unreal = b.unrealized - a.unrealized - sum((x.unrealized_reset for x in anchors), ZERO)
            expected = a.net_assets + flow + realized + unreal + income - fees + sealed
            require(expected == b.net_assets, "internal ledger identity failed")
            diff = (b.net_assets if reported is None else reported) - expected
            rounding = diff if abs(diff) <= tol else ZERO
            unexplained = diff - rounding
            status = ("unexplained_diff" if unexplained else "rounding_diff" if rounding
                      else "verified" if reported is not None else "internal_only")
        return Daily(day, status, unexplained == ZERO, reported is not None and unexplained == ZERO,
                     a.net_assets, b.net_assets, reported, flow,
                     realized, unreal, income, fees, sealed, diff, rounding, unexplained, missing, b)
