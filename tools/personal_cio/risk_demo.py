"""Independent B3 hand-check cases. All assets, limits and flows are fictional."""
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from .attribution import attribute, return_curve
from .ledger import Ledger
from .models import require
from .risk import evaluate_risk
from .stress import stress_test
from .valuation import build_valuation

START, END = "2027-01-06", "2027-01-07"
POLICY = dict(version="synthetic-v1", principal=10000, loss_budget=1000, minimum_cash=3500,
              max_symbol="0.3", max_proxy="0.5", max_sector="0.6", warn_sector="0.45",
              min_holding_days=1, exploration_symbols=["B"], max_exploration="0.1",
              validation_days=10, required_days=60)
GROUP = dict(name="group_drop", proxy={"E": "-0.08"})
COMBINED = dict(GROUP, name="combined", asset={"Q": "-0.03"}, fx={"USD": "0.02"})


def stamp(day):
    return day+"T21:00:00+08:00"


def seed():
    rows = [dict(kind="deposit", event_id="seed", day=START, account="demo", amount=10000)]
    for symbol, kind, qty, cost in (("E", "etf", 250, 2500), ("A", "otc_fund", 1700, 1700),
                                    ("B", "otc_fund", 800, 800), ("Q", "qdii", 1000, 1000)):
        rows.append(dict(kind="buy", event_id=symbol, day=START, account="demo", symbol=symbol,
                         asset_type=kind, shares=qty, amount=cost))
    return rows


def labels():
    def label(symbol, sector, **fields):
        return dict(symbol=symbol, effective_day=START, observed_at=stamp(START),
                    source="synthetic", sectors=[sector], **fields)
    return [label("A", "industry", proxy_symbol="E"), label("B", "industry", proxy_symbol="E"),
            label("E", "industry"), label("Q", "overseas", fx_currency="USD", fx_weight="1")]


def market(day, *, moving=False, missing=False):
    rows = [dict(symbol="Q", valuation_tag="LAGGED_QDII", source="synthetic", observed_at=stamp(START),
                 price="1", value_day="2027-01-05", nav_day="2027-01-05", currency="USD")]
    if not missing:
        rows.append(dict(symbol="E", valuation_tag="LIVE_QUOTE", source="synthetic", value_day=day,
                         quote_time=day+"T15:00:00+08:00", observed_at=stamp(day),
                         price="10.2" if moving else "10"))
    for symbol in ("A", "B"):
        if moving:
            rows.append(dict(symbol=symbol, value_day=day, observed_at=day+"T14:00:00+08:00",
                             valuation_tag="PROXY_EST", source="synthetic", proxy_symbol="E",
                             base_nav=1, base_nav_day=START, proxy_return="0.01",
                             coverage_note="demo proxy at 14:00", price="1.01"))
        else:
            rows.append(dict(symbol=symbol, value_day=day, observed_at=stamp(day),
                             valuation_tag="OFFICIAL_NAV", source="synthetic", price=1, nav_day=day))
    return rows


def case(*, flow=0, freeze=False, moving=False, missing=False):
    rows = seed()
    if freeze:
        rows.append(dict(kind="subscribe", event_id="hold", day=END, account="demo", amount=1000,
                         symbol="W", asset_type="otc_fund"))
    if flow:
        rows.append(dict(kind="deposit" if flow > 0 else "withdraw", event_id="cash", day=END,
                         account="demo", amount=abs(flow)))
    with TemporaryDirectory() as directory:
        path = Path(directory) / "synthetic.sqlite"
        with Ledger(path) as writer:
            writer.append(rows)
        with Ledger(path, readonly=True) as reader:
            a = build_valuation(reader, START, stamp(START), market(START))
            b = build_valuation(reader, END, stamp(END), market(END, moving=moving, missing=missing))
            result = attribute(reader, a, b, flows_at_close=True)
            point = return_curve(reader, [a, b], flows_at_close=True)[-1]
            return result, point, evaluate_risk(b, policy=POLICY, mappings=labels())


def summary():
    base = case()[2]
    hold, point, frozen = case(freeze=True)
    added, removed = case(flow=500)[0], case(flow=-500)[0]
    gains = case(flow=500, moving=True)[0]
    proxy, combined = stress_test(base, GROUP), stress_test(base, COMBINED)
    blocked = stress_test(frozen, dict(GROUP, untradable=["E"]))
    outage = stress_test(case(freeze=True, missing=True)[2], GROUP)
    require(hold.investment_pnl == point.drawdown == added.investment_pnl == removed.investment_pnl == 0
            and (gains.confirmed, gains.estimated, gains.period_return) == (50, 25, Decimal("0.0075"))
            and proxy.total_loss == 400 and combined.total_loss == Decimal("410.6")
            and blocked.cash_shortfall == 500 and outage.total_loss is None
            and "cash/portfolio" in outage.breaches, "synthetic risk demo failed")
    return dict(freeze=dict(available=frozen.available_cash, closing=hold.closing, drawdown=point.drawdown),
                flows=[(x.external_net_flow, x.closing, x.investment_pnl) for x in (added, removed)],
                attribution=gains, proxy_loss=proxy.total_loss, combined=combined,
                illiquid_cash_gap=blocked.cash_shortfall, outage=outage)
