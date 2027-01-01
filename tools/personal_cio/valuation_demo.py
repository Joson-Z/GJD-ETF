"""Two cutoffs on one fictional trading day. Money and instruments are synthetic."""
from pathlib import Path
from tempfile import TemporaryDirectory

from .ledger import Ledger
from .models import require
from .valuation import build_valuation, diff_valuations

DAY = "2027-01-07"
PRIOR = "2027-01-06"
NOON = DAY + "T14:00:00+08:00"
NIGHT = DAY + "T21:00:00+08:00"


def journal_rows():
    account = "demo"
    rows = [dict(day=PRIOR, event_id="seed", kind="deposit", account=account, amount="1000")]
    for uid, symbol, asset, count, cost in (
            ("e", "E", "etf", 10, 100), ("a1", "A", "otc_fund", 30, 60),
            ("a2", "A", "otc_fund", 20, 40), ("b", "B", "otc_fund", 40, 40),
            ("q", "Q", "qdii", 30, 45)):
        rows.append(dict(day=PRIOR, event_id=uid, kind="buy", symbol=symbol, account=account,
                         asset_type=asset, shares=count, amount=cost))
    rows.append(dict(day=DAY, event_id="wait", kind="subscribe", symbol="W",
                     asset_type="otc_fund", account=account, amount=60))
    rows.append(dict(day=DAY, event_id="lock", kind="redeem_apply", symbol="A",
                     account=account, shares=5))
    return rows


def market_rows():
    rows = [dict(symbol="E", valuation_tag="LIVE_QUOTE", price="10.1", value_day=DAY,
                 observed_at=NOON, quote_time=DAY+"T13:59:59+08:00", source="demo_quote"),
            dict(symbol="Q", valuation_tag="LAGGED_QDII", price="1.50", value_day="2027-01-05",
                 observed_at=DAY+"T01:00:00Z", source="demo_qdii", currency="USD",
                 price_currency="CNY", nav_day="2027-01-05")]
    for symbol, base, proxy, official in (("A", "2", "2.04", "2.03"), ("B", "1", "1.02", "1.025")):
        rows.append(dict(symbol=symbol, valuation_tag="PROXY_EST", price=proxy, value_day=DAY,
                         observed_at=NOON, source="demo_est", proxy_symbol="E", base_nav=base,
                         base_nav_day=PRIOR, proxy_return="0.02", coverage_note="linked ETF only"))
        rows.append(dict(symbol=symbol, valuation_tag="OFFICIAL_NAV", price=official,
                         value_day=DAY, observed_at=NIGHT, source="demo_nav", nav_day=DAY))
    return rows


def run():
    with TemporaryDirectory() as folder:
        path = Path(folder) / "b2.sqlite"
        with Ledger(path) as writer:
            writer.append(journal_rows())
        with Ledger(path, readonly=True) as reader:
            rows = market_rows()
            noon = build_valuation(reader, DAY, NOON, [r for r in rows if r["observed_at"] != NIGHT])
            night = build_valuation(reader, DAY, NIGHT, rows)
            require(noon == build_valuation(reader, DAY, NOON, rows), "cutoff replay failed")
            return noon, night, diff_valuations(noon, night)


def summary():
    noon, night, changes = run()

    def totals(snapshot):
        return {name: getattr(snapshot, name) for name in (
            "cutoff_at", "snapshot_hash", "confirmed_market_value", "estimated_market_value",
            "lagged_market_value", "total_market_value", "total_net_assets", "confirmed_net_assets",
            "pending_subscriptions", "cash", "valuation_status")}

    return {"earlier": totals(noon), "later": totals(night), "revisions": changes}
