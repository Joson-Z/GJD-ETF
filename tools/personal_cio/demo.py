"""Entirely fictional calendar and securities. Not an exchange trading calendar."""
from datetime import date, timedelta
from tempfile import TemporaryDirectory
from pathlib import Path

from .ledger import Ledger

DAYS = [(date(2026, 12, 28) + timedelta(days=i)).isoformat() for i in range(16)]
# Hand-specified external closes. The 8th includes an unrecorded balance of +7.
STATEMENTS = ("10000", "9999", "10017", "10029", "10029", "10028", "10028.01",
              "10129.22", "10128.23", "10128.24", "10137.25", "10144.26", "10144.27",
              "10044.28", "10044.29", "10054.30")


def prices(i):
    return {"E": ("10" if i < 2 else "10.1" if i < 10 else "10.2" if i < 14
                  else "5.10" if i == 14 else "5.15"),
            "A": "2" if i < 7 else "2.2", "B": "1", "M": "100"}


def synthetic():
    rows = []

    def add(i, uid, kind, **fields):
        rows.append(dict(event_id=uid, day=DAYS[i], kind=kind, **fields))

    add(0, "credit", "deposit", account="main", amount="10000")
    add(0, "open", "open_account", account="broker")
    add(0, "move", "transfer", account="main", to_account="broker", amount="4000")
    add(1, "trade", "buy", account="broker", asset_type="etf", symbol="E",
        amount="1000", shares="100", fee="1")
    add(1, "apply", "subscribe", account="main", asset_type="otc_fund", symbol="A",
        share_class="C", amount="1500")
    add(2, "initial", "confirm", ref="apply", amount="1200", shares="600", fee="2")
    add(2, "cash", "dividend", account="broker", symbol="E", amount="10")
    add(3, "pay", "dividend_pay", ref="cash")
    add(3, "dist", "dividend", account="main", symbol="A", amount="12")
    add(4, "auto", "reinvest", ref="dist", shares="6")
    add(5, "exchange", "switch", account="main", symbol="A", shares="100", amount="200",
        to_symbol="B", to_asset_type="otc_fund", to_shares="199", fee="1")
    # M is exchange-traded and marked to price. The separate OTC sweep credits cash only.
    add(6, "mm", "buy", account="broker", symbol="M", asset_type="money_fund",
        amount="1000", shares="10")
    for i in range(6, 16):
        add(i, "yield"+str(i), "money_market_yield", account="main", amount="0.01")
    add(7, "exit", "redeem_apply", account="main", symbol="A", shares="150")
    add(8, "out", "redeem_confirm", ref="exit", amount="330", fee="1")
    add(9, "wait", "subscribe", account="main", symbol="Q", asset_type="qdii", amount="400")
    add(10, "refund", "cancel", ref="wait")
    add(10, "correction", "amend", ref="out", changes={"fee": "2"})
    add(10, "arrival", "redeem_settle", ref="out")
    add(11, "discrepancy", "statement", equity=STATEMENTS[11])
    add(12, "manual", "checkpoint", balances={"main": "5133.07", "broker": "2009"},
        prices=prices(12), equity=STATEMENTS[12], reason="synthetic statement verified")
    add(13, "debit", "withdraw", account="main", amount="100")
    add(14, "double", "split", symbol="E", ratio="2")
    return sorted(rows, key=lambda row: row["day"])


def run():
    with TemporaryDirectory() as folder, Ledger(Path(folder)/"demo.sqlite") as ledger:
        ledger.append(synthetic())
        return [ledger.reconcile(day, prices(i), prices(i-1), reported_close=STATEMENTS[i])
                for i, day in enumerate(DAYS)]


def summary(row):
    cash = row.snapshot.cash
    return dict(day=row.day, available=cash.available_cash, frozen=cash.frozen_cash,
                transit=cash.in_transit_cash, receivable=cash.receivable_cash,
                external=row.external_net_flow, close=row.closing, reported=row.reported_close,
                diff=row.difference, sealed=row.sealed_historical_diff, status=row.status)
