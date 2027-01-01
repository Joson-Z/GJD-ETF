"""Deterministic posting rules. No I/O. Account balances represent free cash only."""
from dataclasses import replace
from decimal import Decimal

from .models import (ZERO, Allocation, Cash, Checkpoint, Claim, Disposal, LedgerError, Lot,
                     Redemption, Snapshot, require)


class Book:
    def __init__(self):
        self.cash = {}
        self.lots = {}
        self.issued = set()
        self.securities = {}
        self.ownership = {}  # (account, symbol) -> day -> held after the last posting
        self.held = set()
        self.subs = {}
        self.redemptions = {}
        self.claims = {}
        self.disposals = []
        self.checkpoints = []
        self.statements = {}
        self.flow = self.realized = self.income = self.fees = ZERO

    def pay(self, account, amount):
        require(account in self.cash and self.cash[account] >= amount, "insufficient free cash")
        self.cash[account] -= amount

    def register(self, symbol, asset, share_class):
        require(self.securities.setdefault(symbol, (asset, share_class)) == (asset, share_class),
                "conflicting instrument identity")

    def issue(self, e, info, principal, fee):
        self.register(info.symbol, info.asset_type, info.share_class)
        uid = e["event_id"]
        require(uid not in self.issued, "duplicate lot")
        self.issued.add(uid)
        self.lots[uid] = Lot(uid, info.account, info.symbol, info.asset_type, info.share_class,
                             e["day"], e["shares"], principal, fee, uid)
        self.fees += fee

    def reserve(self, e):
        account, symbol, left = e["account"], e["symbol"], e["shares"]
        picked = []
        # Dict insertion order resolves equal confirmation days.
        for lot in sorted(self.lots.values(), key=lambda x: x.confirmed_date):
            if lot.account != account or lot.symbol != symbol:
                continue
            if "lot_id" in e and lot.lot_id != e["lot_id"]:
                continue
            free = lot.shares - lot.locked_shares
            if not free:
                continue
            reserved = sum((a.cost_basis for order in self.redemptions.values()
                            for a in order.allocations if a.lot_id == lot.lot_id), ZERO)
            basis = lot.cost_basis - reserved
            qty = min(left, free)
            cost = basis if qty == free else (basis * qty / free).quantize(Decimal("1e-12"))
            picked.append(Allocation(lot.lot_id, qty, cost))
            self.lots[lot.lot_id] = replace(lot, locked_shares=lot.locked_shares + qty)
            left -= qty
            if not left:
                return Redemption(e["event_id"], account, symbol, tuple(picked))
        raise LedgerError("insufficient unlocked shares")

    def release(self, order, sell=False):
        for part in order.allocations:
            lot = self.lots[part.lot_id]
            shares = lot.shares - part.shares if sell else lot.shares
            cost = lot.cost_basis - part.cost_basis if sell else lot.cost_basis
            locked = lot.locked_shares - part.shares
            require(shares >= locked >= ZERO and cost >= ZERO, "invalid reservation")
            if shares:
                self.lots[lot.lot_id] = replace(lot, locked_shares=locked, shares=shares, cost_basis=cost)
            else:
                require(cost == ZERO, "orphan basis")
                del self.lots[lot.lot_id]

    def dispose(self, e, order, amount, fee):
        require(amount > fee, "nonpositive proceeds")
        self.release(order, sell=True)
        self.realized += amount - sum(x.cost_basis for x in order.allocations)
        self.fees += fee
        self.disposals.append(Disposal(e["event_id"], order.event_id, amount, fee, order.allocations))

    def post(self, e):
        k, uid = e["kind"], e["event_id"]
        amount, fee = e.get("amount", ZERO), e.get("fee", ZERO)
        account, symbol, ref = e.get("account"), e.get("symbol"), e.get("ref")
        if account and k not in ("deposit", "open_account"):
            require(account in self.cash, "unregistered account")
        if k == "open_account":
            require(account not in self.cash, "duplicate account")
            self.cash[account] = ZERO
        elif k == "deposit":
            self.cash[account] = self.cash.get(account, ZERO) + amount
            self.flow += amount
        elif k in ("withdraw", "transfer"):
            self.pay(account, amount)
            if k == "withdraw":
                self.flow -= amount
            else:
                dest = e["to_account"]
                require(dest in self.cash and dest != account, "invalid internal transfer")
                self.cash[dest] += amount
        elif k == "money_market_yield":
            # Fixed-value OTC sweep balances live in cash. Exchange money_fund lots earn via price.
            self.cash[account] += amount
            self.income += amount
        elif k in ("buy", "subscribe"):
            self.register(symbol, e["asset_type"], e["share_class"])
            self.pay(account, amount + fee)
            info = Claim(uid, account, symbol, amount, "PENDING_SHARES", e["asset_type"], e["share_class"])
            if k == "subscribe":
                self.subs[uid] = info
            else:
                self.issue(e, info, amount, fee)
        elif k == "sell":
            require(self.securities.get(symbol, ("",))[0] in ("etf", "money_fund"),
                    "immediate settlement requires exchange asset")
            self.dispose(e, self.reserve(e), amount, fee)
            self.cash[account] += amount - fee
        elif k == "confirm":
            require(ref in self.subs, "subscription not pending")
            info = self.subs.pop(ref)
            refund = info.amount - amount - fee
            require(refund >= ZERO, "confirmation exceeds reservation")
            self.cash[info.account] += refund
            self.issue(e, info, amount, fee)
        elif k == "cancel":
            if ref in self.subs:
                info = self.subs.pop(ref)
                self.cash[info.account] += info.amount
            else:
                require(ref in self.redemptions, "order not pending")
                self.release(self.redemptions.pop(ref))
        elif k == "dividend":
            history = self.ownership.get((account, symbol))
            require(history, "no confirmed ownership")
            if "record_date" in e:
                held = next((history[d] for d in reversed(history) if d <= e["record_date"]), False)
                require(held, "no position on record date")
            asset, cls = self.securities[symbol]
            self.income += amount
            self.claims[uid] = Claim(uid, account, symbol, amount, "RECEIVABLE", asset, cls)
        elif k in ("dividend_pay", "reinvest", "redeem_settle"):
            expected = "IN_TRANSIT" if k == "redeem_settle" else "RECEIVABLE"
            require(ref in self.claims and self.claims[ref].status == expected, "no matching claim")
            info = self.claims.pop(ref)
            if k == "reinvest":
                require(info.amount > fee, "fee exceeds distribution")
                self.issue(e, info, info.amount - fee, fee)
            else:
                self.cash[info.account] += info.amount
        elif k == "redeem_apply":
            self.redemptions[uid] = self.reserve(e)
        elif k == "redeem_confirm":
            require(ref in self.redemptions, "redemption not pending")
            order = self.redemptions.pop(ref)
            self.dispose(e, order, amount, fee)
            self.claims[uid] = Claim(uid, order.account, order.symbol, amount - fee, "IN_TRANSIT")
        elif k == "switch":
            require(symbol != e["to_symbol"], "same instrument")
            require(self.securities.get(symbol, ("",))[0] in ("otc_fund", "qdii", "money_fund")
                    and e["to_asset_type"] != "etf", "invalid fund switch")
            self.dispose(e, self.reserve(e), amount, fee)
            info = Claim(uid, account, e["to_symbol"], amount - fee, "SWITCH",
                         e["to_asset_type"], e["to_share_class"])
            self.issue(dict(e, shares=e["to_shares"]), info, amount - fee, ZERO)
            # The same switch fee is informational on the new lot, expensed only once.
            self.lots[uid] = replace(self.lots[uid], fee=fee)
        elif k == "split":
            affected = [lot for lot in self.lots.values() if lot.symbol == symbol]
            require(affected and not any(l.locked_shares for l in affected), "review split locks")
            for lot in affected:
                qty = lot.shares * e["ratio"]
                require(qty == qty.quantize(Decimal("1e-12")) and qty.adjusted() < 18,
                        "split requires manual precision review")
                self.lots[lot.lot_id] = replace(lot, shares=qty)
        elif k == "statement":
            require(e["day"] not in self.statements, "duplicate closing statement")
            self.statements[e["day"]] = e["equity"]
        elif k == "checkpoint":
            self.anchor(e)
        else:
            raise ValueError("unsupported posting")
        if k in {"buy", "confirm", "sell", "redeem_confirm", "switch", "reinvest", "checkpoint"}:
            current = {(lot.account, lot.symbol) for lot in self.lots.values()}
            for pair in self.held ^ current:
                self.ownership.setdefault(pair, {})[e["day"]] = pair in current
            self.held = current

    def balances(self):
        def claims(status):
            return sum((x.amount for x in self.claims.values() if x.status == status), ZERO)
        return Cash(sum(self.cash.values(), ZERO), sum((x.amount for x in self.subs.values()), ZERO),
                    claims("IN_TRANSIT"), claims("RECEIVABLE"), self.flow)

    def value(self, prices):
        missing = tuple(sorted({lot.symbol for lot in self.lots.values()} - prices.keys()))
        if missing:
            return missing, None, None, None
        market = sum((lot.shares * prices[lot.symbol] for lot in self.lots.values()), ZERO)
        basis = sum((lot.cost_basis for lot in self.lots.values()), ZERO)
        return (), market, market + self.balances().assets, market - basis

    def anchor(self, e):
        # A verified closing balance map replaces only free cash. Open claims and locks survive.
        require(set(self.cash) == set(e["balances"]), "all registered accounts required")
        require(self.statements.get(e["day"], e["equity"]) == e["equity"],
                "statement and checkpoint disagree")
        _, _, before, prior_unreal = self.value(e["prices"])
        require(before is not None, "checkpoint lacks prices")
        self.cash = e["balances"].copy()
        if "positions" in e:
            require(not self.redemptions, "cannot rebase reserved lots")
            verified = {}
            for item in e["positions"]:
                uid = item["lot_id"]
                require(item["account"] in self.cash and uid not in verified, "invalid snapshot lot")
                old = self.lots.get(uid)
                if old:
                    require(all(item[k] == getattr(old, k) for k in
                                ("account", "symbol", "confirmed_date", "share_class", "asset_type")),
                            "lot identity changed")
                else:
                    require(uid not in self.issued, "retired lot id")
                self.register(item["symbol"], item["asset_type"], item["share_class"])
                self.issued.add(uid)
                verified[uid] = Lot(**item, source_event_id=old.source_event_id if old else e["event_id"])
            self.lots = verified
        _, _, after, new_unreal = self.value(e["prices"])
        require(after == e["equity"], "checkpoint does not tie to verified equity")
        self.checkpoints.append(Checkpoint(e["event_id"], e["day"], e["reason"], before,
                                           after, after - before, new_unreal - prior_unreal))

    def snapshot(self, day, corrected, prices, ids):
        missing, market, equity, pnl = self.value(prices)
        return Snapshot(day, corrected, self.balances(), tuple(sorted(self.cash.items())),
                        tuple(self.lots.values()), tuple(self.subs.values()),
                        tuple(self.redemptions.values()), tuple(self.claims.values()),
                        tuple(self.disposals), tuple(self.checkpoints), missing, not missing,
                        market, equity, pnl, self.realized, self.income, self.fees, ids)
