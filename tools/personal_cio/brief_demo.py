"""End-to-end B4 exercise. These identifiers, amounts, quotes and plans are fictional."""
from pathlib import Path
from tempfile import TemporaryDirectory

from .attribution import attribute
from .brief import build_brief
from .ledger import Ledger
from .models import require
from .risk import evaluate_risk
from .risk_demo import END, GROUP, POLICY, START, labels, market, seed, stamp
from .stress import stress_test
from .valuation import build_valuation

CASES = {"green": "GREEN", "yellow": "YELLOW", "red": "RED", "grey": "GREY", "mixed": "RED"}
NOON = END + "T14:15:00+08:00"


def _endpoint(point):
    require(isinstance(point, dict) and set(point) == {"as_of", "cutoff_at"}, "invalid valuation endpoint")
    return point["as_of"], point["cutoff_at"]


def evidence(ledger, bundle):
    required = {"opening", "closing", "market"}
    extra = {"earlier_at", "policy", "mappings", "scenario", "signals", "registered_plans",
             "flows_at_close", "cutoff_at", "opening_market", "signal_receipts"}
    require(isinstance(bundle, dict) and required <= bundle.keys() <= required | extra,
            "invalid offline bundle")
    require(isinstance(bundle["market"], list) and isinstance(bundle.get("mappings", []), list),
            "expected embedded observations")
    for field in ("signals", "registered_plans"):
        signals = bundle.get(field, [])
        require(isinstance(signals, list) and all(isinstance(s, dict) and
                (s.get("source") == "registered_plans") == (field == "registered_plans") for s in signals),
                "expected separate embedded signals and plans")
    market_rows = bundle["market"]
    opening_rows = bundle.get("opening_market", market_rows)
    require(isinstance(opening_rows, list), "expected embedded opening observations")
    before = build_valuation(ledger, *_endpoint(bundle["opening"]), opening_rows)
    current = build_valuation(ledger, *_endpoint(bundle["closing"]), market_rows)
    earlier = None
    if "earlier_at" in bundle:
        earlier = build_valuation(ledger, current.as_of, bundle["earlier_at"], market_rows)
    attr = attribute(ledger, before, current, flows_at_close=bundle.get("flows_at_close", False),
                     earlier_mark=earlier)
    risk = evaluate_risk(current, policy=bundle.get("policy"), mappings=bundle.get("mappings", []))
    return current, attr, risk


def from_bundle(ledger, bundle, *, session="post_close", include_amounts=False, previous=None, synthetic=False,
                require_sources=False):
    current, attr, risk = evidence(ledger, bundle)
    scoped = require_sources or "signal_receipts" in bundle or (previous and previous.source_checks)
    if scoped:
        require("registered_plans" in bundle and type(bundle.get("signal_receipts", [])) is list,
                "expected an explicit local plan list and source receipts")
    scenario = stress_test(risk, bundle["scenario"]) if "scenario" in bundle else None
    return build_brief(current, attr, risk, bundle.get("signals", []), scenario=scenario,
                       session=session, include_amounts=include_amounts, previous=previous, synthetic=synthetic,
                       signal_receipts=bundle.get("signal_receipts", []) if scoped else None,
                       cutoff_at=bundle.get("cutoff_at"), registered_plans=bundle.get("registered_plans", []))


def rows():
    data = [r for r in seed() if r.get("symbol") != "Q"]
    first = dict(data[2], event_id="A-old", share_class="C", day="2026-12-28", shares=1000, amount=1000)
    data[0]["day"] = first["day"]
    data[2].update(event_id="A-new", amount=700, shares=700, share_class="C")
    data.insert(1, first)
    data.append(dict(kind="statement", day=START, event_id="prior", equity=10000))
    data.append(dict(kind="statement", day=END, event_id="close", equity=10076))
    return data


def signal(**overrides):
    data = dict(signal_id="review-A", symbol="A", source="registered_plans", stage="near",
                direction="reduce", signal_day=END, observed_at=END+"T13:45:00+08:00",
                expires_at="2027-01-08T14:30:00+08:00", next_check="2027-01-08T09:15:00+08:00",
                summary="复核原计划", condition="反弹窗口", plan_version="v1")
    return dict(data, **overrides)


def bundle(case="green", session="post_close"):
    require(case in CASES, "unknown synthetic case")
    opening = [x for x in market(START) if x["symbol"] != "Q"]
    marks = [x for x in market(END, moving=True) if x["symbol"] != "Q"]
    marks.extend(x for x in market(END) if x["symbol"] in ("A", "B"))
    for item in marks:
        if item["value_day"] == END:
            if item["symbol"] == "E":
                item["price"] = "10.2"
            elif item["valuation_tag"] == "OFFICIAL_NAV":
                item["price"] = "1.02" if item["symbol"] == "A" else "0.99"
    marks.append(dict(symbol="E", valuation_tag="LIVE_QUOTE", source="synthetic", value_day=END,
                      price="10.1", quote_time=NOON, observed_at=NOON))
    if case in ("grey", "mixed"):
        marks = [x for x in marks if x["symbol"] != "E"]
    policy = dict(POLICY, min_holding_days=7, max_proxy="0.65",
                  minimum_cash=5500 if case == "mixed" else 3500)
    del policy["warn_sector"]
    plans = [signal(stage="triggered" if case == "red" else "near")] if case in ("red", "yellow") else []
    data = dict(opening=dict(as_of=START, cutoff_at=stamp(START)), opening_market=opening,
                closing=dict(as_of=END, cutoff_at=NOON if session == "intraday" else stamp(END)),
                policy=policy, mappings=labels(), market=marks, registered_plans=plans, scenario=GROUP)
    if session == "post_close":
        data["earlier_at"] = NOON
    elif session == "pre_open":
        data["cutoff_at"] = "2027-01-08T08:45:00+08:00"
    return data


def demo(case="mixed", *, session="post_close", include_amounts=False):
    with TemporaryDirectory() as directory:
        path = Path(directory)/"simulation.sqlite"
        with Ledger(path) as writer:
            writer.append([row for row in rows() if session != "intraday" or row["event_id"] != "close"])
        with Ledger(path, readonly=True) as reader:
            report = from_bundle(reader, bundle(case, session), session=session, include_amounts=include_amounts,
                                 synthetic=True)
        if session == "post_close":
            require(report.status == CASES[case] and bool(report.unknown_scope) == (case in ("grey", "mixed")),
                    "synthetic verdict failed")
        return report
