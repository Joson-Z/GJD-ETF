"""Public market export only. No portfolio imports, user-supplied symbols, input paths or secrets.

python -B -m tools.cio_public_feed --demo      # six synthetic closes including the opening mark
python -B -m tools.cio_public_feed --live-public  # manual, one fixed public request set
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, DecimalException
import hashlib
import json
import re
import sys

CN = timezone(timedelta(hours=8))
# A reviewed public universe, independent of what anyone holds. Keep it fixed across runs.
ETFS = ("510300", "510500", "588000", "515980", "562500", "512880", "512400",
        "515220", "159928", "512010", "512660", "518880", "512890", "511260")
FUNDS = ("025500", "011840", "014320", "016708")
DAYS = ("2026-12-31", "2027-01-04", "2027-01-05", "2027-01-06", "2027-01-07", "2027-01-08")
NAV_URL = "https://api.fund.eastmoney.com/f10/lsjz"
SYMBOLS = {("sz" if s.startswith("1") else "sh")+s: s for s in ETFS}
QUOTE_URL = "https://qt.gtimg.cn/q=" + ",".join(SYMBOLS)
SCHEMA = "public-close-v1"
DELAYED = "public-late-close-v1"


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("ambiguous response fields")
    return data


def _invalid_number(_value):
    raise ValueError("invalid response number")


def _price(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,12})?", value):
        raise ValueError("invalid price")
    if Decimal(value) <= 0:
        raise ValueError("nonpositive price")
    return value


def _quotes(text, day, seen):
    out, conflicts = {}, set()
    for line in text.splitlines():
        name, _, body = line.strip().partition('="')
        code = SYMBOLS.get(name.removeprefix("v_"))
        if not name.startswith("v_") or not code or not body.endswith('";'):
            continue
        cells = body[:-2].split("~")
        if len(cells) < 38 or cells[2] != code or not re.fullmatch("[0-9]{14}", cells[30]):
            continue
        try:
            stamp = datetime.strptime(cells[30], "%Y%m%d%H%M%S").replace(tzinfo=CN)
            # Only an observed closing print qualifies. Reject suspended / intraday / cached data.
            if (stamp.date().isoformat() != day or stamp.isoformat() > seen or stamp.hour < 15
                    or Decimal(_price(cells[6])) <= 0):
                continue
            row = dict(symbol=code, value_day=day, quote_time=stamp.isoformat(), observed_at=seen,
                       valuation_tag="LIVE_QUOTE", source="tencent", price=_price(cells[3]))
        except (ValueError, DecimalException):
            continue
        if out.setdefault(code, row) != row:
            conflicts.add(code)
    return [out[s] for s in sorted(out.keys() - conflicts)]


def _nav(code, payload, day, seen):
    if (code not in FUNDS or not isinstance(payload, dict) or type(payload.get("ErrCode")) is not int
            or payload["ErrCode"] != 0 or not isinstance(payload.get("Data"), dict)):
        raise ValueError("NAV response unavailable")
    data = payload["Data"]
    if str(data.get("FCODE", code)) != code:
        raise ValueError("wrong NAV symbol")
    rows = data.get("LSJZList")
    if not isinstance(rows, list):
        raise ValueError("invalid NAV rows")
    values = {}
    for row in rows:
        if not isinstance(row, dict) or str(row.get("FCODE", code)) != code:
            raise ValueError("wrong NAV record")
        value_day = row.get("FSRQ")
        if not isinstance(value_day, str) or date.fromisoformat(value_day).isoformat() != value_day:
            raise ValueError("invalid NAV date")
        if value_day > day:
            continue
        change = row.get("JZZZL")
        if not isinstance(change, str) or not re.fullmatch(r"[+-]?[0-9]{1,6}(?:\.[0-9]{1,10})?", change):
            raise ValueError("missing return evidence")
        pct = Decimal(change+"e-2")
        item = dict(symbol=code, valuation_tag="OFFICIAL_NAV", source="eastmoney_f10", observed_at=seen,
                    nav_day=value_day, value_day=value_day, price=_price(row.get("DWJZ")),
                    corporate_action_flag=any(row.get(k) not in (None, "", "0", "0.00", 0)
                                              for k in ("FHSP", "FHFCZ", "FHFCZ10")),
                    reported_daily_return=format(pct, "f"))
        if values.setdefault(value_day, item) != item:
            raise ValueError("conflicting NAV rows")
    # The previous NAV is also stamped at receipt, never at its original value day.
    return [values[k] for k in sorted(values)[-2:]]


def _now():
    return datetime.now(CN).isoformat(timespec="microseconds")


def _collect(source, *, synthetic, clock, close_day=None):
    started = clock()
    today = started[:10]
    day = today if close_day is None else close_day
    if close_day is not None and (synthetic or not isinstance(day, str)
            or date.fromisoformat(day).isoformat() != day or day > today
            or (day == today and started[11:16] < "15:00")):
        raise ValueError("invalid close request")
    last = started

    def received():
        nonlocal last
        stamp = clock()
        if stamp[:10] != today or stamp < last:
            raise RuntimeError("inconsistent collection clock")
        last = stamp
        return stamp

    data = []
    errors = []
    try:
        text = source.quotes()
        data.extend(_quotes(text, day, received()))
    except (ValueError, OSError, DecimalException):
        errors.append("quotes_unavailable")
    for code in FUNDS:
        try:
            payload = source.nav(code)
        except (ValueError, OSError):
            errors.append("nav_source_unavailable")
            break  # transport / provider outage, no fan-out retries
        try:
            data.extend(_nav(code, payload, day, received()))
        except (ValueError, DecimalException):
            errors.append("nav_invalid_"+code)
    completed = received()
    if synthetic:
        for row in data:
            row["source"] = "fixture_" + row["source"]
    present = {r["symbol"] for r in data if r["value_day"] == day}
    packet = dict(schema=SCHEMA if day == today else DELAYED, origin="synthetic" if synthetic else "public", as_of=day,
                  captured_at=completed, market=data, missing=sorted(set(ETFS+FUNDS)-present), errors=errors)
    return dict(packet, sha256=hashlib.sha256(encode(packet).encode()).hexdigest())


class PublicSource:
    def __init__(self, session):
        self.session = session
        session.trust_env = False

    def _get(self, url, **opts):
        self.session.cookies.clear()
        response = self.session.get(url, timeout=(3, 6), allow_redirects=False, **opts)
        if response.status_code != 200 or len(response.content) > 262144:
            raise OSError("public source unavailable")
        return response.content

    def quotes(self):
        return self._get(QUOTE_URL, headers={"Referer": "https://gu.qq.com/"}).decode("gbk")

    def nav(self, code):
        if code not in FUNDS:
            raise ValueError("outside public universe")
        raw = self._get(NAV_URL, headers={"Referer": "https://fundf10.eastmoney.com/"},
                        params={"fundCode": code, "pageIndex": 1, "pageSize": 3})
        obj = json.loads(raw.decode("utf-8-sig"), parse_float=Decimal,
                         object_pairs_hook=_unique, parse_constant=_invalid_number)
        if (not isinstance(obj, dict) or type(obj.get("ErrCode")) is not int or obj["ErrCode"] != 0
                or not isinstance(obj.get("Data"), dict)):
            raise OSError("NAV source unavailable")
        return obj


class Fixture:
    """Fabricated responses for the same parsers, without an HTTP session."""
    ETF = ("10.000", "10.100", "10.050", "9.700", "9.900", "9.800")
    NAV = ("1.0000", "1.0000", "1.0100", "0.9900", "1.0200", "1.0200")
    PCT = ("0.00", "0.00", "1.00", "-1.98", "3.03", "0.00")

    def __init__(self, i):
        self.i = i
        self.day = DAYS[i]

    def quotes(self):
        lines = []
        for symbol, code in SYMBOLS.items():
            cells = [""]*38
            cells[2], cells[3], cells[6] = code, self.ETF[self.i], "10"
            cells[30] = self.day.replace("-", "") + "150000"
            lines.append('v_'+symbol+'="'+"~".join(cells)+'";')
        return "\n".join(lines)

    def nav(self, code):
        previous = DAYS[self.i-1] if self.i else "2026-12-30"
        return {"ErrCode": 0, "Data": {"LSJZList": [
            dict(FCODE=code, FSRQ=d, DWJZ=self.NAV[i], LJJZ="9.0000", JZZZL=self.PCT[i])
            for d, i in ((self.day, self.i), (previous, max(self.i-1, 0)))]}}


def demo_packets():
    return [_collect(Fixture(i), synthetic=True, clock=lambda: day+"T20:55:00+08:00")
            for i, day in enumerate(DAYS)]


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    if args == ["--demo"]:
        print(encode(demo_packets()))
        return 0
    target = None
    if len(args) == 2 and args[0] == "--probe-close" and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", args[1]):
        # The calendar controller supplies a local filter. No date or symbol is added to the requests.
        target = args[1]
    elif args != ["--live-public"]:
        print("Choose --demo or --live-public. No paths or symbols accepted.", file=sys.stderr)
        return 2
    try:
        import requests
        with requests.Session() as session:
            packet = _collect(PublicSource(session), synthetic=False, clock=_now, close_day=target)
        print(encode(packet))
        return int(bool(packet["missing"] or packet["errors"]))
    except (ValueError, OSError, DecimalException, RuntimeError, ImportError):
        print("Public close unavailable.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
