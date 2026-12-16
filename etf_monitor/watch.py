"""Personal holding directions and drawdown watch using domestic ETF prices."""
from .core import CLOSE, at, session_ends


def load_holdings():
    import tomllib
    from pathlib import Path

    path = Path("holdings.toml")
    if not path.exists():
        return {}
    with path.open("rb") as handle:
        funds = tomllib.load(handle).get("funds", [])
    groups = {}
    for fund in funds:
        if fund.get("proxy") and fund.get("name"):
            groups.setdefault(fund["proxy"], []).append(fund["name"])
    return {group: "、".join(names) for group, names in groups.items()}


HOLDINGS = load_holdings()


def watch_lines(db, settings, day, slot, history):
    end = max(t for t in session_ends(day) if t <= at(day, slot))
    closes = [at(d, CLOSE).isoformat() for d in sorted(history)]
    times = [*closes, end.isoformat()]
    rows = db.execute(
        "SELECT code, ended, close FROM bars WHERE provider IN (?,?) AND ended IN ("
        + ",".join("?" for _ in times) + ") ORDER BY provider=?",
        (settings.provider, settings.fallback_provider, *times, settings.provider),
    )
    prices = {(r["code"], r["ended"]): r["close"] for r in rows}
    lines = ["持仓方向｜境内代表 ETF 较昨收（海外含汇率及折溢价）"]
    candidates = []
    eligible = 0
    for group, codes in settings.groups.items():
        code = codes[0]
        current = prices.get((code, times[-1]))
        past = [prices.get((code, t)) for t in closes]
        daily = None
        if current and past and past[-1]:
            daily = current / past[-1] - 1
        if group in HOLDINGS:
            change = "行情不足" if daily is None else f"{daily:+.2%}"
            lines.append(f"• {HOLDINGS[group]}｜{code} {change}")
        if daily is None or len(past) != settings.history_days or not all(past):
            continue
        eligible += 1
        drawdown = current / max(past) - 1
        if drawdown <= -0.05:
            candidates.append((drawdown, group, code, daily))
    lines.append(f"回撤观察｜距前 {settings.history_days} 日最高收盘价 ≥5% 的跌幅，"
                 f"可比 {eligible}/{len(settings.groups)} 组")
    for drawdown, group, code, daily in sorted(candidates)[:3]:
        signal = "当日反弹" if daily > 0 else "尚未反弹"
        lines.append(f"• {group} {code}｜距高点 {drawdown:.2%}｜较昨收 {daily:+.2%}（{signal}）")
    if not candidates:
        lines.append("可比样本中暂无达标方向。" if eligible else "历史或当期行情不足。")
    return lines
