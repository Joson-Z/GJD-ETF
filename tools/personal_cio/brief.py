"""Deterministic local CIO report. Every render uses one frozen set of evidence."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from decimal import localcontext
import re

from .attribution import Attribution
from .ledger import fingerprint
from .market_feed import instant
from .models import CALC, dumps, require
from .risk import RiskReport
from .signal_receipts import ISSUES, SourceCheck, verify_sources
from .signals import Item, Signal, match_signals
from .stress import ScenarioResult
from .valuation import JournalReceipt, _check

SESSIONS = {"pre_open": "盘前", "intraday": "盘中", "post_close": "盘后"}
STATES = {"RED": "🔴 复核日", "GREY": "⚪ 未知日", "YELLOW": "🟡 观察日", "GREEN": "🟢 休战日"}
SOURCES = {"five_strategies": "五策略", "market_radar": "雷达", "price_alerts": "价格预警",
           "registered_plans": "登记计划", "fund_review": "场外复核"}
DIRECTIONS = {"exit": "退出", "reduce": "减仓", "watch": "观察", "risk": "风险", "add": "增持"}
STAGES = {"quote": "行情", "near": "临近复核线", "triggered": "已触发",
          "paper_settled": "纸面模拟结算", "actual_filled": "本人登记实际成交", "none": "无记录"}
RULES = {"symbol": "单一标的", "sector": "行业", "proxy": "代理集中度", "cash": "现金安全垫",
         "loss_budget": "风险预算", "exploration": "探索仓位"}
LEVELS = {"warning": "预警", "unknown": "未核", "breach": "越线", "ok": "正常",
          "not_applicable": "不适用", "none": "无记录"}
BLOCKS = {"restated_opening": "期初重述", "statement_mismatch": "账未对平", "unallocated": "归因有差额",
          "checkpoint_rebase": "期间重新锚定", "unknown_flow_timing": "资金进出时间未核",
          "nonpositive_opening": "期初基数无效", "depleted_base": "期末基数无效",
          "unverified_marks": "估值不全"}
CHECKLIST = "逐批核对份额类别、确认日、适用费率、赎回顺序及到账安排。"


@dataclass(frozen=True)
class RedemptionLot:
    symbol: str
    lot_id: str
    share_class: str
    confirmed_date: str
    holding_days: int
    short_holding: bool

    @property
    def text(self):
        note = "，短持费率待核" if self.short_holding else ""
        return (f"{self.symbol} · {self.lot_id} · 类别 {self.share_class} · "
                f"{self.confirmed_date} 确认 · 持有 {self.holding_days} 个自然日{note}")


@dataclass(frozen=True)
class BriefReport:
    status: str
    title: str
    session: str
    as_of: str
    cutoff_at: str
    snapshot_at: str
    snapshot_hash: str
    evidence_hash: str
    valid_until: str
    synthetic: bool
    include_amounts: bool
    action: str
    impact: str
    rules: str
    unknown_scope: tuple[str, ...]
    rule_changes: tuple[str, ...]
    risk_states: tuple[tuple[str, str], ...]
    items: tuple[Item, ...]
    open_items: tuple[Item, ...]
    new_events: tuple[Item, ...]
    expired_signals: tuple[Signal, ...]
    closed_signals: tuple[Signal, ...]
    filtered_count: int
    unregistered: tuple[str, ...]
    redemption_lots: tuple[RedemptionLot, ...]
    source_checks: tuple[SourceCheck, ...]
    journal_scope: str
    last_capture: JournalReceipt | None
    report_hash: str


def _integrity(obj, kind):
    require(isinstance(obj, kind), "wrong evidence type")
    payload = asdict(obj)
    digest = payload.pop("report_hash")
    require(fingerprint(dumps(payload)) == digest, "report integrity failure")


def _label(key):
    name, subject = key.split("/", 1)
    return RULES[name] + ("" if subject == "portfolio" else " " + subject)


def _time(stamp):
    return stamp[:10] + " " + stamp[11:19]


def _pct(value):
    return f"{value:.1%}" if value is not None else "待核"


def _move(value, full):
    if full:
        return f"{value:+.2f} 元"
    return "增加" if value > 0 else "减少" if value < 0 else "持平"


def stale_limit(stamp, hours):
    require(type(hours) is int and 0 < hours <= 24*365, "invalid freshness window")
    return (datetime.fromisoformat(instant(stamp)) + timedelta(hours=hours)).isoformat()


def _fresh_until(snap, hours, intraday_minutes):
    """A new run cannot renew old evidence. The clock is fixed to UTC+08:00."""
    require(type(intraday_minutes) is int and 1 <= intraday_minutes <= 24*60,
            "invalid intraday freshness window")
    bounds = [snap.cutoff_at, snap.as_of+"T23:59:59.999999+08:00"]
    short = []
    for p in snap.positions:
        if p.status != "OK" or p.valuation_tag == "LAGGED_QDII":
            continue
        bounds.append(p.quote_time or p.observed_at)
        if p.quote_time and p.quote_time[11:16] < "15:00":
            tick = datetime.fromisoformat(p.quote_time)
            short.append((tick+timedelta(minutes=intraday_minutes)).isoformat())
            short.append(snap.as_of+"T14:59:59.999999+08:00")
    return min([stale_limit(min(bounds), hours), *short])


def _unknown(snap, attr, risk, scenario, match, stale, session):
    if stale:
        yield "快照已过期，刷新行情和账本后重算"
    if attr.pre_close_opening:
        yield "、".join(attr.pre_close_opening) + " 期初缺收盘报价，核对归因基线"
    if session != "intraday":
        early = sorted({p.symbol for p in snap.positions if p.quote_time and p.quote_time[11:16] < "15:00"})
        if early:
            yield "、".join(early) + " 期末缺收盘报价，盘中价格不能替代收盘确认"
    for symbols, issue in ((snap.missing_symbols, "缺行情"), (snap.stale_symbols, "估值过期"),
                           (snap.review_required_symbols, "净值待复核")):
        if symbols:
            yield "、".join(symbols) + " " + issue + "，补核价格后重算净值与归因"
    gap = sorted(set(attr.unknown_symbols) - set(risk.exposure.unknown_values))
    if gap:
        yield "、".join(gap) + " 归因缺基准，核对期初估值"
    blockers = set(attr.blocked_by)
    if attr.accounting_status == "unexplained_diff":
        blockers.add("statement_mismatch")
    if blockers == {"unverified_marks"} and attr.unknown_symbols:
        blockers.clear()
    if blockers:
        yield "、".join(BLOCKS.get(b, "证据不全") for b in sorted(blockers)) + "，核对流水和对账单后重算"
    elif attr.accounting_status == "incomplete" and not attr.reference_only and not attr.unknown_symbols:
        yield "账本核对未完成，补齐两端确权记录"
    if not attr.reference_only and "statement_mismatch" not in blockers:
        missing = [label for label, ok in (("期初", attr.opening_verified),
                                           ("期末", attr.externally_verified)) if not ok]
        if missing:
            yield "、".join(missing) + "缺对账凭据，核对独立对账单后重算"
    gaps = {RULES[c.rule] for c in risk.checks if c.status == "unknown"
            and c.reason not in ("missing_denominator", "mapping_missing")}
    if gaps:
        yield "、".join(sorted(gaps)) + "未核，补齐规则或资产总值"
    for label, missing in (("行业", risk.exposure.unknown_sectors),
                           ("代理", risk.exposure.unknown_proxies),
                           ("汇率", [a.symbol for a in risk.exposure.assets if "unknown_fx" in a.issues])):
        if missing:
            yield "、".join(missing) + " 缺" + label + "映射，补齐后复核敞口"
    if risk.unknown and snap.valuation_complete and not gaps and not (
            risk.exposure.unknown_sectors or risk.exposure.unknown_proxies):
        yield "风险分母未核，补全资产总值"
    if scenario and not scenario.complete:
        yield "压力测试不全，补核 " + "、".join(scenario.unknown_symbols + scenario.unmatched_shocks)
    for s in match.expired_signals:
        yield f"{s.symbol} {SOURCES[s.source]}已过期（{_time(s.expires_at)}），更新后再判断"


def _lots(snapshot, risk, match):
    short = {c.subject for c in risk.checks if c.rule == "holding_days" and c.status == "advisory"}
    for p in snapshot.positions:
        if p.symbol in match.exit_symbols and p.asset_type in ("otc_fund", "qdii"):
            held = (date.fromisoformat(snapshot.as_of)-date.fromisoformat(p.confirmed_date)).days
            yield RedemptionLot(p.symbol, p.lot_id, p.share_class, p.confirmed_date, held, p.lot_id in short)


def _changes(states, previous, match):
    before = dict(previous.risk_states) if previous else {}
    for key, level in states:
        old = before.get(key, "none")
        if old != level and (old != "none" or level in ("breach", "warning")):
            yield f"{_label(key)} {LEVELS[old]}→{LEVELS[level]}"
    transitions = {uid: (old, new) for uid, old, new in match.transitions}
    for item in match.new_events:
        moves = {transitions[uid] for uid in item.signal_ids if uid in transitions}
        for old, new in sorted(moves):
            title = "、".join(item.symbols) + " " + SOURCES[item.members[0].source]
            yield title + (" 条件更新" if old == new else f" {STAGES[old]}→{STAGES[new]}")
    if previous:
        active = {s.signal_id: s for item in previous.open_items for s in item.members}
        for signal in match.expired_signals:
            if signal.signal_id in active:
                yield (signal.symbol + " " + SOURCES[signal.source] + " " +
                       STAGES[active[signal.signal_id].stage] + "→已过期")


def _describe(item):
    s = item.members[0]
    name = SOURCES[s.source]
    if len(item.members) > 1:
        name += f"（{len(item.members)} 套同向合并）"
    prefix = "、".join(item.symbols) + " " + name + "（" + s.signal_day + "）"
    if s.stage in ("paper_settled", "actual_filled"):
        return prefix + " · " + STAGES[s.stage]
    note = s.condition or (s.summary if s.source == "registered_plans" else None)
    detail = " · " + note if note else ""
    if s.stage == "triggered" and not item.review:
        detail += "，仅观察"
    return (f"{prefix} · {DIRECTIONS[s.direction]}{STAGES[s.stage]}{detail}"
            f"（{_time(item.expires_at)} 失效）")


def _action(status, risk, match, session, cutoff, full, reference):
    if status == "GREEN":
        return "估值及风险检查通过，无计划临近或触发。无需打开交易软件。"
    lines = []
    for c in risk.checks:
        if c.status not in ("breach", "warning"):
            continue
        text = _label(c.rule + "/" + c.subject) + LEVELS[c.status]
        if c.rule == "cash":
            text += f"，可用低于下限 {risk.cash_shortfall:.2f} 元" if full else "，可用低于下限"
        else:
            boundary = f"预警线 {_pct(c.warning)}，" if c.status == "warning" else ""
            text += f"（{_pct(c.actual)}，{boundary}上限 {_pct(c.limit)}）"
        lines.append(text)
    show = match.new_events if session == "intraday" else match.items
    if session == "intraday" and not show:
        lines.append("盘中无新增事件" + (f"，仍有 {len(match.open_items)} 项未决" if match.open_items else ""))
    lines.extend(_describe(i) for i in show if i.stage != "quote" or i in match.new_events)
    if risk.cooldown_review:
        lines.append("进入冷静期，计划外加仓先写反例或隔夜确认")
    if status == "RED":
        if risk.breaches:
            lines.append(f"依据 {_time(cutoff)} 快照，下次重算后失效")
        lines.append("由本人决定，系统不执行交易")
    elif status == "GREY":
        lines.append("先核对下列缺项，暂缓受影响的判断")
    elif reference:
        lines.append("等待官方净值更新后再核对")
    elif match.open_items:
        lines.append("出现新证据后再核对")
    return "。".join(lines) + "。"


def _impact(attr, risk, session, full):
    by_symbol = {c.symbol: c for c in attr.contributions}
    parts = []
    for symbol in attr.top_three:
        c = by_symbol[symbol]
        parts.append(symbol + (" 估算" if c.layer == "estimated" else " ") + _move(c.daily_pnl, full))
    if parts:
        parts = ["、".join(parts)]
        parts.append("其余可比项" + _move(attr.remaining_pnl, full))
        parts.append(f"前 {len(attr.top_three)} 项覆盖 " + _pct(attr.coverage))
    else:
        parts.append("可比项无变动" if not attr.unknown_symbols else "暂无可排行的变动")
    if attr.unknown_symbols:
        parts.append("覆盖率仅基于已估值可比项，不含缺失标的")
    if attr.cash_interest:
        parts.append("现金利息" + _move(attr.cash_interest, full))
    for g in risk.exposure.proxies:
        funds = [s for s in g.symbols if s != g.name]
        if len(funds) >= 2:
            parts.append("、".join(funds) + " 共用代理 " + g.name + "，合并看风险")
    for c in attr.contributions:
        if c.layer.startswith("lagged_"):
            parts.append(f"{c.symbol} QDII 沿用上一净值日 {c.nav_to or c.nav_from}，未计入今日已确认变动")
    if session == "post_close":
        changes = [r.symbol + " " + _move(r.difference, full) for r in attr.revisions if r.estimated_to_confirmed]
        if changes:
            parts.append("估算→确权 " + "、".join(changes) + "，差额不重复计入")
    return "。".join(parts) + "。"


def _rules(changes, risk, match, scenario, session, full, cutoff, checks):
    gaps = any(c.state != "ok" for c in checks)
    parts = list(changes) or ["已核范围无变化" if gaps else "规则无变化"]
    if match.unregistered:
        parts.append("、".join(match.unregistered) + " 计划未登记")
    gap = risk.cash_shortfall
    cash = "待核" if gap is None else "不足" if gap else "达标"
    budget = _pct(risk.budget_used)
    if full:
        cash += f"（扣除预留后可用 {risk.usable_cash:.2f} 元）"
        if risk.loss_budget is not None:
            budget += f"（含缓冲预算 {risk.loss_budget + risk.realized_buffer:.2f} 元）"
    parts.append(f"现金安全垫{cash}，风险预算占用{budget}")
    if scenario and scenario.complete:
        stress = f"模拟压力损失 {scenario.total_loss:.2f} 元" if full else (
            "模拟压力变动 " + _pct(scenario.scenario_return))
        parts.append(stress)
    next_times = [s.next_check or s.expires_at for i in match.open_items for s in i.members]
    when = {"pre_open": "盘中出现新证据时", "intraday": "盘后净值更新时",
            "post_close": "下一交易日盘前"}[session]
    if next_times:
        when = "现在" if min(next_times) <= cutoff else _time(min(next_times)) + " 前"
    if gaps:
        when = "先补核缺失来源" + ("，原计划" + when if next_times else "")
    parts.append("下次核对 · " + when)
    return "。".join(parts) + "。"


def build_brief(snapshot, attribution, risk, signals=(), *, scenario=None, registered_plans=(),
                session="post_close", cutoff_at=None, prior_open_items=(), previous=None,
                include_amounts=False, stale_after_hours=24, max_intraday_minutes=15, synthetic=False,
                signal_receipts=None, require_journal=False):
    """None selects the legacy rules-only API. CLI brief and trial always require external receipts."""
    _check(snapshot)
    _integrity(risk, RiskReport)
    _integrity(attribution, Attribution)
    require(attribution.closing_hash == snapshot.snapshot_hash
            and attribution.end == snapshot.as_of and attribution.end_cutoff == snapshot.cutoff_at,
            "attribution snapshot mismatch")
    require(isinstance(session, str) and session in SESSIONS, "unknown briefing session")
    cutoff = instant(cutoff_at if cutoff_at is not None else snapshot.cutoff_at)
    require(type(synthetic) is bool, "explicit exercise mode required")
    require(type(require_journal) is bool, "invalid journal verification mode")
    deadline = _fresh_until(snapshot, stale_after_hours, max_intraday_minutes)
    stale = cutoff > deadline
    if scenario is not None:
        _integrity(scenario, ScenarioResult)
        require(scenario.snapshot_hash == snapshot.snapshot_hash
                and scenario.risk_hash == risk.report_hash, "scenario evidence mismatch")
    if previous is not None:
        _integrity(previous, BriefReport)
        require(not prior_open_items and previous.cutoff_at <= cutoff and previous.synthetic == synthetic,
                "invalid previous report")
        prior_open_items = previous.open_items
    checks = ()
    prior_checks = previous.source_checks if previous else ()
    if signal_receipts is not None or prior_checks:
        checks, signals = verify_sources(
            signals, signal_receipts if signal_receipts is not None else (),
            as_of=snapshot.as_of, cutoff_at=cutoff, session=session, synthetic=synthetic,
            previous=prior_checks, max_intraday_minutes=max_intraday_minutes)
        deadline = min([deadline]+[c.valid_until for c in checks if c.state == "ok"])
    match = match_signals(snapshot, risk, signals, registered_plans=registered_plans,
                          prior_expired=previous.expired_signals if previous else (),
                          prior_closed=previous.closed_signals if previous else (),
                          prior_open_items=prior_open_items, cutoff_at=cutoff, include_amounts=include_amounts)
    states = tuple((c.rule+"/"+c.subject, c.status) for c in risk.checks if c.rule != "holding_days")
    changes = tuple(_changes(states, previous, match))
    scope = tuple(_unknown(snapshot, attribution, risk, scenario, match, stale, session))
    enforce = require_journal or (previous and previous.journal_scope != "legacy")
    journal_scope = "captured" if attribution.journal_captured else "missing" if enforce else "legacy"
    last_capture = previous.last_capture if previous else None
    if attribution.journal_captured:
        receipt = snapshot.journal_receipt
        if last_capture:
            require(receipt == last_capture or (receipt.cutoff_at > last_capture.cutoff_at
                    and receipt.event_count >= last_capture.event_count), "capture sequence conflict")
        last_capture = receipt
    if journal_scope == "missing":
        scope += ("缺少账本时点回执，不能确定当时可见的流水，暂缓账户归因",)
    scope += tuple(SOURCES[c.source]+ISSUES[c.state]+"，补核来源后重算"
                   for c in checks if c.state != "ok")
    reference = risk.reference_only or attribution.reference_only
    if risk.breaches or any(i.review for i in match.items):
        status, summary = "RED", "已触及边界，请本人复核"
    elif scope:
        status, summary = "GREY", "关键证据不全，先补核"
    elif risk.warnings or reference or changes or any(i.stage in ("near", "triggered") for i in match.items):
        status, summary = "YELLOW", "留意边界或状态变化"
    else:
        status, summary = "GREEN", "没有需要额外盯盘的变化"
    with localcontext(CALC):
        evidence = (attribution.report_hash, risk.report_hash, scenario.report_hash if scenario else None, checks)
        payload = dict(status=status, title=STATES[status]+"｜"+summary, session=session,
                       evidence_hash=fingerprint(dumps(evidence)),
                       as_of=snapshot.as_of, cutoff_at=cutoff, snapshot_at=snapshot.cutoff_at,
                       valid_until=min([deadline] + [i.expires_at for i in match.open_items]),
                       synthetic=synthetic,
                       snapshot_hash=snapshot.snapshot_hash, include_amounts=include_amounts,
                       action=_action(status, risk, match, session, snapshot.cutoff_at, include_amounts, reference),
                       impact=("待核对期初、期末及所用盘中账本回执。" if journal_scope == "missing"
                               else _impact(attribution, risk, session, include_amounts)),
                       rules=_rules(changes, risk, match, scenario, session, include_amounts, cutoff, checks),
                       source_checks=checks, journal_scope=journal_scope, last_capture=last_capture,
                       unknown_scope=scope, rule_changes=changes, risk_states=states,
                       items=match.items, open_items=match.open_items, new_events=match.new_events,
                       expired_signals=match.expired_signals, closed_signals=match.closed_signals,
                       filtered_count=match.filtered_count,
                       unregistered=match.unregistered, redemption_lots=tuple(_lots(snapshot, risk, match)))
    return BriefReport(**payload, report_hash=fingerprint(dumps(payload)))


def sections(brief):
    _integrity(brief, BriefReport)
    return (("现在要做什么", brief.action), ("谁影响了账户", brief.impact),
            ("哪条规则变了 · 下次什么时候看", brief.rules))


def carried_reviews(brief):
    """Keep outstanding evidence accessible without re-announcing it as an intraday event."""
    if brief.session == "intraday":
        for item in brief.open_items:
            if item.review and item not in brief.new_events:
                yield _describe(item)


def source_lines(brief):
    for row in brief.source_checks:
        label = SOURCES[row.source]
        if row.state != "ok":
            yield label + " · " + ISSUES[row.state]
            continue
        count = f"{row.row_count} 条" if row.row_count else "已核无事件"
        yield (f"{label} · {count} · {_time(row.updated_at)} 更新，"
               f"{_time(row.observed_at)} 收到，{_time(row.valid_until)} 失效")


def _markdown(text):
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return re.sub(r"([\\\[\]*_~|])", r"\\\1", text)


def render_markdown(brief):
    label = "合成演练 · " if brief.synthetic else ""
    lines = ["# " + brief.title, label + SESSIONS[brief.session] + " · 北京时间 " + _time(brief.cutoff_at)
             + " · 有效至 " + _time(brief.valid_until) + "，过期仅供回看"]
    for heading, body in sections(brief):
        lines.append("**" + heading + "**　" + _markdown(body))
    if brief.unknown_scope:
        lines.append("**未核范围**　" + _markdown("。".join(brief.unknown_scope)) + "。")
    carried = tuple(carried_reviews(brief))
    if carried:
        lines.append("**未决复核记录**　" + _markdown("。".join(carried)) + "。")
    if brief.redemption_lots:
        lines.append("**赎回前核对**　" + CHECKLIST + "\n\n" +
                     "\n".join("- " + lot.text for lot in brief.redemption_lots))
    if brief.source_checks:
        lines.append("**外部来源核对 · 匹配前**\n\n" + "\n".join("- "+s for s in source_lines(brief)))
    return "\n\n".join(lines)


def verify_narrative_invariance(deterministic_text, candidate_text, brief):
    """Until a semantic verifier exists, accept only line-ending / edge whitespace changes."""
    original = render_markdown(brief)
    return (deterministic_text == original and isinstance(candidate_text, str)
            and candidate_text.strip().replace("\r\n", "\n") == original)


def safe_narrative(candidate_text, brief):
    original = render_markdown(brief)
    return candidate_text if verify_narrative_invariance(original, candidate_text, brief) else original
