from __future__ import annotations

import argparse
import logging
import os
import re
import sqlite3
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path

from . import alerts, alerts_api, followup, market, nav, notices, policy, push, qq, quotes, report, rolling_units, southbound
from .watch import watch_lines
from .calendar import CalendarUnavailable, TradingCalendar
from .core import (CLOSE, PREMARKET, REPORT_WINDOWS, WINDOWS, Settings, at, connect, environment_file,
                   local_now, session_ends)

LOG = logging.getLogger("etf_monitor")
RECOVERY_WINDOW = timedelta(minutes=15)
PREFETCH_LEAD = timedelta(seconds=90)
CLOSE_RETRY_DELAY = timedelta(seconds=30)


def check_notices(settings: Settings, now: datetime) -> list[str]:
    with connect(settings.db_path) as db:
        coverage = notices.collect(db, now, settings.notice_days, settings.notice_pages)
        return coverage + ["政策：" + x for x in policy.collect(db, now, settings.notice_days, settings.notice_pages)]


def check_delivery_receipts(settings: Settings, client: push.PushPlus) -> None:
    with connect(settings.db_path) as db:
        push.reconcile(db, client)


def check_nav(settings: Settings, now: datetime) -> list[str]:
    with connect(settings.db_path) as db:
        db.executescript(nav.SCHEMA)
        return rolling_units.collect(db, settings, now) + nav.collect(db, nav.load(), now)


def check_units(settings: Settings, now: datetime) -> list[str]:
    with connect(settings.db_path) as db:
        return rolling_units.collect(db, settings, now)


def push_channel() -> str:
    channel = os.getenv("PUSH_CHANNEL", "pushplus")
    if channel not in {"pushplus", "qq"}:
        raise ValueError("PUSH_CHANNEL 须为 pushplus 或 qq")
    return channel


def due_slots(now: datetime, settle: int) -> list[str]:
    result = []
    for slot in WINDOWS:
        elapsed = now - at(now.date(), slot)
        if timedelta(seconds=settle) <= elapsed <= RECOVERY_WINDOW:
            result.append(slot)
    return result


def quote_period(day: date, slot: str, history: list[date]):
    if slot == PREMARKET:
        return history[0], CLOSE, history[1:]
    return day, slot, history[:-1]


def render_report(db, settings: Settings, day: date, slot: str, history: list[date], events,
                  review_days: int | None, coverage: list[str], issues: list[str], *,
                  stability=None, southbound_lines: list[str] | None = None) -> tuple[str, str]:
    quote_day, quote_slot, baseline = quote_period(day, slot, history)
    summary = market.summarize(db, settings, quote_day, quote_slot, baseline,
                               full_day=slot == PREMARKET)
    full_day = market.summarize(db, settings, day, CLOSE, baseline, full_day=True) if slot == CLOSE else None
    calendar = TradingCalendar(db, settings)
    extra = followup.anomaly_lines(db, settings, quote_day, quote_slot,
                                   [*summary.spikes, *(full_day.spikes if full_day else [])], calendar)
    extra += followup.candidate_lines(db, settings, quote_day, calendar, quote_slot)
    extra += nav.lines(db, settings, nav.load(), at(day, slot))
    title, body = report.render(day, slot, summary, events, review_days, coverage, issues,
                         previous_day=quote_day if slot == PREMARKET else None, full_day=full_day,
                         unit_lines=rolling_units.lines(db, calendar, at(day, slot)),
                         watch=[*watch_lines(db, settings, quote_day, quote_slot, baseline), '', *extra],
                         southbound_lines=southbound_lines)
    first, archive, _ = stability if stability is not None else policy.briefing(db, calendar, at(day, slot))
    content = "\n\n".join(section for section in ("\n".join(first), body, "\n".join(archive)) if section)
    return title, content


def generate_live(db, settings: Settings, provider, day: date, slot: str,
                  notice_job: Future, history: list[date], *, mode: str,
                  fallback: market.MarketProvider | None = None) -> tuple[str, str]:
    followup.initialize(db)
    db.executescript(nav.SCHEMA)
    quote_day, quote_slot, baseline = quote_period(day, slot, history)
    codes = (market.missing_codes(db, settings, session_ends(quote_day), settings.codes)
             if slot == PREMARKET else None)
    issues = market.collect(db, settings, provider, quote_day, quote_slot, baseline, codes, fallback=fallback)
    if slot != PREMARKET:
        retry_codes = market.missing_end_codes(db, settings, day, slot)
        if retry_codes and len(issues) < len(settings.codes):
            if slot == CLOSE:
                wait = (at(day, slot) + CLOSE_RETRY_DELAY - local_now()).total_seconds()
                if wait > 0:
                    time.sleep(wait)
            if len(retry_codes) <= settings.workers * 2 or (slot == CLOSE and not issues):
                issues = [issue for issue in issues if issue.split()[0] not in retry_codes]
                issues.extend(market.collect(db, settings, provider, day, slot, baseline, retry_codes,
                                             fallback=fallback))
    coverage = notice_job.result()
    southbound_lines = None
    if slot == PREMARKET and settings.southbound_watch:
        southbound_lines = southbound.lines(southbound.latest(history), settings.southbound_watch)
    if issues:
        LOG.warning("%s %s 行情采集异常 %s", day, slot, "、".join(issues))
    if coverage:
        LOG.warning("%s %s 公告覆盖受限 %s", day, slot, "、".join(coverage))
    with db:
        db.execute("BEGIN IMMEDIATE")
        events = report.available_events(db, day, slot, settings.notice_days, True, mode=mode)
        recent = db.execute("SELECT 1 FROM reports WHERE mode=? LIMIT 1", (mode,)).fetchone()
        cutoff = at(day, slot)
        stability = policy.briefing(db, TradingCalendar(db, settings), cutoff, mode=mode)
        title, content = render_report(db, settings, day, slot, history, events,
                                       None if recent else settings.notice_days, coverage, issues,
                                       stability=stability, southbound_lines=southbound_lines)
        if slot == CLOSE:
            window = market.summarize(db, settings, day, CLOSE, baseline)
            full = market.summarize(db, settings, day, CLOSE, baseline, full_day=True)
            followup.record_close(db, settings, day, baseline, [*window.spikes, *full.spikes])
        if not report.stored(db, day, slot, mode=mode):
            policy.mark_reported(db, stability[2], cutoff)
        if mode == "push" and push_channel() == "qq":
            from .outlook import attach
            content = attach(db, settings, day, slot, history, content)
        return report.persist(db, day, slot, local_now(), title, content, events, mode=mode)


def serve(db, settings: Settings) -> None:
    mode = os.getenv("MONITOR_MODE", "record")
    if mode not in {"record", "push"}:
        raise ValueError("MONITOR_MODE 须为 record 或 push")
    channel = push_channel()
    client = None
    if mode == "push":
        client = qq.QQBot.from_env(settings.db_path) if channel == "qq" else push.PushPlus.from_env()
        if channel == "qq":
            client.recipient()
    if client and channel == "pushplus" and not client.secret_key:
        LOG.warning("微信发送已开启，回执查询等候 PUSHPLUS_SECRET_KEY")

    alert_cfg = alerts.AlertConfig.from_env()
    alert_stop = threading.Event()
    alert_api_server = None
    alert_delivery_mode = (
        "qq" if (mode == "push" and channel == "qq" and alert_cfg.push_mode == "push") else "record"
    )
    alert_qq_client = qq.QQBot.from_env(settings.db_path) if (channel == "qq" and alert_delivery_mode == "qq") else None

    def _qq_bound() -> bool:
        try:
            bot = alert_qq_client or qq.QQBot.from_env(settings.db_path)
            bot.recipient()
            return True
        except Exception:
            return False

    alert_provider = quotes.make_quote_provider(alert_cfg.quote_provider) if (alert_cfg.enabled or alert_cfg.api_bind) else None
    if alert_cfg.api_bind and alert_provider is not None:
        if not alert_cfg.proxy_token:
            LOG.warning("ALERT_PROXY_TOKEN 未配置，价格预警 API 将拒绝所有请求")
        api_ctx = alerts_api.AlertsAPIContext(
            settings,
            alert_cfg,
            alert_provider,
            qq_bound_fn=_qq_bound,
            delivery_mode=alert_delivery_mode,
        )
        alert_api_server, _ = alerts_api.start_api_server(api_ctx)
    if alert_cfg.enabled and alert_provider is not None:
        threading.Thread(
            target=alerts.run_alert_loop,
            args=(settings, alert_cfg),
            kwargs={
                "delivery_mode": alert_delivery_mode,
                "sender_factory": (lambda: alert_qq_client) if alert_qq_client is not None else None,
                "stop_event": alert_stop,
                "provider": alert_provider,
            },
            name="price-alerts",
            daemon=True,
        ).start()

    provider = market.make_provider(settings.provider)
    fallback = market.make_provider(settings.fallback_provider) if settings.fallback_provider else None
    LOG.info("监测已启动｜%s｜%d 只 ETF｜%s", mode, len(settings.codes), "、".join(WINDOWS))
    prefetched: set[str] = set()
    completed: set[str] = set()
    calendar = TradingCalendar(db, settings)
    day = None
    next_reconcile = datetime.min
    next_calendar_check = datetime.min
    is_open = False
    history = []
    receipt_job = None
    nav_job = None
    next_nav_check = datetime.min
    with (ThreadPoolExecutor(max_workers=1) as notice_pool,
          ThreadPoolExecutor(max_workers=1) as receipt_pool,
          ThreadPoolExecutor(max_workers=1) as nav_pool):
        if not db.execute("SELECT 1 FROM reports WHERE mode=? LIMIT 1", (mode,)).fetchone():
            notice_pool.submit(check_notices, settings, local_now())
        while True:
            now = local_now()
            if day != now.date():
                day = now.date()
                prefetched.clear()
                completed.clear()
                next_calendar_check = datetime.min
            try:
                if nav_job is not None and nav_job.done():
                    finished, nav_job = nav_job, None
                    errors = finished.result()
                    if errors:
                        LOG.warning('份额或官方净值采集受限｜%s', '、'.join(errors))
                if nav_job is None and now >= next_nav_check:
                    job = check_nav if now.hour >= 20 or now.hour < 9 else check_units
                    nav_job = nav_pool.submit(job, settings, now)
                    next_nav_check = now + timedelta(hours=1)
                if now >= next_calendar_check:
                    calendar = TradingCalendar(db, settings)
                    is_open = calendar.is_open(day)
                    history = calendar.previous(day, settings.history_days + 1) if is_open else []
                    next_calendar_check = now + timedelta(hours=6)
                if is_open:
                    for slot in WINDOWS:
                        if (slot not in prefetched and slot not in completed
                                and at(day, slot) - PREFETCH_LEAD <= now < at(day, slot)
                                and not report.stored(db, day, slot, mode=mode)):
                            notice_pool.submit(check_notices, settings, now)
                            prefetched.add(slot)
                    for slot in due_slots(now, settings.settle_seconds):
                        if slot in completed:
                            continue
                        existing = report.stored(db, day, slot, mode=mode)
                        if existing:
                            title, content = existing
                        else:
                            job = notice_pool.submit(check_notices, settings, now)
                            title, content = generate_live(db, settings, provider, day, slot, job, history,
                                                           mode=mode, fallback=fallback)
                            LOG.info("%s\n%s", title, content)
                        if client:
                            state = push.send(db, client, day, slot, title, content)
                            LOG.info("%s 推送状态 %s", title, state)
                        completed.add(slot)
                if receipt_job is not None and receipt_job.done():
                    finished, receipt_job = receipt_job, None
                    finished.result()
                if client and channel == "pushplus" and client.secret_key and receipt_job is None and now >= next_reconcile:
                    receipt_job = receipt_pool.submit(check_delivery_receipts, settings, client)
                    next_reconcile = now + timedelta(seconds=90)
            except CalendarUnavailable as exc:
                LOG.warning("%s", exc)
                next_calendar_check = now + timedelta(minutes=10)
                is_open = False
            except (OSError, sqlite3.Error) as exc:
                LOG.warning("监测任务稍后重试 (%s)", type(exc).__name__)
                time.sleep(15)
            time.sleep(2 if is_open and any(abs(now - at(day, slot)) <= PREFETCH_LEAD
                                             for slot in WINDOWS) else 10)
    alert_stop.set()
    if alert_api_server is not None:
        alert_api_server.shutdown()


def preview(db, settings: Settings, day: date, slots: list[str], fetch_market: bool,
            fetch_notices: bool, replay: bool, *, fetch_southbound: bool = False) -> str:
    now = local_now()
    if day > now.date() or (day == now.date() and any(at(day, slot) > now for slot in slots)):
        raise ValueError("简报时点还未到达")
    calendar = TradingCalendar(db, settings)
    if not calendar.is_open(day):
        raise ValueError(f"{day.isoformat()} 为休市日")
    history = calendar.previous(day, settings.history_days + 1)
    coverage = (notices.collect(db, now, settings.notice_days, settings.notice_pages, through=day)
                if fetch_notices else ["预览未刷新公告"])
    if fetch_notices:
        coverage += ["政策：" + x for x in policy.collect(db, now, settings.notice_days, settings.notice_pages,
                                                          through=day)]
    issues = []
    if fetch_market:
        quote_day, quote_slot, baseline = quote_period(day, slots[-1], history)
        if PREMARKET in slots and len(slots) > 1:
            baseline = history
        fallback = market.make_provider(settings.fallback_provider) if settings.fallback_provider else None
        issues = market.collect(db, settings, market.make_provider(settings.provider), quote_day, quote_slot,
                                baseline, fallback=fallback)
        if issues:
            LOG.warning("行情采集异常 %s", "、".join(issues))
    output = []
    reported = set()
    emitted = set()
    for index, slot in enumerate(slots):
        existing = report.stored(db, day, slot)
        refresh_southbound = slot == PREMARKET and fetch_southbound
        if existing and not fetch_market and not fetch_notices and not replay and not refresh_southbound:
            title, content = existing
        else:
            events = [event for event in report.available_events(db, day, slot, settings.notice_days,
                                                                 day == now.date())
                      if event["event_id"] not in reported]
            reported.update(event["event_id"] for event in events)
            stability = policy.briefing(db, calendar, at(day, slot), emitted=emitted)
            emitted.update(stability[2])
            southbound_lines = None
            if slot == PREMARKET and settings.southbound_watch:
                southbound_lines = (southbound.lines(southbound.latest(history), settings.southbound_watch)
                                    if refresh_southbound else ["预览未刷新港交所盘后数据。"])
            title, content = render_report(db, settings, day, slot, history, events,
                                           settings.notice_days if index == 0 else None, coverage, issues,
                                           stability=stability, southbound_lines=southbound_lines)
        formatted = []
        for line in content.splitlines():
            if line in {"机构披露", "ETF 五分钟异动", "上一交易日 ETF 五分钟异动", "全天 ETF 五分钟重点",
                        southbound.HEADING}:
                formatted.append(f"### {line}\n")
            elif line.startswith("• "):
                formatted.append("- " + line[2:])
            elif line.startswith("港交所盘后原始数据 · "):
                formatted.append(re.sub(r" · (https://\S+)$", r" · [港交所数据](\1)", line))
            else:
                formatted.append(re.sub(r" · (https://\S+)$", r" · [公告原文](\1)", line))
        output.append(f"## {title}\n\n" + "  \n".join(formatted).replace("  \n  \n", "\n\n"))
    return "\n\n".join(output) + "\n"


def options() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="沪深 ETF 动向监测和定时简报")
    parser.add_argument("--config", default=os.getenv("MONITOR_CONFIG", "monitor.toml"))
    parser.add_argument("--db", default=os.getenv("MONITOR_DB", "data/monitor.sqlite"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve", help="按交易日运行监测")
    commands.add_parser("collect-nav", help="采集已确认代码的基金官方净值，结果在后续简报展示")
    capture = commands.add_parser("collect-stability", help="补采稳市政策和交易所份额")
    capture.add_argument("--through", type=date.fromisoformat, default=None)
    capture.add_argument("--lookback", type=int, default=None)
    capture.add_argument("--units-date", type=date.fromisoformat, action="append")
    capture.add_argument("--snapshot", type=Path, help="导出政策及份额证据，供离线复现")
    snapshot = commands.add_parser("stability-preview", help="按指定截止时间生成稳市简报，不发送")
    snapshot.add_argument("--as-of", type=datetime.fromisoformat, required=True)
    snapshot.add_argument("--event-day", type=date.fromisoformat)
    snapshot.add_argument("--previous-as-of", type=datetime.fromisoformat)
    snapshot.add_argument("--reconstruct", action="store_true", help="用官网明确的发布时间复盘后补采政策")
    snapshot.add_argument("--snapshot", type=Path, help="使用导出的公开证据，隔离线上缓存")
    snapshot.add_argument("--output", type=Path)
    for command in ("preview", "replay"):
        sub = commands.add_parser(command, help="预览单份简报" if command == "preview" else "回放五个时点")
        sub.add_argument("--date", type=date.fromisoformat, required=True)
        if command == "preview":
            sub.add_argument("--slot", choices=REPORT_WINDOWS, required=True)
        sub.add_argument("--collect", action="store_true", help="先获取目标交易日及历史行情")
        sub.add_argument("--check-notices", action="store_true", help="检查机构官网")
        sub.add_argument("--check-southbound", action="store_true", help="盘前简报从港交所刷新南向盘后数据")
        sub.add_argument("--output", type=Path)
    commands.add_parser("test-wechat", help="发送一条个人微信测试消息")
    commands.add_parser("test-qq", help="向已绑定的 QQ 单聊发送一条主动测试消息")
    pairing = commands.add_parser("qq-pair", help="从 QQ 单聊接收验证码并绑定接收账号")
    pairing.add_argument("--code", required=True)
    pairing.add_argument("--seconds", type=int, default=300)
    status = commands.add_parser("delivery-status", help="查看推送记录")
    status.add_argument("--refresh", action="store_true", help="通过 PushPlus 更新回执状态")
    for name in ("retry-wechat", "retry-qq"):
        retry = commands.add_parser(name, help="核对投递结果后重试指定简报")
        retry.add_argument("--date", type=date.fromisoformat, required=True)
        retry.add_argument("--slot", choices=REPORT_WINDOWS, required=True)
        retry.add_argument("--confirmed-not-sent", action="store_true",
                           help="仅在已人工核实未知状态的消息未送达时使用")
    holding = commands.add_parser("import-holdings", help="导入基金定期报告中的已核验期末持仓")
    holding.add_argument("file")
    commands.add_parser("alert-status", help="查看价格预警规则与最近触发记录")
    return parser.parse_args()


def main() -> int:
    environment_file()
    args = options()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        settings = Settings.load(args.config, args.db)
        with connect(settings.db_path) as db:
            followup.initialize(db)
            db.executescript(nav.SCHEMA)
            if args.command == "serve":
                serve(db, settings)
            elif args.command == "collect-stability":
                now = local_now()
                days = args.lookback if args.lookback is not None else settings.notice_days
                if days < 0:
                    raise ValueError("回溯天数不能为负")
                errors = policy.collect(db, now, days, settings.notice_pages, through=args.through)
                errors += rolling_units.collect(db, settings, now, dates=args.units_date)
                if args.snapshot:
                    policy.export_snapshot(db, args.snapshot, errors)
                for error in errors:
                    LOG.warning("%s", error)
                print(f"稳市补采完成｜{len(errors)} 项覆盖限制")
                return int(bool(errors))
            elif args.command == "stability-preview":
                content = policy.preview(db, settings, args.as_of, event_day=args.event_day,
                                         previous=args.previous_as_of, reconstruct=args.reconstruct,
                                         snapshot=args.snapshot)
                if args.output:
                    args.output.parent.mkdir(parents=True, exist_ok=True)
                    args.output.write_text(content, encoding="utf-8")
                else:
                    print(content, end="")
            elif args.command == "collect-nav":
                errors = nav.collect(db, nav.load(), local_now())
                for error in errors:
                    LOG.warning('%s', error)
                print(f"官方净值采集完成｜失败 {len(errors)} 项；代码或来源为空的基金跳过")
                return 1 if errors else 0
            elif args.command in {"preview", "replay"}:
                replay = args.command == "replay"
                slots = list(WINDOWS) if replay else [args.slot]
                content = preview(db, settings, args.date, slots, args.collect, args.check_notices, replay,
                                  fetch_southbound=args.check_southbound)
                if args.output:
                    args.output.parent.mkdir(parents=True, exist_ok=True)
                    args.output.write_text(content, encoding="utf-8")
                    print(args.output.resolve())
                else:
                    print(content, end="")
            elif args.command == "import-holdings":
                print(f"已读取 {notices.import_holding(db, args.file, local_now())} 条期末持仓")
            elif args.command == "qq-pair":
                qq.QQBot.from_env(settings.db_path).pair(args.code, args.seconds)
                print("QQ 接收账号已绑定。")
            elif args.command in {"test-wechat", "test-qq"}:
                is_qq = args.command == "test-qq"
                client = qq.QQBot.from_env(settings.db_path) if is_qq else push.PushPlus.from_env()
                if is_qq:
                    client.recipient()
                name = "QQ" if is_qq else "微信"
                now = local_now()
                key = f"测试 {now:%H:%M:%S.%f}"
                title = f"国家队 ETF 简报｜{name}测试 {now:%Y-%m-%d %H:%M:%S.%f}"
                state = push.send(db, client, now.date(), key, title,
                                  f"这是一条{name}测试消息。请确认此条简报可读。")
                print(f"{now.date()} {key}｜{state}")
                return 0 if state == "accepted" else 1
            elif args.command in {"retry-wechat", "retry-qq"}:
                client = qq.QQBot.from_env(settings.db_path) if args.command == "retry-qq" else push.PushPlus.from_env()
                state = push.retry(db, client, args.date, args.slot, args.confirmed_not_sent)
                print(state)
                return 0 if state in {"accepted", "delivered"} else 1
            elif args.command == "delivery-status":
                if args.refresh and push_channel() == "pushplus":
                    push.reconcile(db, push.PushPlus.from_env(), force=True)
                rows = db.execute("SELECT day, slot, channel, state, short_code, detail FROM deliveries "
                                  "ORDER BY day DESC, updated_at DESC LIMIT 20").fetchall()
                for row in rows:
                    print("｜".join(str(value) for value in row if value is not None))
                if not rows:
                    print("暂无发送记录")
            elif args.command == "alert-status":
                rules, events = alerts.list_rules_and_events(db)
                print(f"预警规则 {len(rules)} 条，最近事件 {len(events)} 条")
                for rule in rules:
                    print(f"RULE #{rule['id']} {rule['code']} {rule['name']}｜{rule['condition_text']}｜{rule['frequency_text']}｜{rule['display_status']}")
                for ev in events[:10]:
                    print(f"EVENT #{ev['id']} {ev['code']} {ev['quote_price']} ({ev['quote_time']})｜{ev['state_label']}｜{ev['detail'] or ''}")
    except (OSError, ValueError, KeyError, RuntimeError, sqlite3.Error) as exc:
        LOG.error("%s", exc)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
