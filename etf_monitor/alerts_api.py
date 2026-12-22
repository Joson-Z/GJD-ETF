from __future__ import annotations

import hmac
import json
import logging
import re
import threading
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable
from urllib.parse import parse_qs, urlsplit

from .alerts import (
    AlertConfig,
    DuplicateRuleError,
    RuleNotFoundError,
    create_rule,
    delete_rule,
    describe_condition,
    get_runtime,
    initialize,
    list_rules_and_events,
    update_rule,
)
from .core import Settings, connect, local_now
from .quotes import (
    QuoteError,
    QuoteProvider,
    UnsupportedSecurityError,
    classify_security,
    format_price,
    make_quote_provider,
)

LOG = logging.getLogger("etf_monitor.alerts_api")

API_PREFIX = "/guanchao/api/alerts"
RULE_ID_RE = re.compile(r"^/guanchao/api/alerts/([0-9]+)$")
MAX_BODY_BYTES = 16384


def _parse_bind(bind: str) -> tuple[str, int]:
    host, _, port_str = bind.rpartition(":")
    if not host or not port_str.isdigit():
        raise ValueError("ALERT_API_BIND 须为 host:port 格式，例如 127.0.0.1:8788")
    return host, int(port_str)


class AlertsAPIContext:
    def __init__(
        self,
        settings: Settings,
        config: AlertConfig,
        provider: QuoteProvider,
        *,
        qq_bound_fn: Callable[[], bool],
        delivery_mode: str,
        now_fn: Callable[[], datetime] = local_now,
    ):
        self.settings = settings
        self.config = config
        self.provider = provider
        self.qq_bound_fn = qq_bound_fn
        self.delivery_mode = delivery_mode
        self.now_fn = now_fn


def make_handler(ctx: AlertsAPIContext) -> type[BaseHTTPRequestHandler]:
    class AlertsHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args) -> None:
            LOG.debug("alerts-api " + format, *args)

        def _send_json(self, status: int, payload: dict[str, object]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(raw)
            self.close_connection = True

        def _drain_body(self) -> None:
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            if 0 < length <= MAX_BODY_BYTES:
                self.rfile.read(length)

        def _check_proxy_auth(self) -> bool:
            # Fail-closed: empty proxy token rejects all requests (P0-3)
            if not ctx.config.proxy_token:
                self._drain_body()
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "未配置内部代理认证令牌，拒绝访问"})
                return False
            provided = self.headers.get("X-Internal-Proxy-Token", "")
            if not hmac.compare_digest(provided, ctx.config.proxy_token):
                self._drain_body()
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "未通过认证，禁止匿名访问"})
                return False
            return True

        def _check_write_security(self) -> bool:
            if not self._check_proxy_auth():
                return False
            if not ctx.config.enabled:
                self._drain_body()
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "价格预警服务已停用，当前仅保留只读查询，禁止新增、修改或删除"},
                )
                return False
            if self.headers.get("X-Guanchao-Action") != "1":
                self._drain_body()
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "缺少同源操作校验头"})
                return False
            sec_fetch = self.headers.get("Sec-Fetch-Site")
            if sec_fetch and sec_fetch != "same-origin":
                self._drain_body()
                self._send_json(HTTPStatus.FORBIDDEN, {"error": "拒绝跨站提交"})
                return False
            origin = self.headers.get("Origin")
            if origin and ctx.config.allowed_origins:
                if origin.rstrip("/") not in ctx.config.allowed_origins:
                    self._drain_body()
                    self._send_json(HTTPStatus.FORBIDDEN, {"error": "请求来源不在允许列表"})
                    return False
            return True

        def _read_json(self) -> dict[str, object] | None:
            ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ctype != "application/json":
                self._send_json(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "请求须使用 application/json"})
                return None
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "无效的 Content-Length"})
                return None
            if length <= 0 or length > MAX_BODY_BYTES:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "请求体为空或超出长度限制"})
                return None
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "JSON 格式无效"})
                return None
            if not isinstance(data, dict):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "请求体须为 JSON 对象"})
                return None
            return data

        def do_GET(self) -> None:
            if not self._check_proxy_auth():
                return
            parsed = urlsplit(self.path)
            path = parsed.path.rstrip("/")
            if path == API_PREFIX:
                self._handle_list()
            elif path == f"{API_PREFIX}/lookup":
                qs = parse_qs(parsed.query)
                code = (qs.get("code") or [""])[0]
                self._handle_lookup(code)
            else:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "接口不存在"})

        def do_POST(self) -> None:
            if not self._check_write_security():
                return
            path = urlsplit(self.path).path.rstrip("/")
            if path != API_PREFIX:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "接口不存在"})
                return
            body = self._read_json()
            if body is None:
                return
            self._handle_create(body)

        def do_PATCH(self) -> None:
            if not self._check_write_security():
                return
            path = urlsplit(self.path).path.rstrip("/")
            match = RULE_ID_RE.fullmatch(path)
            if not match:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "接口不存在"})
                return
            body = self._read_json()
            if body is None:
                return
            self._handle_update(int(match.group(1)), body)

        def do_DELETE(self) -> None:
            if not self._check_write_security():
                return
            path = urlsplit(self.path).path.rstrip("/")
            match = RULE_ID_RE.fullmatch(path)
            if not match:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "接口不存在"})
                return
            self._handle_delete(int(match.group(1)))

        def _service_status(self, runtime: dict[str, object], now: datetime) -> dict[str, object]:
            rt = runtime.get("status") if isinstance(runtime.get("status"), dict) else {}
            qq_bound = False
            try:
                qq_bound = bool(ctx.qq_bound_fn())
            except Exception:
                qq_bound = False
            hb_raw = rt.get("heartbeat_at") or rt.get("checked_at")
            hb_age: float | None = None
            monitor_alive = False
            if ctx.config.enabled and isinstance(hb_raw, str) and hb_raw:
                try:
                    hb_dt = datetime.fromisoformat(hb_raw)
                    hb_age = max(0.0, (now - hb_dt).total_seconds())
                    max_hb = max(30, ctx.config.poll_seconds * 3)
                    monitor_alive = hb_age <= max_hb
                except ValueError:
                    monitor_alive = False
            qq_ready = bool(ctx.config.enabled and ctx.delivery_mode == "qq" and qq_bound and monitor_alive)
            if not ctx.config.enabled:
                monitoring_open = False
                calendar_ok = True
                calendar_reason = "价格预警已停用"
                quote_ok = True
                quote_reason = ""
                code_states: dict[str, dict[str, object]] = {}
            else:
                monitoring_open = bool(rt.get("monitoring_open", False)) and monitor_alive
                calendar_ok = bool(rt.get("calendar_ok", True))
                calendar_reason = str(rt.get("calendar_reason", ""))
                quote_ok = bool(rt.get("quote_ok", True))
                quote_reason = str(rt.get("quote_reason", ""))
                code_states = rt.get("code_states") if isinstance(rt.get("code_states"), dict) else {}
            return {
                "enabled": ctx.config.enabled,
                "writes_enabled": ctx.config.enabled,
                "delivery_mode": ctx.delivery_mode,
                "qq_bound": qq_bound,
                "monitor_alive": monitor_alive,
                "heartbeat_at": hb_raw,
                "heartbeat_age_seconds": round(hb_age, 1) if hb_age is not None else None,
                "qq_alert_active": qq_ready,
                "poll_seconds": ctx.config.poll_seconds,
                "last_check_at": rt.get("checked_at"),
                "monitoring_open": monitoring_open,
                "calendar_ok": calendar_ok,
                "calendar_reason": calendar_reason,
                "quote_ok": quote_ok,
                "quote_reason": quote_reason,
                "code_states": code_states,
            }

        def _handle_list(self) -> None:
            now = ctx.now_fn()
            with connect(ctx.settings.db_path) as db:
                initialize(db, now=now)
                runtime = get_runtime(db)
                svc = self._service_status(runtime, now)
                rules, events = list_rules_and_events(
                    db,
                    today=now.date(),
                    monitoring_open=bool(svc["monitoring_open"]),
                    quote_delayed=(not bool(svc["quote_ok"]) and not svc["code_states"]),
                    code_states=svc["code_states"],
                    delivery_mode=ctx.delivery_mode,
                    service_disabled=not bool(svc["enabled"]),
                    monitor_offline=bool(svc["enabled"]) and not bool(svc["monitor_alive"]),
                )
            self._send_json(HTTPStatus.OK, {
                "service": svc,
                "rules": rules,
                "events": events,
            })

        def _handle_lookup(self, code: str) -> None:
            if not ctx.config.enabled:
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "价格预警服务已停用，当前仅保留只读查询"},
                )
                return
            try:
                meta = classify_security(code)
            except UnsupportedSecurityError as exc:
                payload: dict[str, object] = {"error": str(exc)}
                if exc.suggestion:
                    payload["suggestion"] = exc.suggestion
                self._send_json(HTTPStatus.BAD_REQUEST, payload)
                return
            try:
                snaps = ctx.provider.fetch_snapshots([meta.code], now=ctx.now_fn())
            except QuoteError as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"error": f"实时行情暂不可用：{exc}"})
                return
            snap = snaps.get(meta.code)
            if snap is None or not snap.name:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"未查到有效场内证券 {meta.code}"})
                return
            self._send_json(HTTPStatus.OK, {
                "security": {
                    "code": snap.code,
                    "market": snap.market,
                    "name": snap.name,
                    "kind": snap.kind,
                    "kind_label": "场内 ETF" if snap.kind == "etf" else "A 股个股",
                    "decimals": snap.decimals,
                    "last_price": format_price(snap.last_price, snap.decimals) if snap.last_price > 0 else None,
                    "last_price_int": snap.last_price,
                    "prev_close": format_price(snap.prev_close, snap.decimals) if snap.prev_close > 0 else None,
                    "quote_time": snap.quote_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "status": snap.status,
                    "source": snap.source,
                }
            })

        def _handle_create(self, body: dict[str, object]) -> None:
            code = str(body.get("code", "")).strip()
            direction = str(body.get("direction", "")).strip()
            target_price = body.get("target_price")
            frequency = str(body.get("frequency", "daily")).strip()
            expires_on = body.get("expires_on")
            note = str(body.get("note", "")).strip()
            try:
                meta = classify_security(code)
                snaps = ctx.provider.fetch_snapshots([meta.code], now=ctx.now_fn())
                snap = snaps.get(meta.code)
                if snap is None or not snap.name:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"服务端未能核验证券 {meta.code}"})
                    return
                req_push_auth = body.get("push_authorized", True)
                allow_push = (ctx.delivery_mode == "qq") and bool(req_push_auth)
                with connect(ctx.settings.db_path) as db:
                    rule = create_rule(
                        db,
                        code=meta.code,
                        name=snap.name,
                        direction=direction,
                        target_price=str(target_price if target_price is not None else ""),
                        frequency=frequency,
                        expires_on=None if expires_on is None else str(expires_on),
                        note=note,
                        push_authorized=allow_push,
                        now=ctx.now_fn(),
                    )
            except UnsupportedSecurityError as exc:
                payload: dict[str, object] = {"error": str(exc)}
                if exc.suggestion:
                    payload["suggestion"] = exc.suggestion
                self._send_json(HTTPStatus.BAD_REQUEST, payload)
                return
            except DuplicateRuleError as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)})
                return
            except QuoteError as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"error": f"证券核验失败：{exc}"})
                return
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return

            immediate = False
            if snap.last_price > 0:
                target_int = int(rule["target_price_int"])
                immediate = (
                    (direction == "lte" and snap.last_price <= target_int)
                    or (direction == "gte" and snap.last_price >= target_int)
                )
            self._send_json(HTTPStatus.CREATED, {
                "rule": rule,
                "condition_text": describe_condition(direction, int(rule["target_price_int"]), meta.decimals),
                "already_met": immediate,
                "warning": "当前最新价已满足条件，下一笔有效交易行情可能立即触发提醒。" if immediate else "",
            })

        def _handle_update(self, rule_id: int, body: dict[str, object]) -> None:
            action = None if "action" not in body else str(body["action"])
            if action == "authorize_push" and ctx.delivery_mode != "qq":
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "当前为仅记录模式，禁止提前授权正式 QQ 推送"},
                )
                return
            try:
                with connect(ctx.settings.db_path) as db:
                    rule = update_rule(
                        db,
                        rule_id,
                        direction=None if "direction" not in body else str(body["direction"]),
                        target_price=None if "target_price" not in body else str(body["target_price"]),
                        frequency=None if "frequency" not in body else str(body["frequency"]),
                        expires_on=body["expires_on"] if "expires_on" in body else ...,
                        note=None if "note" not in body else str(body["note"]),
                        action=action,
                        now=ctx.now_fn(),
                    )
            except RuleNotFoundError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
                return
            except DuplicateRuleError as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)})
                return
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.OK, {
                "rule": rule,
                "notice": "已更新价格或方向，规则版本已升级并重新计次。" if rule.get("recounted") else "",
            })

        def _handle_delete(self, rule_id: int) -> None:
            try:
                with connect(ctx.settings.db_path) as db:
                    delete_rule(db, rule_id, now=ctx.now_fn())
            except RuleNotFoundError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.OK, {"deleted": rule_id})

    return AlertsHandler


def start_api_server(
    ctx: AlertsAPIContext,
) -> tuple[ThreadingHTTPServer, threading.Thread]:
    host, port = _parse_bind(ctx.config.api_bind)
    server = ThreadingHTTPServer((host, port), make_handler(ctx))
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, name="alerts-api", daemon=True)
    thread.start()
    LOG.info("价格预警接口已监听 %s:%d", host, port)
    return server, thread
