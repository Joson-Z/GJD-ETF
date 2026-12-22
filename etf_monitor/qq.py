from __future__ import annotations

import json
import os
import re
import time
import unicodedata
from pathlib import Path
from threading import Lock
from urllib.parse import urlsplit

from .push import PushError, Rejected
from .southbound import HEADING as SOUTHBOUND_HEADING

BASE = "https://api.bot.qq.com"
USER_ID = re.compile(r"[A-Za-z0-9_-]{16,128}")
PAIR_CODE = re.compile(r"ETF-[0-9A-F]{8}")
ASYNC_ACCEPTED = {304023, 304024}

REPORT_HEADINGS = {
    SOUTHBOUND_HEADING,
    "机构披露", "历史重仓ETF份额观察", "最近可核验持仓", "持仓方向", "持仓净值核对", "回撤观察", "回撤候选连续跟踪",
    "异动后续走势", "ETF 五分钟异动", "上一交易日 ETF 五分钟异动", "全天 ETF 五分钟重点",
    "稳市踪迹", "稳市证据归档",
}


def format_report(content: str) -> str:
    lines = []
    hidden_section = False
    for line in content.splitlines():
        heading, separator, detail = line.partition("｜")
        if heading in REPORT_HEADINGS:
            hidden_section = heading in {"持仓方向", "持仓净值核对", "异动后续走势", "稳市证据归档"}
            if hidden_section:
                continue
            if lines and lines[-1]:
                lines.append("")
            lines.append(f"【{heading}】")
            if separator:
                lines.append(detail)
        elif hidden_section:
            continue
        elif line.startswith(("公告覆盖受限", "行情缺失时段数", "窗口末线暂缺", "行情采集异常")):
            lines.append("⚠ " + line)
        elif line.endswith(("｜价格上涨", "｜价格下跌")):
            lines.append(line.replace("｜价格上涨", "｜↑ 上涨").replace("｜价格下跌", "｜↓ 下跌"))
        else:
            lines.append(line)
    return "\n".join(lines)


class QQBot:
    channel = "qq"

    def __init__(self, app_id: str, app_secret: str, recipient_file: Path, *, show_links: bool = False):
        if not app_id.isascii() or not app_id.isdecimal() or not app_secret:
            raise PushError("请配置 QQ_APP_ID 和 QQ_APP_SECRET")
        self.app_id = app_id
        self.app_secret = app_secret
        self.recipient_file = recipient_file
        self.show_links = show_links
        self.token = ""
        self.expires = 0.0
        self._auth_lock = Lock()

    @classmethod
    def from_env(cls, database: Path) -> QQBot:
        return cls(os.getenv("QQ_APP_ID", "").strip(), os.getenv("QQ_APP_SECRET", "").strip(),
                   database.with_name("qq-recipient.json"), show_links=os.getenv("QQ_ALLOW_URLS") == "1")

    def _request(self, method: str, path: str, **kwargs) -> dict:
        import requests

        try:
            response = requests.request(method, BASE + path, timeout=(5, 12),
                                        allow_redirects=False, **kwargs)
            value = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise PushError(f"QQ 请求结果未知 ({type(exc).__name__})") from None
        if not isinstance(value, dict):
            raise PushError("QQ 响应格式未知")
        code = value.get("err_code", value.get("code", 0))
        if isinstance(code, int) and code in ASYNC_ACCEPTED and 200 <= response.status_code < 300:
            return value
        if response.status_code >= 500:
            raise PushError(f"QQ 请求结果未知 (HTTP {response.status_code})")
        if code or not 200 <= response.status_code < 300:
            detail = str(code) if isinstance(code, int) and code else f"HTTP {response.status_code}"
            raise Rejected(f"QQ 返回 {detail}")
        return value

    def authorization(self) -> str:
        with self._auth_lock:
            if not self.token or time.monotonic() >= self.expires:
                value = self._request("POST", "/app/getAppAccessToken",
                                      json={"appId": self.app_id, "clientSecret": self.app_secret})
                token = value.get("access_token")
                try:
                    expires_in = int(value["expires_in"])
                    if not isinstance(token, str) or not token or expires_in <= 0:
                        raise ValueError
                except (KeyError, TypeError, ValueError):
                    raise PushError("QQ 凭证响应缺少有效期或访问令牌") from None
                self.token = token
                self.expires = time.monotonic() + max(0, expires_in - 60)
            return f"QQBot {self.token}"

    def recipient(self) -> str:
        try:
            data = json.loads(self.recipient_file.read_text(encoding="utf-8"))
            recipient = data["openid"]
            if data["app_id"] == self.app_id and isinstance(recipient, str) and USER_ID.fullmatch(recipient):
                return recipient
        except (FileNotFoundError, KeyError, TypeError, ValueError):
            pass
        raise Rejected("QQ 接收账号未绑定，请先完成 qq-pair")

    def send(self, title: str, content: str) -> str | None:
        recipient = self.recipient()
        from .outlook import extract
        brief = extract(content) if title.startswith("国家队 ETF 简报｜") else None
        if brief:
            content = brief
        if not self.show_links:
            lines = [line.partition(" · https://")[0] for line in content.splitlines()]
            if lines != content.splitlines():
                content = "\n".join(lines) + "\n来源链接保留在归档简报中。"
        if title.startswith("国家队 ETF 简报｜"):
            if not brief:
                content = format_report(content)
            if self.show_links and os.getenv("QQ_DASHBOARD_LINK") == "1":
                content += "\n\n观潮详情 https://tt-insight.com/guanchao/"
        try:
            authorization = self.authorization()
        except PushError as exc:
            raise Rejected(f"QQ 消息请求尚未提交，{exc}") from None
        value = self._request("POST", f"/v2/users/{recipient}/messages",
                              headers={"Authorization": authorization},
                              json={"msg_type": 0, "content": f"{title}\n\n{content}"})
        code = value.get("id")
        if isinstance(code, str) and code.strip():
            return code
        accepted = value.get("err_code", value.get("code"))
        if isinstance(accepted, int) and accepted in ASYNC_ACCEPTED:
            return None
        raise PushError("QQ 提交响应缺少消息 ID")

    def gateway(self) -> str:
        value = self._request("GET", "/gateway", headers={"Authorization": self.authorization()})
        url = value.get("url")
        if not isinstance(url, str):
            raise PushError("QQ 网关响应缺少连接地址")
        target = urlsplit(url)
        if (target.scheme != "wss" or target.netloc not in {"api.bot.qq.com", "api.sgroup.qq.com"}
                or target.path.rstrip("/") != "/websocket"):
            raise PushError("QQ 网关返回了未知的连接地址")
        return url

    def pair(self, code: str, seconds: int) -> None:
        import websocket

        if not PAIR_CODE.fullmatch(code) or not 30 <= seconds <= 900:
            raise ValueError("绑定码须为 ETF- 加八位大写十六进制字符，监听时间为 30–900 秒")
        if self.recipient_file.exists():
            raise PushError("已存在 QQ 接收账号配置")
        ws = websocket.WebSocket(timeout=12)
        try:
            ws.connect(self.gateway())
            hello = receive(ws, websocket.ABNF.OPCODE_CLOSE)
            interval = hello.get("d", {}).get("heartbeat_interval")
            if hello.get("op") != 10 or not isinstance(interval, (int, float)) or interval <= 0:
                raise PushError("QQ 网关未返回有效的心跳时间")
            ws.send(json.dumps({"op": 2, "d": {"token": self.authorization(), "intents": 1 << 25,
                                                "shard": [0, 1]}}))
            heartbeat = time.monotonic() + interval / 1000
            deadline = time.monotonic() + seconds
            sequence = None
            heartbeat_confirmed = False
            while (now := time.monotonic()) < deadline:
                if now >= heartbeat:
                    ws.send(json.dumps({"op": 1, "d": sequence}))
                    heartbeat = now + interval / 1000
                ws.settimeout(max(0.1, min(heartbeat, deadline) - now))
                try:
                    event = receive(ws, websocket.ABNF.OPCODE_CLOSE)
                except websocket.WebSocketTimeoutException:
                    continue
                if event.get("s") is not None:
                    sequence = event["s"]
                if event.get("op") in {7, 9}:
                    raise PushError("QQ 网关要求重新连接或鉴权")
                if event.get("op") == 1:
                    ws.send(json.dumps({"op": 1, "d": sequence}))
                if event.get("op") == 11 and not heartbeat_confirmed:
                    heartbeat_confirmed = True
                    print("QQ 网关已确认心跳。", flush=True)
                if event.get("t") == "READY":
                    user = event.get("d", {}).get("user", {})
                    name = " ".join(str(user.get("username") or "").split())[:60]
                    print(f"QQ 机器人已连接 {name}，等待单聊中的绑定码。", flush=True)
                recipient = pairing_recipient(event, code)
                if recipient:
                    self.save_recipient(recipient)
                    return
                if event.get("op") == 0 and event.get("t") == "C2C_MESSAGE_CREATE":
                    print("QQ 已转发单聊消息，未匹配有效的绑定请求。", flush=True)
        except (websocket.WebSocketException, OSError) as exc:
            detail = f"HTTP {exc.status_code}" if isinstance(exc, websocket.WebSocketBadStatusException) else type(exc).__name__
            raise PushError(f"QQ 网关连接失败 ({detail})") from None
        finally:
            ws.close()
        raise PushError("QQ 绑定等候超时，尚未绑定接收账号")

    def save_recipient(self, recipient: str) -> None:
        with os.fdopen(os.open(self.recipient_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                       "w", encoding="utf-8") as handle:
            json.dump({"app_id": self.app_id, "openid": recipient}, handle)


def receive(ws, close_opcode: int) -> dict:
    opcode, payload = ws.recv_data()
    if opcode == close_opcode:
        code = int.from_bytes(payload[:2], "big") if len(payload) >= 2 else "未知"
        raise PushError(f"QQ 网关已断开 ({code})")
    try:
        value = json.loads(payload)
    except ValueError:
        raise PushError("QQ 网关响应格式未知") from None
    if not isinstance(value, dict):
        raise PushError("QQ 网关响应格式未知")
    return value


def pairing_recipient(event: dict, code: str) -> str | None:
    if event.get("op") != 0 or event.get("t") != "C2C_MESSAGE_CREATE":
        return None
    message = event.get("d")
    if not isinstance(message, dict) or not isinstance(message.get("content"), str):
        return None
    content = unicodedata.normalize("NFKC", message["content"]).strip().strip("'\"\x60").strip()
    if content.upper() != code:
        return None
    author = message.get("author")
    if not isinstance(author, dict) or author.get("bot"):
        return None
    recipient = author.get("user_openid") or author.get("id")
    return recipient if isinstance(recipient, str) and USER_ID.fullmatch(recipient) else None
