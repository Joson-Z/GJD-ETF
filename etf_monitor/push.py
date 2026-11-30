from __future__ import annotations

import html
import logging
import os
import time
from datetime import date, timedelta
from typing import Protocol

from .core import local_now

LOG = logging.getLogger(__name__)
BASE = "https://www.pushplus.plus"
WAIT = timedelta(seconds=90)
STATES = {0: "accepted", 1: "accepted", 2: "delivered", 3: "failed"}


class PushError(RuntimeError):
    pass


class Rejected(PushError):
    pass


class Sender(Protocol):
    channel: str

    def send(self, title: str, content: str) -> str | None: ...


class PushPlus:
    channel = "pushplus"

    def __init__(self, token: str, secret_key: str):
        if not token.strip():
            raise PushError("请在环境中配置 PUSHPLUS_TOKEN")
        self.token = token
        self.secret_key = secret_key
        self.access_key = ""
        self.expires = 0.0

    @classmethod
    def from_env(cls):
        return cls(os.getenv("PUSHPLUS_TOKEN", ""), os.getenv("PUSHPLUS_SECRET_KEY", ""))

    def _request(self, method: str, path: str, **kwargs):
        import requests

        try:
            response = requests.request(method, BASE + path, timeout=(5, 12),
                                        allow_redirects=False, **kwargs)
            if response.status_code != 200:
                raise PushError(f"PushPlus HTTP {response.status_code}")
            value = response.json()
            if not isinstance(value, dict) or not isinstance(value.get("code"), int):
                raise ValueError
        except (requests.RequestException, ValueError) as exc:
            raise PushError(f"PushPlus 请求结果未知 ({type(exc).__name__})") from None
        if value["code"] != 200:
            raise Rejected(f"PushPlus 返回码 {value['code']}")
        return value.get("data")

    def _access(self) -> dict[str, str]:
        if not self.secret_key:
            raise PushError("回执查询需要 PUSHPLUS_SECRET_KEY")
        if not self.access_key or time.monotonic() >= self.expires:
            value = self._request("POST", "/api/common/openApi/getAccessKey",
                                  json={"token": self.token, "secretKey": self.secret_key})
            if not isinstance(value, dict) or not value.get("accessKey") or not value.get("expiresIn"):
                raise PushError("PushPlus AccessKey 响应缺字段")
            self.access_key = value["accessKey"]
            self.expires = time.monotonic() + max(0, int(value["expiresIn"]) - 60)
        return {"access-key": self.access_key}

    def send(self, title: str, content: str) -> str:
        def render(line):
            label, marker, url = line.partition(" · https://")
            if marker:
                target = html.escape("https://" + url, quote=True)
                return f'{html.escape(label)} · <a href="{target}">公告原文</a>'
            return html.escape(line)

        text = "<br>".join(render(line) for line in content.splitlines())
        code = self._request("POST", "/send", json={
            "token": self.token, "title": title, "content": text,
            "template": "html", "channel": "wechat",
        })
        if not isinstance(code, str) or not code.isalnum():
            raise PushError("PushPlus 接单响应缺少流水号")
        return code

    def status(self, short_code: str) -> str:
        value = self._request("GET", "/api/open/message/sendMessageResult",
                              headers=self._access(), params={"shortCode": short_code})
        if not isinstance(value, dict) or value.get("status") not in STATES:
            raise PushError("PushPlus 回执状态未知")
        return STATES[value["status"]]

    def find(self, title: str) -> str | None:
        found = set()
        for page in range(1, 6):
            value = self._request("POST", "/api/open/message/list", headers=self._access(),
                                  json={"current": page, "pageSize": 50})
            if not isinstance(value, dict) or not isinstance(value.get("list"), list):
                raise PushError("PushPlus 消息列表响应缺字段")
            for message in value["list"]:
                if message.get("title") == title and message.get("channel") == "wechat" and message.get("shortCode"):
                    found.add(message["shortCode"])
            if page >= value.get("pages", page):
                break
        if len(found) > 1:
            raise PushError("找到多条同名微信消息，请在 PushPlus 核对")
        return next(iter(found), None)


def mark(db, day: str, slot: str, state: str, short_code: str | None = None, detail: str | None = None) -> None:
    with db:
        db.execute("UPDATE deliveries SET state=?, short_code=?, detail=?, updated_at=? WHERE day=? AND slot=?",
                   (state, short_code, detail, local_now().isoformat(), day, slot))


def send(db, client: Sender, day: date, slot: str, title: str, content: str,
         retry_state: str | None = None) -> str:
    key = day.isoformat()
    now = local_now().isoformat()
    channel = getattr(client, "channel", "pushplus")
    with db:
        if retry_state:
            claimed = db.execute(
                "UPDATE deliveries SET state='sending', short_code=NULL, detail=NULL, updated_at=? "
                "WHERE day=? AND slot=? AND state=? AND channel=?", (now, key, slot, retry_state, channel),
            ).rowcount
        else:
            claimed = db.execute(
                "INSERT OR IGNORE INTO deliveries (day, slot, title, content, state, updated_at, channel) "
                "VALUES (?, ?, ?, ?, 'sending', ?, ?)", (key, slot, title, content, now, channel),
            ).rowcount
    if not claimed:
        return db.execute("SELECT state FROM deliveries WHERE day=? AND slot=?", (key, slot)).fetchone()[0]
    try:
        code = client.send(title, content)
    except Rejected as exc:
        mark(db, key, slot, "rejected", detail=str(exc))
        return "rejected"
    except (PushError, TimeoutError) as exc:
        mark(db, key, slot, "unknown", detail=str(exc))
        return "unknown"
    mark(db, key, slot, "accepted", short_code=code)
    return "accepted"


def reconcile(db, client: PushPlus, *, force: bool = False, target: tuple[str, str] | None = None) -> int:
    now = local_now()
    start = (now - timedelta(days=2)).isoformat()
    end = (now - WAIT).isoformat()
    if target:
        rows = db.execute("SELECT * FROM deliveries WHERE day=? AND slot=? AND channel='pushplus'",
                          target).fetchall()
    else:
        rows = db.execute(
            "SELECT * FROM deliveries WHERE channel='pushplus' AND state IN ('sending','unknown','accepted') "
            "AND updated_at <= ? AND day >= ? ORDER BY updated_at LIMIT 15",
            (now.isoformat() if force else end, start[:10]),
        ).fetchall()
    updated = 0
    for row in rows:
        state = row["state"]
        if state not in {"sending", "unknown", "accepted"}:
            continue
        if state == "sending" and row["updated_at"] > end:
            continue
        if not force and row["updated_at"] > end:
            continue
        code = row["short_code"]
        try:
            code = code or client.find(row["title"])
            if code:
                state = client.status(code)
                detail = None
            else:
                state = "unknown"
                detail = "未在最近消息中找到同名记录，需人工核对"
        except PushError as exc:
            state = "accepted" if code else "unknown"
            detail = str(exc)
            LOG.warning("%s %s 回执查询 %s", row["day"], row["slot"], detail)
        with db:
            updated += db.execute(
                "UPDATE deliveries SET state=?, short_code=?, detail=?, updated_at=? "
                "WHERE day=? AND slot=? AND state=? AND updated_at=?",
                (state, code, detail, local_now().isoformat(), row["day"], row["slot"],
                 row["state"], row["updated_at"]),
            ).rowcount
    return updated


def retry(db, client: Sender, day: date, slot: str, confirmed: bool) -> str:
    key = (day.isoformat(), slot)
    channel = getattr(client, "channel", "pushplus")
    if channel == "pushplus":
        reconcile(db, client, force=True, target=key)
    row = db.execute("SELECT * FROM deliveries WHERE day=? AND slot=? AND channel=?", (*key, channel)).fetchone()
    if row is None:
        raise PushError("找不到该次发送记录")
    state = row["state"]
    if (channel == "qq" and state == "sending" and confirmed
            and row["updated_at"] <= (local_now() - WAIT).isoformat()):
        state = "unknown"
        with db:
            db.execute("UPDATE deliveries SET state='unknown' WHERE day=? AND slot=? AND channel='qq' "
                       "AND state='sending' AND updated_at=?", (*key, row["updated_at"]))
    if state not in {"failed", "rejected"} and (state != "unknown" or not confirmed):
        raise PushError(f"当前状态 {state}，请先在接收渠道核对")
    return send(db, client, day, slot, row["title"], row["content"], retry_state=state)
