"""On this PC, hand off public close data to WorkBuddy and relay its text to QQ."""
import argparse
import hashlib
import json
import re
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import paramiko


ROOT = Path(__file__).resolve().parents[1]
EXCHANGE = ROOT / "data" / "workbuddy-close"
TIMEZONE = ZoneInfo("Asia/Shanghai")
HOST = "43.163.4.235"
KEY = Path.home() / "Downloads" / "gongsimiyao.pem"
REMOTE = "cd /home/ubuntu/gjd-etf && docker compose exec -T monitor python -"
SLOT = "15:00-白话"
SECTIONS = {"稳市踪迹", "机构披露", "历史重仓ETF份额观察", "持仓方向", "持仓净值核对",
            "回撤观察", "异动后续走势", "ETF 五分钟异动", "全天 ETF 五分钟重点"}
OTHER_HEADINGS = {"稳市证据归档", "最近可核验持仓", "回撤候选连续跟踪"}
NUMBERS = re.compile(r"(?<!\d)\d+(?:\.\d+)?%?")
PROXIES = {"512480": "半导体", "515980": "人工智能", "512400": "有色金属", "588170": "半导体设备材料",
           "518880": "黄金", "513500": "境内标普代理", "513100": "境内纳指代理"}


def call_remote(program):
    with paramiko.SSHClient() as client:
        client.load_system_host_keys()
        client.connect(HOST, username="ubuntu", key_filename=str(KEY), timeout=12,
                       allow_agent=False, look_for_keys=False)
        stdin, output, error = client.exec_command(REMOTE, timeout=55)
        stdin.write(program)
        stdin.channel.shutdown_write()
        result = output.read()
        if output.channel.recv_exit_status() != 0:
            raise RuntimeError("云端命令失败，请核对监测服务及 SSH 权限")
        return json.loads(result)


def latest_close(day):
    return call_remote(f"""
import json, os, sqlite3
from pathlib import Path
db_path = Path(os.environ['MONITOR_DB'])
with sqlite3.connect(db_path.as_uri() + '?mode=ro', uri=True) as db:
    row = db.execute("SELECT content,built_at FROM reports WHERE mode='push' AND slot='15:00' AND day=?",
                     ({day!r},)).fetchone()
print(json.dumps(row, ensure_ascii=False))
""")


def facts(content):
    public = []
    section = None
    for line in content.splitlines():
        heading = line.partition("｜")[0]
        if heading in OTHER_HEADINGS:
            section = None
        elif heading in SECTIONS:
            section = heading
            public.append(line)
        elif line.startswith(("北京时间 ", "行情窗口 ")):
            public.append(line)
        elif section == "持仓方向" and line.startswith("• "):
            ticker = line.partition("｜")[2]
            if ticker[:6] in PROXIES:
                public.append(f"• {PROXIES[ticker[:6]]}｜{ticker}")
        elif section and line and not line.startswith("  "):
            public.append(line.split(" · https://", 1)[0])
    return "\n".join(public)


def packet(day, row):
    content, built_at = row
    if not built_at.startswith(day + "T") or not content.startswith(f"北京时间 {day} 15:00") and (
            f"\n北京时间 {day} 15:00\n" not in content):
        raise ValueError("原报日期或收盘时点不吻合")
    public = facts(content)
    token = hashlib.sha256((day + "\n" + public).encode()).hexdigest()[:16]
    return {"day": day, "snapshot_id": token, "facts": public}


def save_packet(document):
    EXCHANGE.mkdir(parents=True, exist_ok=True)
    pending = EXCHANGE / "input.pending"
    pending.write_text(json.dumps(document, ensure_ascii=False, indent=2), encoding="utf-8")
    pending.replace(EXCHANGE / "input.json")


def check_draft(draft, source):
    if any(draft.get(key) != source[key] for key in ("day", "snapshot_id")):
        raise ValueError("草稿日期或证据标识不匹配")
    content = draft.get("text")
    if not isinstance(content, str) or not 100 <= len(content.strip()) <= 650:
        raise ValueError("草稿必须是单条白话简报，长度 100 至 650 字符")
    public_numbers = set(NUMBERS.findall(source["facts"] + "\n" + source["day"]))
    if set(NUMBERS.findall(content)) - public_numbers:
        raise ValueError("草稿包含原报未出现的数字")
    if re.search(r"https?://|<[^>]+>|@all|买入建议|建议(?:买入|卖出|加仓)|国家队(?:买入|加仓|护盘成功)", content):
        raise ValueError("草稿包含链接、交易建议或未经支持的归因")
    return content.strip()


def send_qq(day, content):
    return call_remote(f"""
import json, os
from datetime import date
from pathlib import Path
from etf_monitor import push, qq
from etf_monitor.core import connect, local_now
day = date.fromisoformat({day!r})
if day != local_now().date() or os.getenv('MONITOR_MODE') != 'push' or os.getenv('PUSH_CHANNEL') != 'qq':
    raise SystemExit(2)
path = Path(os.environ['MONITOR_DB'])
with connect(path) as db:
    if not db.execute("SELECT 1 FROM reports WHERE mode='push' AND day=? AND slot='15:00'",
                      (day.isoformat(),)).fetchone():
        raise SystemExit(2)
    if not db.execute("SELECT 1 FROM deliveries WHERE day=? AND slot='15:00' AND channel='qq' "
                      "AND state IN ('accepted','delivered')", (day.isoformat(),)).fetchone():
        raise SystemExit(2)
    state = push.send(db, qq.QQBot.from_env(path), day, {SLOT!r},
                      f"收盘白话解读｜{{day}}", {content!r})
print(json.dumps(state))
""")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("prepare", "deliver"))
    args = parser.parse_args()
    now = datetime.now(TIMEZONE)
    day = now.date().isoformat()
    if now.weekday() >= 5 or now.hour < 15:
        print("等候 A 股交易日收盘")
        return
    if args.action == "prepare":
        row = latest_close(day)
        if not row:
            print("无当日已归档收盘简报")
            return
        save_packet(packet(day, row))
        print(f"已准备 {day} 的公开行情资料")
        return
    source_path, draft_path = EXCHANGE / "input.json", EXCHANGE / "output.json"
    if not source_path.is_file() or not draft_path.is_file():
        print("当日原稿或 WorkBuddy 草稿尚未就绪")
        return
    source, draft = (json.loads(p.read_text(encoding="utf-8-sig")) for p in (source_path, draft_path))
    if source["day"] != day or draft["day"] != day:
        print("资料不是当日收盘，跳过")
        return
    row = latest_close(day)
    if not row or source != packet(day, row):
        raise ValueError("本地资料与线上正式原报不匹配")
    state = send_qq(day, check_draft(draft, source))
    print(f"{day} 白话解读 QQ 状态 {state}")
    if state not in {"accepted", "delivered"}:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
