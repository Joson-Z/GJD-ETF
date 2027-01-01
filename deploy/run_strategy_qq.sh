#!/bin/bash
set -euo pipefail
umask 077
cd "$HOME/guanchao-strategy-qq"
test -s out/enabled || exit 0
exec 9>out/lock
flock -n 9 || exit 0
case "${1:-}" in ""|--test|--preview) ;; *) exit 2 ;; esac
PF="$HOME/guanchao-paper-forward"
mode=${1:-}
args=()
if [[ "${1:-}" == --preview ]]; then
  # Preview uses a disposable journal, never the production claims or bot.
  args=(--tmpfs "/out:uid=$(id -u),gid=$(id -g),mode=0700" -v "$PWD/out/enabled:/out/enabled:ro")
else
  args=(-v "$PWD/out:/out:rw")
fi
payload=$(timeout 45 docker run --rm -w /pf/code --user "$(id -u):$(id -g)" \
  --memory=192m --cpus=0.5 --pids-limit=64 --read-only --cap-drop=ALL \
  -e PYTHONPATH=/pf/code:/addon -v "$PF/code:/pf/code:ro" -v "$PF/state:/ledger:ro" \
  -v "$PWD/strategy_brief.py:/addon/strategy_brief.py:ro" \
  -v "$PWD/strategy_qq.py:/addon/strategy_qq.py:ro" "${args[@]}" \
  --entrypoint python3 gjd-etf-monitor:latest -B /addon/strategy_qq.py "${mode/--preview/--test}")
[[ -n "$payload" ]] || exit 0
if [[ "${1:-}" == --preview ]]; then
  printf '%s\n' "$payload"
  exit 0
fi
test -s out/enabled || exit 0
cd "$HOME/gjd-etf"
printf '%s' "$payload" | timeout 35 docker compose exec -T monitor python -B -c '
from datetime import datetime
import json,sys,os
from pathlib import Path
from etf_monitor.qq import QQBot
m=json.load(sys.stdin)
stamp=datetime.fromisoformat(m["at"])
if not 0 <= (datetime.now(stamp.tzinfo)-stamp).total_seconds() < 55:
    sys.exit("expired")
if os.getenv("MONITOR_MODE")!="push" or os.getenv("PUSH_CHANNEL")!="qq":
    sys.exit("QQ disabled")
try:
    result=QQBot.from_env(Path("/data/monitor.sqlite")).send(m["title"],m["body"])
except Exception as exc:
    sys.exit(m["id"]+" "+type(exc).__name__)
print(m["id"],"accepted-id" if result else "accepted-async")
'
