#!/usr/bin/env bash
set -euo pipefail

BASE="/home/ubuntu/guanchao-paper-forward"
CODE="${BASE}/code"
STATE="${BASE}/state"
LOGS="${BASE}/logs"
WORKER_HIST="/home/ubuntu/guanchao-worker/current/data/history.sqlite"
SITE_JSON="/var/www/guanchao/paper-forward.json"
CMD="${1:-daily}"

mkdir -p "${STATE}" "${LOGS}"

run_in_docker() {
  docker run --rm \
    --name "guanchao-pf-$$-$RANDOM" \
    --user "$(id -u):$(id -g)" \
    --memory=256m \
    --cpus=0.5 \
    --pids-limit=64 \
    -e PYTHONPATH=/pf/code \
    -e PYTHONIOENCODING=utf8 \
    -e PYTHONDONTWRITEBYTECODE=1 \
    -w /pf/code \
    -v "${CODE}:/pf/code:ro" \
    -v "${STATE}:/pf/state:rw" \
    -v "${WORKER_HIST}:/pf/code/data/history.sqlite:ro" \
    --entrypoint python3 \
    gjd-etf-monitor:latest \
    "$@"
}

publish_json() {
  local src="${STATE}/paper-forward.json"
  local tmp="${SITE_JSON}.tmp.$$"
  if [[ -f "${src}" && -d /var/www/guanchao ]]; then
    sudo -n install -m 644 "${src}" "${tmp}"
    sudo -n mv -T "${tmp}" "${SITE_JSON}"
  fi
}

fallback_error_json() {
  local rc="$1"
  python3 - "${STATE}/paper-forward.json" "${rc}" <<'PY'
import json, os, sys, tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

out = Path(sys.argv[1])
rc = int(sys.argv[2])
now = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
try:
    data = json.loads(out.read_text(encoding="utf-8"))
except Exception:
    data = {"slots": [], "pending_orders": [], "recent_settlements": []}

if not data.get("last_complete_published_at") and data.get("state") in ("ok", "complete", "not_due"):
    data["last_complete_published_at"] = data.get("published_at") or data.get("generated_at") or ""

state = "waiting" if rc == 75 else ("blocked" if rc == 78 else "error")
data["generated_at"] = now
data["published_at"] = now
data["state"] = state
data["integrity_state"] = state
data["stale"] = True
data["error"] = f"任务异常退出(code={rc})，保留上次完整快照"

tmp = None
try:
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=str(out.parent), prefix=".pf.", suffix=".tmp", delete=False) as fh:
        tmp = Path(fh.name)
        fh.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, out)
finally:
    if tmp is not None and tmp.exists():
        tmp.unlink(missing_ok=True)
PY
}

set +e
{
  rc=0
  echo "=== [$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S %Z')] start cmd=${CMD} ==="
  if [[ "${CMD}" == "daily" || "${CMD}" == "watchdog" || "${CMD}" == "reconcile" ]]; then
    run_in_docker -m tools.paper_forward "${CMD}" \
      --ledger /pf/state/paper_forward.sqlite \
      --research /pf/state/research.sqlite \
      --json-out /pf/state/paper-forward.json || rc=$?
  else
    run_in_docker -m tools.paper_forward "${CMD}" \
      --ledger /pf/state/paper_forward.sqlite \
      --research /pf/state/research.sqlite || rc=$?
    if [[ "${rc}" -eq 0 ]]; then
      run_in_docker -m tools.paper_forward export-json \
        --ledger /pf/state/paper_forward.sqlite \
        --research /pf/state/research.sqlite \
        --json-out /pf/state/paper-forward.json || rc=$?
    fi
  fi

  if [[ "${rc}" -ne 0 && "${rc}" -ne 75 && "${rc}" -ne 78 ]]; then
    fallback_error_json "${rc}"
  fi
  publish_json
  echo "=== [$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S %Z')] done cmd=${CMD} exit=${rc} ==="
  exit "${rc}"
} 2>&1 | tee -a "${LOGS}/paper_forward.log"
pipe_rc=${PIPESTATUS[0]}
set -e
exit "${pipe_rc}"
