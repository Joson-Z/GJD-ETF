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
  local tmp="${SITE_JSON}.tmp"
  if [[ -f "${src}" && -d /var/www/guanchao ]]; then
    sudo -n install -m 644 "${src}" "${tmp}"
    sudo -n mv -T "${tmp}" "${SITE_JSON}"
  fi
}

{
  echo "=== [$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S %Z')] start cmd=${CMD} ==="
  rc=0
  run_in_docker -m tools.paper_forward "${CMD}" \
    --ledger /pf/state/paper_forward.sqlite \
    --research /pf/state/research.sqlite || rc=$?

  if [[ "${rc}" -eq 0 ]]; then
    run_in_docker -m tools.paper_forward export-json \
      --ledger /pf/state/paper_forward.sqlite \
      --research /pf/state/research.sqlite \
      --json-out /pf/state/paper-forward.json
    publish_json
  else
    python3 - "${STATE}/paper-forward.json" "${rc}" <<'PY'
import json, sys
from datetime import datetime, timedelta, timezone
out, rc = sys.argv[1], sys.argv[2]
now = datetime.now(timezone(timedelta(hours=8))).replace(tzinfo=None).isoformat(timespec='seconds')
try:
    data = json.load(open(out, 'r', encoding='utf-8'))
except Exception:
    data = {'slots': [], 'pending_orders': [], 'recent_settlements': []}
data['generated_at'] = now
data['state'] = 'error'
data['error'] = f'paper_forward exited with code {rc}'
open(out, 'w', encoding='utf-8').write(json.dumps(data, ensure_ascii=False, indent=2) + '\n')
PY
    publish_json
    echo "=== FAILED exit=${rc} ==="
    exit "${rc}"
  fi
} 2>&1 | tee -a "${LOGS}/paper_forward.log"
