#!/usr/bin/env bash
set -euo pipefail

BASE="/home/ubuntu/guanchao-paper-forward"
CODE="${BASE}/code"
STATE="${BASE}/state"
LOGS="${BASE}/logs"
WORKER_HIST="/home/ubuntu/guanchao-worker/current/data/history.sqlite"
DAILY_CHANNEL="/home/ubuntu/guanchao-worker/daily-channel"
SITE_JSON="/var/www/guanchao/paper-forward.json"
STATE_JSON="${STATE}/paper-forward.json"
CMD="${1:-daily}"

mkdir -p "${STATE}" "${LOGS}"

run_in_docker() {
  local mounts=()
  if [[ "${CMD}" == watchdog ]]; then
    # --mount fails on a missing site directory instead of creating an empty one.
    mounts+=(--mount "type=bind,src=${SITE_JSON%/*},dst=/pf/public,readonly")
  elif [[ "${CMD}" == daily && -d "${DAILY_CHANNEL}" && ! -L "${DAILY_CHANNEL}" ]]; then
    mounts+=(--mount "type=bind,src=${DAILY_CHANNEL},dst=/pf/daily-channel,readonly"
             -e PF_DAILY_CHANNEL=/pf/daily-channel/daily.json)
  fi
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
    "${mounts[@]}" \
    --entrypoint python3 \
    gjd-etf-monitor:latest \
    "$@"
}

output_version() {
  # The exporter atomically replaces the file, even for an identical daily result.
  if [[ -f "${STATE_JSON}" ]]; then
    stat -c '%d:%i:%y' "${STATE_JSON}"
  fi
}

publish_json() {
  local tmp="${SITE_JSON}.tmp.$$"
  [[ -s "${STATE_JSON}" && -d "${SITE_JSON%/*}" ]] || return 1
  python3 -m json.tool "${STATE_JSON}" >/dev/null || return 1
  if ! sudo -n install -m 644 "${STATE_JSON}" "${tmp}" ||
     ! sudo -n mv -T "${tmp}" "${SITE_JSON}"; then
    sudo -n rm -f -- "${tmp}" || true
    return 1
  fi
  cmp -s "${STATE_JSON}" "${SITE_JSON}"
}

fallback_error_json() {
  local rc="$1"
  python3 - "${STATE_JSON}" "${rc}" <<'PY'
import json, os, sys, tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

out = Path(sys.argv[1])
rc = int(sys.argv[2])
now = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
try:
    data = json.loads(out.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Invalid paper status")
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

{
  rc=0
  echo "=== [$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S %Z')] start cmd=${CMD} ==="
  # Serialize the whole export -> publish sequence across all three services.
  exec 9>"${STATE}/publish.lock" || exit 1
  wait_seconds=10
  if [[ "${CMD}" == after-refresh ]]; then
    # A release can land while the regular timer is publishing. Re-read the result under the lock.
    wait_seconds=300
  fi
  flock -w "${wait_seconds}" 9 || { echo "Another paper forward publisher is still running"; exit 75; }
  if [[ "${CMD}" == after-refresh ]]; then
    if python3 -B "${BASE}/pf_release_retry.py" "${SITE_JSON}"; then
      CMD=daily
    else
      guard_rc=$?
      if [[ "${guard_rc}" -eq 3 ]]; then exit 0; fi
      exit "${guard_rc}"
    fi
  fi
  before=$(output_version) || exit 1
  if [[ "${CMD}" == "daily" || "${CMD}" == "watchdog" || "${CMD}" == "reconcile" ]]; then
    check_site=()
    if [[ "${CMD}" == watchdog ]]; then
      check_site+=(--published-json /pf/public/paper-forward.json)
    elif [[ "${CMD}" == daily ]]; then
      check_site+=(--sync-csi300-tr)
    fi
    run_in_docker -m tools.paper_forward "${CMD}" \
      --ledger /pf/state/paper_forward.sqlite \
      --research /pf/state/research.sqlite \
      --json-out /pf/state/paper-forward.json "${check_site[@]}" || rc=$?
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

  after=$(output_version) || exit 1
  if [[ "${rc}" -ne 0 && ( "${before}" == "${after}" || ( "${rc}" -ne 75 && "${rc}" -ne 78 ) ) ]]; then
    fallback_error_json "${rc}" || exit "${rc}"
  elif [[ "${before}" == "${after}" ]]; then
    # A healthy watchdog only reads the site. Never replace it with an old staging file.
    if [[ "${CMD}" == watchdog && -r "${SITE_JSON}" && -s "${SITE_JSON}" ]]; then
      echo "=== watchdog checked public snapshot, no update needed ==="
      exit 0
    fi
    echo "ERROR: no new paper status to publish"
    exit 1
  fi
  if ! publish_json; then
    echo "ERROR: paper status publication or site verification failed (command exit=${rc})"
    if [[ "${rc}" -eq 0 ]]; then rc=1; fi
  fi
  echo "=== [$(TZ=Asia/Shanghai date '+%Y-%m-%d %H:%M:%S %Z')] done cmd=${CMD} exit=${rc} ==="
  exit "${rc}"
} 2>&1 | tee -a "${LOGS}/paper_forward.log"
