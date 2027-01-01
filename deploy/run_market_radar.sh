#!/bin/bash
# Root-owned launcher. Network and SQLite work run only as the isolated service identity.
set -euo pipefail
export TZ=Asia/Shanghai
cd /opt/guanchao-market-radar
state=/var/lib/guanchao-market-radar
site=/var/www/guanchao
mode=${1:-auto}
if [[ $mode == auto ]]; then
    case $(date +%H%M) in
        234[2-9]) mode=both ;;
        235?|07??) mode=retry ;;
        *) exit 0 ;;
    esac
fi
case "$mode" in core|units|both|retry) ;; *) exit 2 ;; esac
exec 9>/run/guanchao-market-radar/writer.lock
flock -n 9 || exit 0
for job in refresh units-retry paper-forward paper-forward-retry fund-review; do
    status=$(systemctl show -p ActiveState --value "guanchao-$job.service")
    case "$status" in inactive|failed) ;; *) echo "defer: $job"; exit 0 ;; esac
done

worker=(setpriv --reuid=guanchao-radar --regid=guanchao-radar --clear-groups --no-new-privs)
py=("${worker[@]}" "$PWD/.venv/bin/python" -B)
day=$("${py[@]}" -c 'from tools.market_radar_fetch import latest; print(latest())')
[[ $day =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || exit 1
[[ $mode == units || $mode == retry || $day == "$(date +%F)" ]] || exit 0
core_ready() {
    "${py[@]}" - "$state" "$day" <<'PY'
import sys
from datetime import datetime, timedelta
from pathlib import Path
from tools.market_radar_store import reader, NAME
with reader(Path(sys.argv[1])/NAME) as db:
    row = db.execute("""SELECT target_day,state,ready,total,run_id,ended_at FROM radar_runs
        WHERE kind IN ('update-core','backfill') ORDER BY run_id DESC LIMIT 1""").fetchone()
    if not row:
        raise SystemExit(2)
    if row[:4] != (sys.argv[2], 'ok', 14, 14):
        refused = db.execute("""SELECT 1 FROM radar_checks WHERE run_id=? AND state='paused'
            AND instr(detail, '_http:')>0 LIMIT 1""", (row[4],)).fetchone()
        if refused and datetime.now().astimezone()-datetime.fromisoformat(row[5]) < timedelta(hours=1):
            raise SystemExit(75)
        raise SystemExit(10)
PY
}
if [[ $mode == retry ]]; then
    rc=0
    core_ready || rc=$?
    case $rc in
        0) mode=units ;;
        10) mode=both ;;
        75) echo "defer: upstream HTTP refusal"; exit 0 ;;
        *) exit "$rc" ;;
    esac
fi

stage=
trap 'if [[ -n $stage ]]; then rm -f -- "$stage"; fi' EXIT
publish() {
    # The offline exporter supports partial previews. Only publish a complete close.
    "${py[@]}" -m tools.market_radar export --folder "$state" --as-of "$day" --output "$state/candidate.json" || return 1
    "${py[@]}" - "$state/candidate.json" "$day" <<'PY'
import json, sys
from pathlib import Path
p = Path(sys.argv[1])
v = json.loads(p.read_bytes())
if (p.stat().st_size > 102400 or v['trade_day'] != sys.argv[2] or v['stale']
        or v['status'] != 'ok' or v['ready_count'] != 14):
    raise SystemExit(1)
PY
    stage=$(mktemp "$site/.market-radar.XXXXXXXX") || return 1
    "${worker[@]}" cat "$state/candidate.json" >"$stage" || return 1
    [[ -s $stage ]] || return 1
    chmod 0644 "$stage" || return 1
    mv -fT -- "$stage" "$site/market-radar.json" || return 1
    stage=
}
if [[ $mode != units ]]; then
    "${py[@]}" -m tools.market_radar_data update-core --folder "$state" --day "$day"
    core_ready
    publish
fi
if [[ $mode != core ]]; then
    core_ready
    "${py[@]}" -m tools.market_radar_data update-units --folder "$state" --day "$day"
    publish
fi
