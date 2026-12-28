"""Admission check for after-refresh, invoked only while holding the publisher's flock."""
import json
import os
import sys
import tempfile
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path


CN = timezone(timedelta(hours=8))
SKIP = 3
DATA_ERRORS = {
    "data_fetch_failed", "missing_market_bar", "plan_snapshot_failed", "plan_bar_missing",
    "lagged_etf_shares_missing", "broad_etf_shares_missing", "rotation_data_gap",
}
# The watchdog may append these to an earlier data error. Alone they are insufficient.
DIAGNOSTICS = {"stale_settlement", "missing_next_plans"}


def timestamp(value):
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("naive timestamp")
    return stamp.astimezone(CN)


def issues(report):
    items = report["issues"]
    if not isinstance(items, list):
        raise ValueError("invalid issues")
    return {item["code"] for item in items}


def eligible(release, paper, now):
    """Use the frozen export's next official session, including long holiday gaps."""
    if release["state"] != "ok" or release.get("pending") or release.get("error"):
        return False
    if paper["state"] != "waiting" or paper["integrity_state"] != "waiting" or paper["stale"] is not True:
        return False
    due = date.fromisoformat(paper["due_day"])
    nxt = date.fromisoformat(paper["next_plan_day"])
    if release["day"] != due.isoformat() or due >= nxt or due.weekday() >= 5 or nxt.weekday() >= 5:
        return False
    close = datetime.combine(due, time(15, 30), CN)
    deadline = datetime.combine(nxt, time(9, 10), CN)
    # The old daily run may publish its waiting report *after* a concurrent refresh.
    # Both timestamps must belong to the open remediation window, in either order.
    published = timestamp(paper["published_at"])
    if not close <= timestamp(release["time"]) <= now < deadline or not close <= published <= now:
        return False
    reports = paper["batch_reports"]
    if not isinstance(reports, dict) or paper["primary_batch_id"] not in reports:
        return False
    all_issues = set()
    expected = settled = 0
    for batch_id, report in reports.items():
        if (not batch_id or report["batch_id"] != batch_id or report["due_day"] != due.isoformat()
                or not close <= timestamp(report["checked_at"]) <= now
                or report["next_plan_day"] != nxt.isoformat() or report["extra_keys"] != []):
            return False
        n, done = report["expected_count"], report["settled_count"]
        if type(n) is not int or type(done) is not int or not 0 <= done <= n:
            return False
        expected += n
        settled += done
        codes = issues(report)
        if report["status"] == "complete":
            if report["exit_code"] != 0 or done != n or codes:
                return False
        elif (report["status"] != "waiting" or report["exit_code"] != 75
              or not codes.intersection(DATA_ERRORS) or codes - DATA_ERRORS - DIAGNOSTICS):
            return False
        all_issues.update(codes)
    return (expected > 0 and expected == paper["expected_count"] and settled == paper["settled_count"]
            and bool(all_issues) and all_issues == issues(paper))


def claim(base: Path, site: Path, now: datetime):
    """Claim once per completed release outside the ledger, before dispatching daily."""
    worker = base.parent / "guanchao-worker"
    if os.path.lexists(worker / "pending"):
        return False
    release = json.loads((worker / "status.json").read_bytes())
    raw = (base / "state/paper-forward.json").read_bytes()
    if raw != site.read_bytes() or not eligible(release, json.loads(raw), now):
        return False
    marker = base / ".last-pf-release-retry"
    if marker.exists() and timestamp(marker.read_text("ascii")) >= timestamp(release["time"]):
        return False
    with tempfile.NamedTemporaryFile(dir=base, delete=False) as f:
        f.write(release["time"].encode("ascii"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, marker)
    return True


def main():
    try:
        ready = claim(Path(__file__).resolve().parent, Path(sys.argv[1]), datetime.now(CN))
    except (OSError, TypeError, KeyError, ValueError, OverflowError) as exc:
        print("After-refresh guard failed:", type(exc).__name__)
        return 1
    print("After-refresh retry admitted" if ready else "After-refresh retry skipped")
    return 0 if ready else SKIP


if __name__ == "__main__":
    sys.exit(main())
