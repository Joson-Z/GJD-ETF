"""Calendar-bound verification of one public close. A delayed observation is diagnostic only.

Only --probe and --collect-json start the separate, fixed-universe HTTP client.
--check reads a public packet on stdin. There is no file or account parameter.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import subprocess
import sys
from time import perf_counter

from etf_monitor.calendar import CalendarUnavailable, archive_session
from tools.personal_cio.market_feed import ZONE, instant
from tools.personal_cio.models import dumps, loads, require
from tools.personal_cio.trial import MAX_PACKET, check_close


def now():
    return datetime.now(ZONE).isoformat()


def calendar_pair(stamp):
    """Latest completed session and immediately prior session in the project calendar."""
    at = datetime.fromisoformat(instant(stamp))
    day = at.date()
    closed = archive_session(day)
    if day == closed and at.hour < 15:
        closed = archive_session(day-timedelta(days=1))
    return archive_session(closed-timedelta(days=1)).isoformat(), closed.isoformat()


def _decode(raw):
    require(isinstance(raw, str) and 0 < len(raw) <= MAX_PACKET, "invalid public input size")
    packet = loads(raw)
    require(type(packet) is dict, "one public close required")
    return packet


def review(packet, cutoff_at):
    cutoff = instant(cutoff_at)
    captured = instant(packet.get("captured_at"))
    prior, day = calendar_pair(cutoff)
    require(day == packet.get("as_of") and calendar_pair(captured) == (prior, day),
            "old session or premature capture")
    late = day != captured[:10]
    counts = check_close(packet, prior, day, cutoff, late_probe=late)
    # A postdated collection must never establish what was known on the market day.
    return dict(counts, previous_day=prior, captured_at=captured,
                observation="late_probe" if late else "same_day", real_days=0,
                source_status=sorted(packet["errors"]), packet_sha256=packet["sha256"])


def fetch():
    started = now()
    at = datetime.fromisoformat(started)
    _, day = calendar_pair(started)
    if archive_session(at.date()) == at.date() and "09:15" <= started[11:16] < "15:00":
        raise ValueError("live market is not a closing observation")
    # The child cannot receive stdin, a caller-supplied list, or portfolio data.
    run = subprocess.run([sys.executable, "-B", "-m", "tools.cio_public_feed", "--probe-close", day],
                         cwd=Path(__file__).resolve().parents[1], stdin=subprocess.DEVNULL,
                         capture_output=True, timeout=55, check=False)
    require(run.returncode in (0, 1), "public collector rejected request")
    packet = _decode(run.stdout.decode("utf-8"))
    cutoff = now()
    require(started <= instant(packet.get("captured_at")) <= cutoff,
            "collection clock discontinuity")
    result = review(packet, cutoff)
    require(all(instant(row["observed_at"]) >= started for row in packet["market"]),
            "preexisting response in fresh collection")
    require(run.returncode == int(bool(result["missing"] or result["source_errors"])),
            "collector transport result mismatch")
    return packet, result


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    if args not in (["--probe"], ["--collect-json"], ["--check"]):
        print("Use --probe, --collect-json or --check. Fixed public close only.", file=sys.stderr)
        return 2
    try:
        if args == ["--check"]:
            result = review(_decode(sys.stdin.read(MAX_PACKET+1)), now())
            output = dict(result, mode="offline_recheck")
        else:
            start = perf_counter()
            packet, result = fetch()
            output = (packet if args == ["--collect-json"] else
                      dict(result, mode="network_probe", elapsed_ms=round((perf_counter()-start)*1000)))
        print(dumps(output))
        return 0 if result["complete"] else 1
    except (ValueError, OSError, ArithmeticError, RecursionError, TypeError, CalendarUnavailable,
            subprocess.SubprocessError):
        print("No verified public close. Check calendar, capture window and source availability.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
