"""Five-day review on fixed synthetic sessions. No file access or private input channel."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import re

from .brief import BriefReport, _integrity
from .ledger import fingerprint
from .market_feed import instant
from .models import dumps, iso, require
from .signal_receipts import complete as sources_complete
from .trial import DAYS


STOPS = ("duplicate_booking", "false_green", "missed_critical", "private_disclosure")
COUNTS = ("extra_checks", "avoided_checks", "false_alerts", "missed_alerts", "repeated_alerts")
QUESTIONS = ("impact_clear", "plan_clear", "next_clear")


@dataclass(frozen=True, kw_only=True)
class Review:
    """One immutable response. None means unanswered, including for safety checks."""
    day: str
    report_hash: str
    read_at: str
    reviewed_at: str
    replaces: str | None = None
    read_seconds: int | None = None
    impact_clear: bool | None = None
    plan_clear: bool | None = None
    next_clear: bool | None = None
    useful: bool | None = None
    extra_checks: int | None = None
    avoided_checks: int | None = None
    false_alerts: int | None = None
    missed_alerts: int | None = None
    repeated_alerts: int | None = None
    revision: str | None = None
    decision: str | None = None
    incidents: tuple[str, ...] | None = None

    @property
    def digest(self):
        return fingerprint(dumps(replace(self, read_at=instant(self.read_at), reviewed_at=instant(self.reviewed_at))))


def _validate(row, report, cutoff):
    require(row.report_hash == report.report_hash, "answer belongs to another brief version")
    read, recorded = instant(row.read_at), instant(row.reviewed_at)
    require(report.cutoff_at <= read <= recorded <= cutoff, "invalid answer chronology")
    if row.read_seconds is not None:
        gap = datetime.fromisoformat(read) - datetime.fromisoformat(report.cutoff_at)
        require(type(row.read_seconds) is int and 1 <= row.read_seconds <= 86400
                and timedelta(seconds=row.read_seconds) <= gap,
                "invalid elapsed reading time")
    for name in (*QUESTIONS, "useful"):
        value = getattr(row, name)
        require(value is None or type(value) is bool, "explicit answer required")
    for name in COUNTS:
        value = getattr(row, name)
        require(value is None or type(value) is int and 0 <= value <= 86400, "invalid daily count")
    require(row.revision in (None, "none", "explained", "unexplained")
            and row.decision in (None, "unchanged", "recorded", "missing"), "invalid review code")
    if row.incidents is not None:
        require(type(row.incidents) is tuple and all(i in STOPS for i in row.incidents)
                and row.incidents == tuple(sorted(set(row.incidents))), "invalid safety checklist")
    require(row.replaces is None or type(row.replaces) is str and re.fullmatch("[a-f0-9]{64}", row.replaces),
            "invalid prior review reference")
    return replace(row, read_at=read, reviewed_at=recorded)


def _sessions(replays, cutoff):
    sessions = {}
    for report, balanced in replays:
        _integrity(report, BriefReport)
        require(report.synthetic is True and report.include_amounts is False and type(balanced) is bool
                and report.session == "post_close" and report.as_of in DAYS[1:]
                and report.cutoff_at[:10] == report.as_of and report.cutoff_at <= cutoff,
                "expected a visible synthetic close")
        pair = (report, balanced)
        require(sessions.setdefault(report.as_of, pair) == pair, "conflicting daily evidence")
    return sessions


def assess(replays, responses=(), *, cutoff_at):
    """Return only counts. A fifth response opens manual review and never activates anything."""
    cutoff = instant(cutoff_at)
    sessions = _sessions(replays, cutoff)
    stops, unique, latest = set(), set(), {}
    gaps = {day for day, (report, _) in sessions.items() if not sources_complete(report.source_checks)}
    unbound = {day for day, (report, _) in sessions.items() if report.journal_scope != "captured"}
    for report, balanced in sessions.values():
        if report.status == "GREEN" and (
                report.unknown_scope or not balanced or report.valid_until < report.cutoff_at
                or report.as_of in gaps or report.as_of in unbound):
            stops.add("false_green")
    for row in responses:
        require(type(row) is Review and iso(row.day) in sessions, "unknown exercise day")
        answer = _validate(row, sessions[row.day][0], cutoff)
        identity = answer.digest
        if identity in unique:
            continue
        old = latest.get(answer.day)
        require(answer.replaces == (old.digest if old else None), "missing or forked revision")
        if old:
            require(answer.reviewed_at > old.reviewed_at and answer.read_at == old.read_at,
                    "revision cannot reset the reading clock")
        unique.add(identity)
        # A later correction cannot clear a previously observed serious incident.
        stops.update(answer.incidents or ())
        latest[answer.day] = answer

    def complete(row):
        fields = (*QUESTIONS, *COUNTS, "read_seconds", "useful", "incidents", "revision", "decision")
        return all(getattr(row, field) is not None for field in fields)

    def total(name, issue=None):
        values = [getattr(row, name) for row in latest.values() if getattr(row, name) is not None]
        if issue is not None:
            values = [v == issue for v in values]
        return dict(known=len(values), total=sum(values) if values else None)

    eligible = [r for r in latest.values() if r.read_at <= sessions[r.day][0].valid_until]
    timed = [r for r in eligible if r.read_seconds is not None and
             all(getattr(r, key) is not None for key in QUESTIONS)]
    quick = sum(r.read_seconds <= 30 and all(getattr(r, k) for k in QUESTIONS) for r in timed)
    finished = sum(complete(r) and sessions[r.day][1] and r.day not in (gaps | unbound) for r in eligible)
    target = len(DAYS)-1
    state = "pause" if stops else "manual_review" if finished == target else "waiting"
    return dict(mode="synthetic", real_days=0, authorized=False, state=state, target=target,
                reports=len(sessions), balanced=sum(ok for _, ok in sessions.values()), source_gap_days=len(gaps),
                missing_journal_days=len(unbound),
                answered=len(latest), complete=finished, pending=target-finished,
                expired_reads=len(latest)-len(eligible), edits=len(unique)-len(latest),
                readable_30s=dict(known=len(timed), total=quick if timed else None),
                feedback={k: total(k) for k in (*QUESTIONS, "useful", *COUNTS)},
                unreviewed_safety=target-sum(r.incidents is not None for r in latest.values()),
                unexplained_revisions=total("revision", "unexplained"),
                missing_decisions=total("decision", "missing"),
                stops=sorted(stops))


def demo_reviews(replays):
    """Fully fabricated responses for exercising the counters. Never a user survey."""
    examples = []
    for i, (report, _) in enumerate(replays):
        day = report.as_of
        examples.append(Review(day=day, report_hash=report.report_hash,
                               read_at=day+"T21:02:00+08:00", reviewed_at=day+"T21:05:00+08:00",
                               read_seconds=(25, 30, 31, 22, 29)[i], impact_clear=True,
                               plan_clear=True, next_clear=i != 4, useful=i != 2, extra_checks=int(i == 2),
                               avoided_checks=int(i == 0), false_alerts=0, missed_alerts=0,
                               repeated_alerts=0, revision="none", decision="unchanged", incidents=()))
    return tuple(examples)


def demonstrate(replays):
    """Self-check the three paths. No supporting data, timing or decisions are persisted."""
    cutoff = DAYS[-1]+"T22:00:00+08:00"
    samples = demo_reviews(replays)
    start = assess(replays, cutoff_at=cutoff)
    full = assess(replays, samples, cutoff_at=cutoff)
    incident = replace(samples[0], incidents=("duplicate_booking",))
    paused = assess(replays, [incident], cutoff_at=cutoff)
    require(start["state"] == "waiting" and start["readable_30s"]["total"] is None
            and full["state"] == "manual_review" and full["readable_30s"] == {"known": 5, "total": 3}
            and paused["state"] == "pause", "synthetic review mismatch")
    return dict(fictional_feedback_only=True, real_days=0, authorized=False,
                unanswered=start["state"], example=full, incident=paused["state"])
