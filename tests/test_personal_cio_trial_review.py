"""The five-day feedback exercise may never advance a real account."""
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools import cio_public_feed as feed, cio_trial_rehearsal as rehearsal
from tools.personal_cio.models import LedgerError, dumps
from tools.personal_cio.trial import DAYS, replay_exercise, temp_base
from tools.personal_cio.trial_review import STOPS, assess, demo_reviews, demonstrate


END = DAYS[-1]+"T22:00:00+08:00"


class ReviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with TemporaryDirectory(prefix="cio-rehearsal-", dir=temp_base()) as temp:
            source = Path(temp)/"source"
            rehearsal.seed_exercise(source, feed.demo_packets())
            cls.sessions = replay_exercise(source)
        cls.reviews = demo_reviews(cls.sessions)
        cls.first = cls.reviews[0]

    def evaluate(self, *answers, sessions=None, cutoff=END):
        return assess(self.sessions if sessions is None else sessions, answers, cutoff_at=cutoff)

    def test_no_answer_and_explicit_zero_are_distinct(self):
        empty = self.evaluate()
        self.assertEqual((empty["state"], empty["pending"], empty["unreviewed_safety"]), ("waiting", 5, 5))
        for field in [empty["readable_30s"], empty["missing_decisions"], empty["unexplained_revisions"],
                      *empty["feedback"].values()]:
            self.assertEqual(field, dict(known=0, total=None))
        first = self.evaluate(self.first)
        self.assertEqual(first["feedback"]["false_alerts"], dict(known=1, total=0))
        self.assertEqual(first["feedback"]["useful"], dict(known=1, total=1))
        self.assertEqual(first["unreviewed_safety"], 4)

    def test_missing_entries_are_not_counted_as_complete(self):
        for field in ("read_seconds", "impact_clear", "plan_clear", "next_clear", "useful", "extra_checks",
                      "avoided_checks", "false_alerts", "missed_alerts", "repeated_alerts",
                      "revision", "decision", "incidents"):
            row = replace(self.first, **{field: None})
            with self.subTest(field=field):
                result = self.evaluate(row, *self.reviews[1:])
                self.assertEqual((result["answered"], result["complete"], result["pending"]), (5, 4, 1))
                self.assertEqual(result["state"], "waiting")

    def test_threshold_is_inclusive_and_requires_all_three_answers(self):
        for secs, success in ((29, 1), (30, 1), (31, 0)):
            r = self.evaluate(replace(self.first, read_seconds=secs))
            self.assertEqual(r["readable_30s"], dict(known=1, total=success))
        for name in ("impact_clear", "plan_clear", "next_clear"):
            failure = self.evaluate(replace(self.first, **{name: False}))
            self.assertEqual(failure["readable_30s"], dict(known=1, total=0))
            missing = self.evaluate(replace(self.first, **{name: None}))
            self.assertEqual(missing["readable_30s"], dict(known=0, total=None))

    def test_completed_feedback_does_not_imply_success_or_permission(self):
        result = self.evaluate(*self.reviews)
        self.assertEqual((result["state"], result["complete"]), ("manual_review", 5))
        self.assertEqual(result["readable_30s"], dict(known=5, total=3))
        self.assertEqual(result["feedback"]["useful"], dict(known=5, total=4))
        self.assertFalse(result["authorized"])
        self.assertEqual(result["real_days"], 0)
        self.assertEqual(result["mode"], "synthetic")
        self.assertNotIn("passed", result)

    def test_negative_outcomes_remain_visible(self):
        bad = replace(self.first, revision="unexplained", decision="missing", false_alerts=3,
                      useful=False, missed_alerts=1, repeated_alerts=2)
        review = self.evaluate(bad, *self.reviews[1:])
        self.assertEqual(review["feedback"]["repeated_alerts"], dict(known=5, total=2))
        self.assertEqual(review["feedback"]["missed_alerts"]["total"], 1)
        self.assertEqual(review["feedback"]["false_alerts"]["total"], 3)
        self.assertEqual(review["unexplained_revisions"], dict(known=5, total=1))
        self.assertEqual(review["missing_decisions"], dict(known=5, total=1))
        self.assertEqual(review["state"], "manual_review")

    def test_failure_stays_visible_after_a_correction_even_with_unanswered_items(self):
        for issue in STOPS:
            row = replace(self.first, incidents=(issue,), read_seconds=None)
            self.assertEqual(self.evaluate(row)["state"], "pause")
            edit = replace(self.first, replaces=row.digest, reviewed_at=row.day+"T21:30:00+08:00")
            result = self.evaluate(row, edit, *self.reviews[1:])
            self.assertEqual(result["state"], "pause")
            self.assertEqual(result["stops"], [issue])
            self.assertEqual(result["edits"], 1)

    def test_integrity_mode_and_accounting_are_independent(self):
        report = self.sessions[0][0]
        for mutation in (replace(report, synthetic=False), replace(report, include_amounts=True),
                         replace(report, action="changed")):
            with self.assertRaises(LedgerError):
                self.evaluate(sessions=((mutation, True),))
        for i in (0, 2):
            modified = list(self.sessions)
            modified[i] = (modified[i][0], False)
            result = self.evaluate(*self.reviews, sessions=modified)
            self.assertEqual((result["balanced"], result["complete"]), (4, 4))
            self.assertEqual(result["state"], "pause" if i == 0 else "waiting")
        with self.assertRaises(LedgerError):
            self.evaluate(sessions=((report, 1),))

    def test_replays_identical_reordered_or_conflicting(self):
        base = self.evaluate(*self.reviews)
        self.assertEqual(self.evaluate(*self.reviews[::-1], *self.reviews, sessions=self.sessions*2), base)
        with self.assertRaises(LedgerError):
            self.evaluate(self.first, replace(self.first, extra_checks=2))
        with self.assertRaises(LedgerError):
            self.evaluate(sessions=(*self.sessions, (self.sessions[0][0], False)))

    def test_revisions_require_one_forward_chain_no_forks_or_reset_of_read_time(self):
        original = self.first
        revised = replace(original, replaces=original.digest, useful=False, reviewed_at=original.day+"T21:12:00+08:00")
        self.assertEqual(self.evaluate(original, revised, original, revised)["feedback"]["useful"]["total"], 0)
        fork = replace(revised, reviewed_at=original.day+"T21:13:00+08:00")
        for args in ((revised,), (original, revised, fork),
                     (original, replace(revised, read_at=original.day+"T21:08:00+08:00")),
                     (original, replace(revised, reviewed_at=original.reviewed_at))):
            with self.assertRaises(LedgerError):
                self.evaluate(*args)

    def test_unseen_or_different_report_rejected(self):
        for changes in (dict(day=DAYS[0]), dict(day=DAYS[2]), dict(report_hash=self.reviews[2].report_hash),
                        dict(reviewed_at=DAYS[-1]+"T22:00:00.000001+08:00"), dict(read_at="invalid"),
                        dict(reviewed_at=self.first.day+"T21:01:00+08:00"),
                        dict(read_at=self.first.day+"T21:00:01+08:00")):
            with self.assertRaises(LedgerError):
                self.evaluate(replace(self.first, **changes))
        with self.assertRaises(LedgerError):
            self.evaluate(cutoff=self.first.reviewed_at)
        self.assertEqual(self.evaluate(self.first, sessions=self.sessions[:1],
                                       cutoff=self.first.reviewed_at)["complete"], 1)

    def test_expired_reads_are_not_timed_but_incidents_still_stop(self):
        end = datetime.fromisoformat(self.sessions[0][0].valid_until)
        late = (end+timedelta(microseconds=1)).isoformat()
        old = replace(self.first, read_at=late, reviewed_at=late, incidents=("missed_critical",))
        result = self.evaluate(old)
        self.assertEqual((result["expired_reads"], result["complete"], result["state"]), (1, 0, "pause"))
        self.assertEqual(result["readable_30s"]["known"], 0)
        on_time = replace(old, read_at=end.isoformat(), incidents=())
        self.assertEqual(self.evaluate(on_time)["complete"], 1)

    def test_equivalent_timezones_are_idempotent(self):
        day = self.first.day
        other = replace(self.first, read_at=day+"T13:02:00Z", reviewed_at=day+"T13:05:00Z")
        self.assertEqual(other.digest, self.first.digest)
        self.assertEqual(self.evaluate(other, self.first), self.evaluate(self.first))

    def test_no_free_text_implicit_conversions_or_unexpected_fields(self):
        for bad in (dict(useful=1), dict(read_seconds=True), dict(impact_clear="clear"),
                    dict(read_seconds=0), dict(extra_checks=-1), dict(extra_checks=True),
                    dict(extra_checks=2.5), dict(read_seconds=121), dict(decision="../other"),
                    dict(incidents=["duplicate_booking"]), dict(incidents=("unknown",)),
                    dict(incidents=("false_green", "false_green")), dict(revision="other")):
            with self.subTest(field=next(iter(bad))), self.assertRaises(LedgerError):
                self.evaluate(replace(self.first, **bad))
        with self.assertRaises(LedgerError):
            self.evaluate("unknown.json")

    def test_demo_summary_has_no_brief_details_and_no_real_mode(self):
        result = demonstrate(self.sessions)
        self.assertTrue(result["fictional_feedback_only"])
        self.assertEqual(result["unanswered"], "waiting")
        self.assertEqual(result["incident"], "pause")
        for value in (self.first.report_hash, self.first.day, self.first.digest, "510300", "011840"):
            self.assertNotIn(value, dumps(result))
        with self.assertRaises(LedgerError):
            rehearsal.rehearse(preview=True, review_demo=True)
