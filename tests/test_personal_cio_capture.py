"""Same-day posting and recovery counterexamples, using only temporary synthetic files."""
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools import cio_public_feed, cio_trial_rehearsal
from tools.personal_cio import (CapturedValuation, Ledger, attribute, build_brief, build_valuation,
                                capture_journal, diff_valuations, evaluate_risk, reconcile_valuations, return_curve)
from tools.personal_cio.models import LedgerError, dumps, loads
from tools.personal_cio.trial import DAYS, replay_exercise, temp_base

A, B = DAYS[:2]
OPEN, NOON, CLOSE = A+"T21:00:00+08:00", B+"T12:00:00+08:00", B+"T21:00:00+08:00"


def deposit(uid, day, value):
    return dict(kind="deposit", account="demo", day=day, event_id=uid, amount=value)


def statement(uid, day, value):
    return dict(kind="statement", event_id=uid, day=day, equity=value)


class CaptureTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"example.sqlite"
        self.append(deposit("seed", A, 100), statement("old", A, 100))
        self.db = Ledger(self.path, readonly=True)
        self.addCleanup(self.db.close)
        self.opening = self.snapshot(capture_journal(self.db, OPEN))

    def append(self, *events):
        with Ledger(self.path) as writer:
            writer.append(events)

    def snapshot(self, receipt, clock=None):
        stamp = clock or receipt.cutoff_at
        return build_valuation(self.db, stamp[:10], stamp, [], journal_receipt=receipt)

    def test_same_day_cash_and_evening_statement_cannot_rewrite_noon(self):
        self.append(deposit("morning", B, 10))
        cutoff = capture_journal(self.db, NOON)
        mark = self.snapshot(cutoff)
        self.assertEqual(mark.total_net_assets, 110)
        def outputs(end):
            result = attribute(self.db, self.opening, end, flows_at_close=True)
            return (reconcile_valuations(self.db, self.opening, end), result,
                    return_curve(self.db, [self.opening, end], flows_at_close=True),
                    build_brief(end, result, evaluate_risk(end), session="intraday", synthetic=True))
        original = outputs(mark)
        self.assertEqual(original[0].status, "internal_only")
        self.assertFalse(original[1].externally_verified)
        self.append(deposit("afternoon", B, 5), statement("evening", B, 115))
        self.assertEqual(self.snapshot(cutoff), mark)
        self.assertEqual(outputs(mark), original)
        close = self.snapshot(capture_journal(self.db, CLOSE))
        self.assertEqual(close.total_net_assets, 115)
        self.assertEqual(outputs(close)[0].status, "verified")
        self.assertEqual(outputs(close)[1].external_net_flow, 15)
        with self.assertRaisesRegex(LedgerError, "ledger changed"):
            diff_valuations(mark, close)

    def test_same_day_late_statement_does_not_supply_a_historical_green_light(self):
        receipt = capture_journal(self.db, NOON)
        self.append(statement("later", B, 100))
        before = self.snapshot(receipt)
        after = self.snapshot(capture_journal(self.db, CLOSE))
        self.assertFalse(attribute(self.db, self.opening, before).externally_verified)
        self.assertTrue(attribute(self.db, self.opening, after).externally_verified)
        self.assertEqual(before.total_net_assets, after.total_net_assets)
        self.assertNotEqual(before.ledger_hash, after.ledger_hash)

    def test_same_journal_allows_two_price_cutoffs_and_legacy_payload_is_unchanged(self):
        noon = self.snapshot(capture_journal(self.db, NOON))
        evening = self.snapshot(capture_journal(self.db, CLOSE))
        self.assertEqual(diff_valuations(noon, evening), ())
        self.assertEqual(noon.ledger_hash, evening.ledger_hash)
        self.assertNotEqual(noon.journal_receipt.prefix_hash, evening.journal_receipt.prefix_hash)
        plain = build_valuation(self.db, B, NOON, [])
        self.assertIsInstance(noon, CapturedValuation)
        self.assertNotIn("journal_receipt", asdict(plain))
        self.assertEqual(plain.ledger_hash, noon.ledger_hash)
        self.assertNotEqual(plain.snapshot_hash, noon.snapshot_hash)
        self.assertNotIn("seed", dumps(noon.journal_receipt))

    def test_cutoff_is_exact_canonical_and_bound_to_the_prefix(self):
        receipt = capture_journal(self.db, NOON)
        self.assertEqual(capture_journal(self.db, B+"T04:00:00Z"), receipt)
        with self.assertRaises(LedgerError):
            self.snapshot(receipt, CLOSE)
        for bad in (replace(receipt, cutoff_at=CLOSE), replace(receipt, prefix_hash="0"*64),
                    replace(receipt, event_count=1), replace(receipt, event_count=-1),
                    replace(receipt, event_count=True), replace(receipt, event_count=20)):
            with self.assertRaises(LedgerError):
                self.snapshot(bad)
        with Ledger(self.path) as writer, self.assertRaises(LedgerError):
            capture_journal(writer, NOON)
        self.append(deposit("new", B, 1))
        with self.assertRaisesRegex(LedgerError, "future journal"):
            capture_journal(self.db, OPEN)

    def test_receipts_do_not_transfer_between_same_size_journals(self):
        alt = self.path.with_name("other.sqlite")
        with Ledger(alt) as writer:
            writer.append([deposit("seed", A, 90), statement("old", A, 90)])
        with Ledger(alt, readonly=True) as other:
            with self.assertRaisesRegex(LedgerError, "receipt mismatch"):
                build_valuation(other, A, OPEN, [], journal_receipt=self.opening.journal_receipt)

    def test_late_opening_item_blocks_comparison_without_overwriting_the_base(self):
        self.append(deposit("later", A, 10))
        end = self.snapshot(capture_journal(self.db, CLOSE))
        report = attribute(self.db, self.opening, end)
        self.assertIn("restated_opening", report.blocked_by)
        self.assertIsNone(report.period_return)
        with self.assertRaises(LedgerError):
            reconcile_valuations(self.db, self.opening, end)
        self.assertEqual(self.snapshot(self.opening.journal_receipt), self.opening)

    def test_rehearsal_rejects_bad_receipts_and_any_tail_beyond_the_last_capture(self):
        with TemporaryDirectory(prefix="cio-rehearsal-", dir=temp_base()) as tmp:
            folder = Path(tmp)/"source"
            cio_trial_rehearsal.seed_exercise(folder, cio_public_feed.demo_packets())
            path = folder/"rules.json"
            original = path.read_text(encoding="utf-8")
            refs = loads(original)["journal_receipts"]
            self.assertEqual(len(refs), 6)
            for bad in (refs[1:], refs[::-1], [dict(refs[0], prefix_hash="bad"), *refs[1:]]):
                path.write_text(dumps(dict(loads(original), journal_receipts=bad)), encoding="utf-8")
                with self.assertRaises(LedgerError):
                    replay_exercise(folder)
            path.write_text(original, encoding="utf-8")
            self.assertEqual(len(replay_exercise(folder)), 5)
            with Ledger(folder/"ledger.sqlite") as writer:
                writer.append([deposit("late", DAYS[-1], 1)])
            with self.assertRaisesRegex(LedgerError, "unreviewed journal tail"):
                replay_exercise(folder)
