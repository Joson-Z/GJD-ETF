"""Three independent receipt times, synthetic only. Uses the same CLI as an offline briefing."""
from contextlib import redirect_stdout, redirect_stderr
from copy import deepcopy
from dataclasses import asdict, replace
from decimal import Decimal
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools.personal_cio.attribution import attribute
from tools.personal_cio.brief_demo import END, NOON, START, bundle, demo, evidence, from_bundle, rows, stamp
from tools.personal_cio.cli import main
from tools.personal_cio.ledger import Ledger
from tools.personal_cio.models import LedgerError, dumps, loads
from tools.personal_cio.signal_receipts import FEEDS, PROTOCOL, receipt_digest
from tools.personal_cio.valuation import (
    build_valuation, capture_journal, diff_valuations, statement_only_revisions)


def verified_scope():
    # Fabricated here to test ordinary CLI inputs, with no live producer or private data.
    result = []
    for name in FEEDS:
        capture = END+"T20:30:00+08:00"
        body = dict(source=name, origin="offline", protocol=PROTOCOL,
                    as_of=END, updated_at=capture, observed_at=capture, state="complete",
                    row_count=0, valid_until=END+"T22:00:00+08:00")
        result.append(dict(body, digest=receipt_digest(body, [])))
    return result


class BundleTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root/"fixture.sqlite"
        self.data = bundle()
        self.data["signal_receipts"] = verified_scope()
        self.add_rows(rows()[:-1])
        self.start, self.noon = self.capture(stamp(START)), self.capture(NOON)
        self.add_rows(rows()[-1:])
        self.close = self.capture(stamp(END))
        self.data["journal_receipts"] = dict(opening=asdict(self.start), earlier=asdict(self.noon),
                                             closing=asdict(self.close))
        self.db = Ledger(self.path, readonly=True)
        self.addCleanup(self.db.close)

    def add_rows(self, entries):
        with Ledger(self.path) as db:
            db.append(entries)

    def capture(self, cutoff):
        with Ledger(self.path, readonly=True) as db:
            return capture_journal(db, cutoff)

    def report(self, data, **options):
        return from_bundle(self.db, data, require_journal=True, require_sources=True, **options)

    def cli(self, current, prior=None):
        options = ["brief", "--db", str(self.path), "--format", "json"]
        for key, obj in (("--input", current), ("--prior-input", prior)):
            if obj is not None:
                file = self.root/(key[2:]+".json")
                file.write_text(dumps(obj), encoding="utf-8")
                options.extend((key, str(file)))
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(options)
        self.assertNotIn(str(self.root), err.getvalue())
        return code, out.getvalue(), err.getvalue()

    def test_separate_statement_changes_book_evidence_but_not_market_pnl(self):
        closing, result, _ = evidence(self.db, self.data)
        midday = build_valuation(self.db, END, NOON, self.data["market"], journal_receipt=self.noon)
        self.assertNotEqual(closing.ledger_hash, midday.ledger_hash)
        self.assertEqual(result.revision_from_hash, midday.snapshot_hash)
        self.assertTrue(result.opening_verified and result.externally_verified and result.journal_captured)
        self.assertEqual(result.investment_pnl, Decimal("76"))
        changes = {c.symbol:c.difference for c in result.revisions if c.estimated_to_confirmed}
        self.assertEqual(changes, dict(A=Decimal("17"), B=Decimal("-16")))
        self.assertEqual(self.report(self.data).journal_scope, "captured")
        self.assertIn("估算→确权", self.report(self.data).impact)
        self.assertEqual(self.report(self.data).status, "GREEN")
        # The two-snapshot interface cannot inspect intervening rows and stays strict.
        with self.assertRaisesRegex(LedgerError, "ledger changed"):
            diff_valuations(midday, closing)
        with self.assertRaisesRegex(LedgerError, "snapshot integrity"):
            statement_only_revisions(midday, replace(closing, accounts=()), self.db.history())

    def test_two_receipts_when_no_intraday_comparison_is_requested(self):
        obj = deepcopy(self.data)
        obj.pop("earlier_at")
        obj["journal_receipts"].pop("earlier")
        current, result, _ = evidence(self.db, obj)
        self.assertTrue(result.journal_captured)
        self.assertEqual(result.revisions, ())
        self.assertIsNone(result.revision_from_hash)
        self.assertEqual(current.journal_receipt, self.close)
        self.assertEqual(self.report(obj).status, "GREEN")

    def test_late_statement_does_not_backfill_an_intraday_view(self):
        data = bundle(session="intraday")
        data["journal_receipts"] = dict(opening=asdict(self.start), closing=asdict(self.noon))
        early, result, _ = evidence(self.db, data)
        self.assertTrue(result.journal_captured)
        self.assertEqual(early.journal_receipt.event_count, self.close.event_count-1)
        self.assertFalse(result.externally_verified)
        self.assertEqual(self.db.history()[-1]["kind"], "statement")

    def test_nominally_balanced_unbound_bundle_is_grey_and_hides_attribution(self):
        data = deepcopy(self.data)
        del data["journal_receipts"]
        r = self.report(data)
        self.assertEqual((r.status, r.journal_scope), ("GREY", "missing"))
        self.assertNotIn("估算→确权", r.impact)
        self.assertNotIn("无需打开", r.action)
        self.assertIn("账本时点回执", "".join(r.unknown_scope))
        red = self.report(dict(data, registered_plans=bundle("red")["registered_plans"]))
        self.assertEqual(red.status, "RED")
        self.assertIn("账本时点回执", "".join(red.unknown_scope))
        self.assertEqual(from_bundle(self.db, data, previous=self.report(self.data)).status, "GREY")

    def test_extra_missing_swapped_or_nested_capture_files_rejected(self):
        refs = self.data["journal_receipts"]
        bad = [None, ["some-file"], dict(refs, outsider={}), dict(refs, closing="file"),
               dict(refs, earlier=dict(refs["earlier"], path="file")),
               dict(opening=refs["opening"], closing=refs["closing"]),
               dict(refs, earlier=refs["closing"], closing=refs["earlier"]),
               dict(refs, earlier=dict(refs["earlier"], event_count=True))]
        for value in bad:
            with self.assertRaises(LedgerError):
                self.report(dict(self.data, journal_receipts=value))

    def test_every_receipt_is_checked_independently(self):
        for key in ("earlier", "opening", "closing"):
            for change in ({"event_count":0}, {"prefix_hash":"f"*64}, {"cutoff_at":END+"T21:00:01+08:00"}):
                data = deepcopy(self.data)
                data["journal_receipts"][key].update(change)
                with self.subTest(role=key, change=change), self.assertRaises(LedgerError):
                    self.report(data)

    def test_earlier_time_must_be_strictly_between_endpoints(self):
        data = deepcopy(self.data)
        data["earlier_at"] = data["closing"]["cutoff_at"]
        data["journal_receipts"]["earlier"] = asdict(self.close)
        with self.assertRaisesRegex(LedgerError, "unordered journal"):
            self.report(data)

    def test_new_cash_or_an_offsetting_ledger_pair_is_not_a_price_revision(self):
        original = self.report(self.data)
        self.add_rows([dict(kind="deposit", day=END, account="demo", event_id="extra", amount=2)])
        for i in range(2):
            if i:
                self.add_rows([dict(kind="withdraw", day=END, account="demo", event_id="back", amount=2)])
            revised = deepcopy(self.data)
            revised["journal_receipts"]["closing"] = asdict(self.capture(stamp(END)))
            with self.assertRaisesRegex(LedgerError, "ledger changed"):
                self.report(revised)
            self.assertEqual(self.report(self.data), original)
            with self.assertRaisesRegex(LedgerError, "unreviewed journal tail"):
                self.report(self.data, latest=True)

    def test_late_statement_must_still_reconcile_before_green(self):
        another = self.root/"incorrect.sqlite"
        fixture = rows()
        fixture[-1]["equity"] = 10000
        with Ledger(another) as writer:
            writer.append(fixture)
        data = deepcopy(self.data)
        with Ledger(another, readonly=True) as reader:
            data["journal_receipts"]["closing"] = asdict(capture_journal(reader, stamp(END)))
            result = from_bundle(reader, data, require_sources=True, require_journal=True)
        self.assertEqual(result.status, "GREY")
        self.assertIn("账未对平", "".join(result.unknown_scope))

    def test_cannot_use_statement_bridge_with_a_different_journal(self):
        other = self.root/"alternate.sqlite"
        seed = rows()
        seed[0]["event_id"] = "other"
        with Ledger(other) as writer:
            writer.append(seed)
        current, _, _ = evidence(self.db, self.data)
        mark = build_valuation(self.db, END, NOON, self.data["market"], journal_receipt=self.noon)
        with Ledger(other, readonly=True) as reader, self.assertRaisesRegex(LedgerError, "receipt mismatch"):
            statement_only_revisions(mark, current, reader.history())

    def test_cli_binds_latest_receipt_and_does_not_rewrite_the_journal(self):
        initial = self.path.read_bytes()
        code, content, error = self.cli(self.data, self.data)
        self.assertEqual((code, error), (0, ""))
        report = loads(content)
        self.assertEqual((report["status"], report["journal_scope"]), ("GREEN", "captured"))
        self.assertEqual(self.path.read_bytes(), initial)
        self.add_rows([dict(kind="deposit", day=END, account="demo", event_id="later", amount=1)])
        code, content, error = self.cli(self.data)
        self.assertEqual((code, content), (2, ""))
        self.assertIn("unreviewed journal tail", error)
        new = deepcopy(self.data)
        new["closing"]["cutoff_at"] = END+"T21:30:00+08:00"
        new["journal_receipts"]["closing"] = asdict(self.capture(new["closing"]["cutoff_at"]))
        new.pop("earlier_at")
        new["journal_receipts"].pop("earlier")
        code, output, err = self.cli(new, self.data)
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(loads(output)["status"], "GREY")

    def test_consistent_read_requires_fresh_readonly_connection(self):
        with Ledger(self.path) as writable, self.assertRaisesRegex(LedgerError, "read-only"):
            writable.pin_read()
        with Ledger(self.path, readonly=True) as db:
            db.pin_read()
            with self.assertRaisesRegex(LedgerError, "fresh"):
                db.pin_read()

    def test_captured_prior_cannot_be_reused_with_an_unrelated_same_length_ledger(self):
        prior = self.report(self.data)
        other = self.root/"other.sqlite"
        journal = rows()
        journal[0]["event_id"] = "changed"
        with Ledger(other) as writer:
            writer.append(journal[:-1])
        with Ledger(other, readonly=True) as reader:
            a, b = capture_journal(reader, stamp(START)), capture_journal(reader, NOON)
        with Ledger(other) as writer:
            writer.append(journal[-1:])
        with Ledger(other, readonly=True) as reader:
            c = capture_journal(reader, stamp(END))
            data = dict(self.data, journal_receipts=dict(opening=asdict(a), earlier=asdict(b), closing=asdict(c)))
            self.assertEqual(from_bundle(reader, data).status, "GREEN")
            with self.assertRaisesRegex(LedgerError, "journal receipt mismatch"):
                from_bundle(reader, data, previous=prior)

    def test_different_prefix_at_same_capture_time_rejected_even_after_gap(self):
        first = self.report(self.data)
        gap = self.report(bundle(), previous=first)
        self.assertEqual(gap.last_capture, first.last_capture)
        self.add_rows([dict(kind="deposit", day=END, account="demo", event_id="more", amount=1)])
        obj = deepcopy(self.data)
        obj.pop("earlier_at")
        obj["journal_receipts"].pop("earlier")
        obj["journal_receipts"]["closing"] = asdict(self.capture(stamp(END)))
        with self.assertRaisesRegex(LedgerError, "capture sequence conflict"):
            self.report(obj, previous=gap)

    def test_all_demo_sessions_use_both_receipt_types(self):
        for session in ("pre_open", "intraday", "post_close"):
            report = demo("green", session=session)
            self.assertTrue(report.synthetic)
            self.assertEqual(report.journal_scope, "captured")
            self.assertEqual(report.last_capture.cutoff_at, report.snapshot_at)
            self.assertEqual([c.state for c in report.source_checks], ["ok"]*4)

    def test_earlier_receipt_cannot_contain_more_events_than_close(self):
        market = self.data["market"]
        begin = self.data["opening_market"]
        a = build_valuation(self.db, START, stamp(START), begin, journal_receipt=self.start)
        b = build_valuation(self.db, END, stamp(END), market, journal_receipt=self.close)
        self.add_rows([dict(kind="deposit", day=END, account="demo", event_id="late-add", amount=1)])
        afternoon = build_valuation(self.db, END, NOON, market, journal_receipt=self.capture(NOON))
        with self.assertRaisesRegex(LedgerError, "unordered journal"):
            attribute(self.db, a, b, earlier_mark=afternoon)


if __name__ == "__main__":
    unittest.main()
