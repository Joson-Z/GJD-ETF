"""Synthetic source evidence, deliveries and failure isolation. No external inputs or accounts."""
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import asdict, replace
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools import cio_public_feed as feed, cio_trial_rehearsal as exercise
from tools.personal_cio import signal_receipts as sr
from tools.personal_cio.brief import build_brief, render_markdown
from tools.personal_cio.brief_demo import END, bundle, evidence, from_bundle, rows, signal
from tools.personal_cio.cli import main
from tools.personal_cio.ledger import Ledger, fingerprint
from tools.personal_cio.models import LedgerError, dumps, loads
from tools.personal_cio.render_html import render_html
from tools.personal_cio.trial import DAYS, replay_exercise, temp_base
from tools.personal_cio.trial_preview import render_preview
from tools.personal_cio.trial_review import assess, demo_reviews


def time_at(t):
    return END+"T"+t+":00+08:00"


def observation(source="price_alerts", **overrides):
    return signal(**dict(dict(source=source, signal_id="ext-"+source, stage="triggered",
                             observed_at=time_at("18:00")), **overrides))


def make(source, observations=(), **edits):
    body = dict(protocol=sr.PROTOCOL, source=source, origin="offline", as_of=END, updated_at=time_at("20:30"),
                observed_at=time_at("20:33"), valid_until=time_at("22:00"), row_count=len(observations),
                state="complete")
    body.update(edits)
    return dict(body, digest=sr.receipt_digest(body, observations))


def packet(*signals, **overrides):
    data = bundle()
    data["signals"] = list(signals)
    data["signal_receipts"] = [
        make(name, [s for s in signals if s["source"] == name], **overrides.get(name, {}))
        for name in sr.FEEDS]
    return data


def head(data, feed="price_alerts"):
    return next(h for h in data["signal_receipts"] if h["source"] == feed)


def state(report, feed="price_alerts"):
    return next(r.state for r in report.source_checks if r.source == feed)


class ScopeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        cls.file = cls.root/"synthetic.sqlite"
        with Ledger(cls.file) as db:
            db.append(rows())
        cls.reader = Ledger(cls.file, readonly=True)
        cls.addClassCleanup(cls.reader.close)
        cls.inputs = evidence(cls.reader, bundle())

    def report(self, data, previous=None):
        return from_bundle(self.reader, data, previous=previous, require_sources=True)

    def test_four_independently_confirmed_empty_sources_allow_green(self):
        report = self.report(packet())
        self.assertEqual(report.status, "GREEN")
        self.assertEqual(report.valid_until, time_at("22:00"))
        self.assertTrue(sr.complete(report.source_checks))
        self.assertEqual(len(report.source_checks), 4)
        self.assertTrue(all(c.row_count == 0 for c in report.source_checks))
        self.assertIn("4/4", render_html(report))
        self.assertEqual(render_markdown(report).count("已核无事件"), 4)
        self.assertIn('data-until="'+time_at("22:00")+'" hidden', render_html(report))
        self.assertIn('data-until="'+time_at("22:00")+'">快照已过期',
                      render_html(report, rendered_at=time_at("22:01")))

    def test_empty_and_missing_signals_have_different_verdicts(self):
        grey = self.report(bundle())
        self.assertEqual(grey.status, "GREY")
        self.assertEqual(len(grey.unknown_scope), 4)
        self.assertTrue(all(c.state == "missing" and c.row_count is None for c in grey.source_checks))
        self.assertNotIn("规则无变化", grey.rules)
        self.assertNotIn("无需打开", grey.action)
        self.assertIn("缺回执", render_html(grey))
        self.assertIn("0/4", render_html(grey))
        for source in sr.FEEDS:
            data = packet()
            data["signal_receipts"].remove(head(data, source))
            with self.subTest(source=source):
                result = self.report(data)
                self.assertEqual((result.status, state(result, source)), ("GREY", "missing"))
                self.assertIn("3/4", render_html(result))

    def test_missing_source_does_not_suppress_red_from_risk_or_local_plan(self):
        for case in ("mixed", "red"):
            result = self.report(bundle(case))
            self.assertEqual(result.status, "RED")
            self.assertIn("价格预警缺回执", render_markdown(result))
            self.assertIn("本人决定", result.action)

    def test_malformed_feed_cannot_supply_action_or_close_another_source(self):
        other = observation("fund_review")
        data = packet(observation(), other)
        head(data)["digest"] = "a"*64
        report = self.report(data)
        self.assertEqual((report.status, state(report)), ("RED", "invalid"))
        self.assertEqual([i.members[0].source for i in report.items], ["fund_review"])
        self.assertIn("价格预警回执与明细不符", render_markdown(report))
        data = packet(observation())
        data["signals"][0]["summary"] = "<script>untrusted-row</script>"
        report = self.report(data)
        self.assertEqual((report.status, report.items), ("GREY", ()))
        self.assertNotIn("untrusted-row", dumps(report))

    def test_complete_or_partial_is_not_inferred_from_presence_of_rows(self):
        for label in ("partial", "error"):
            data = packet(price_alerts={"state":label})
            report = self.report(data)
            self.assertEqual((report.status, state(report)), ("GREY", label))
        partial = self.report(packet(observation(), price_alerts={"state":"partial"}))
        self.assertEqual((state(partial), partial.items), ("partial", ()))
        broken = self.report(packet(observation(), price_alerts={"state":"error"}))
        self.assertEqual(state(broken), "invalid")
        duplicate = packet()
        duplicate["signal_receipts"].append(head(duplicate))
        self.assertEqual(state(self.report(duplicate)), "duplicate")

    def test_prior_verdict_is_not_retracted_by_an_unverified_replacement(self):
        red = self.report(packet(observation()))
        changed = observation(stage="quote", observed_at=time_at("20:35"))
        later = dict(updated_at=time_at("20:40"), observed_at=time_at("20:42"))
        failed = self.report(packet(changed, price_alerts=dict(later, state="partial")), red)
        self.assertEqual((failed.status, failed.new_events), ("RED", ()))
        self.assertEqual(failed.open_items[0].stage, "triggered")
        self.assertTrue(failed.unknown_scope)
        current = self.report(packet(changed, price_alerts=later), failed)
        self.assertEqual(current.status, "YELLOW")
        self.assertEqual(current.items[0].stage, "quote")
        self.assertEqual(current.unknown_scope, ())

    def test_prior_scope_cannot_be_removed_by_omitting_the_parameter(self):
        first = self.report(packet())
        for r in (from_bundle(self.reader, bundle(), previous=first),
                  build_brief(*self.inputs, previous=first)):
            self.assertEqual(r.status, "GREY")
            self.assertEqual(len(r.source_checks), 4)

    def test_bound_to_source_day_cutoff_and_local_observation(self):
        earlier = lambda time: time_at(time).replace(END, "2027-01-06")
        tests = [
            (dict(updated_at=time_at("20:36")), "invalid"),
            (dict(updated_at=time_at("14:59")), "early"),
            (dict(as_of="2027-01-06", updated_at=earlier("20:30"), observed_at=earlier("21:00"),
                  valid_until=earlier("22:00")), "wrong_day"),
            (dict(observed_at=time_at("21:01")), "late"),
            (dict(valid_until=time_at("20:59")), "expired"),
            (dict(valid_until=time_at("21:00")), "ok"),
            (dict(valid_until="2027-01-08T20:31:00+08:00"), "invalid"),
            (dict(updated_at="2027-01-07T12:30:00Z", observed_at="2027-01-07T13:00:00Z"), "ok"),
            (dict(updated_at="2027-01-07T12:30:00"), "invalid"),
            (dict(updated_at="2027-01-07T12:30:00+24:00"), "invalid"),
            (dict(observed_at=time_at("21:00"), valid_until=time_at("20:59")), "expired")]
        for options, expected in tests:
            with self.subTest(changes=options):
                result = self.report(packet(price_alerts=options))
                self.assertEqual(state(result), expected)
                self.assertEqual(result.status == "GREEN", expected == "ok")

    def test_cutoff_rejects_partial_packet_instead_of_declaring_zero(self):
        for value in ("20:31", "21:30"):
            data = packet(observation(observed_at=time_at(value)))
            self.assertEqual(state(self.report(data)), "invalid")
        for changed in (dict(row_count=True), dict(row_count=0), dict(protocol="other"),
                        dict(origin="synthetic"), dict(path="not-a-path"), dict(as_of=None)):
            with self.subTest(changes=changed):
                self.assertEqual(state(self.report(packet(observation(), price_alerts=changed))), "invalid")
        forged = packet(observation(stage="actual_filled"))
        self.assertEqual(state(self.report(forged)), "invalid")

    def test_rows_and_order_cannot_hide_omissions_or_duplicate_signal_ids(self):
        a = observation()
        b = observation(symbol="E", signal_id="second", stage="near")
        data = packet(a, b)
        original = self.report(data)
        data["signals"].reverse()
        data["signal_receipts"].reverse()
        self.assertEqual(original, self.report(data))
        self.assertEqual(state(self.report(packet(a, a))), "invalid")
        self.assertEqual(state(self.report(packet(a, dict(b, signal_id=a["signal_id"],
                                                        observed_at=time_at("19:15"))))), "invalid")
        data["signals"].clear()
        self.assertEqual(state(self.report(data)), "invalid")

    def test_source_capture_refresh_does_not_change_deadline_or_repeat_notice(self):
        one = self.report(packet(observation()))
        newer = self.report(packet(observation(), price_alerts={"observed_at":time_at("20:55")}), one)
        self.assertEqual((newer.valid_until, newer.new_events), (one.valid_until, ()))
        self.assertNotEqual(newer.evidence_hash, one.evidence_hash)
        again = self.report(packet(observation(), price_alerts={"observed_at":time_at("20:54")}), newer)
        self.assertEqual(state(again), "rollback")
        late = self.report(packet(observation(), price_alerts={
            "observed_at":time_at("20:56"), "valid_until":time_at("22:01")}), newer)
        self.assertEqual(state(late), "conflict")

    def test_cannot_rollback_or_rewrite_an_accepted_empty_source_across_outages(self):
        good = self.report(packet())
        gap = self.report(bundle(), good)
        self.assertEqual(state(gap), "missing")
        old = self.report(packet(observation(), price_alerts={"updated_at":time_at("20:29")}), gap)
        self.assertEqual((state(old), old.items), ("rollback", ()))
        altered = self.report(packet(observation()), old)
        self.assertEqual((state(altered), altered.items), ("conflict", ()))
        newer = self.report(packet(observation(), price_alerts={"updated_at":time_at("20:31")}), altered)
        self.assertEqual((state(newer), newer.status), ("ok", "RED"))
        self.assertEqual(len(newer.new_events), 1)

    def test_complete_book_filtered_only_after_source_verified(self):
        r = self.report(packet(observation(symbol="OUTSIDE", signal_id="hidden")))
        self.assertTrue(sr.complete(r.source_checks))
        self.assertEqual((r.filtered_count, r.status, len(r.items)), (1, "GREEN", 0))
        self.assertNotIn("OUTSIDE", render_markdown(r))
        dropped = packet(observation(symbol="OUTSIDE", signal_id="hidden"))
        dropped["signals"].clear()
        self.assertEqual(self.report(dropped).status, "GREY")

    def test_simulation_and_radar_triggers_stay_observations(self):
        for source in ("five_strategies", "market_radar"):
            current = self.report(packet(observation(source)))
            self.assertEqual(current.status, "YELLOW")
            self.assertFalse(current.items[0].review)
        x = self.report(packet(observation("five_strategies", stage="paper_settled")))
        self.assertIn("纸面模拟结算", x.action)
        self.assertNotIn("实际成交", x.action)

    def test_unknown_sources_nested_paths_null_receipts_and_implicit_plans_rejected(self):
        valid = packet()
        for key, bad in (("signal_receipts", ["external"]), ("signal_receipts", None),
                         ("signal_receipts", [{"source":"other"}]), ("signals", [{"source":"registered_plans"}]),
                         ("signals", ["file.json"]), ("signals", [{"source":[]}])):
            with self.assertRaises(LedgerError):
                self.report(dict(valid, **{key:bad}))
        del valid["registered_plans"]
        with self.assertRaises(LedgerError):
            self.report(valid)

    def test_intraday_age_cap_and_live_deadline_cannot_be_extended(self):
        def check(ts, cutoff):
            r = sr.synthetic_silence(END, time_at(ts), time_at("21:00"))
            return sr.verify_sources([], r, as_of=END, cutoff_at=time_at(cutoff),
                                     session="intraday", synthetic=True)[0]
        self.assertTrue(sr.complete(check("13:00", "13:15")))
        self.assertEqual(check("13:00", "13:15")[0].valid_until, time_at("13:15"))
        self.assertTrue(all(x.state == "expired" for x in check("13:00", "13:16")))
        self.assertEqual(check("14:52", "14:57")[0].valid_until, END+"T14:59:59.999999+08:00")
        self.assertTrue(all(x.state == "expired" for x in check("14:52", "15:00")))

    def test_fixture_receipts_cannot_pass_the_non_demo_cli(self):
        r = sr.synthetic_silence(END, time_at("20:10"), time_at("21:45"))
        invalid = self.report(dict(bundle(), signal_receipts=r))
        self.assertEqual(invalid.status, "GREY")
        self.assertTrue(all(x.state == "invalid" for x in invalid.source_checks))
        valid = from_bundle(self.reader, dict(bundle(), signal_receipts=r), synthetic=True)
        self.assertEqual(valid.status, "GREEN")
        with self.assertRaises(LedgerError):
            self.report(packet(), valid)

    def test_cli_uses_strict_scope_even_without_receipts_and_does_not_write(self):
        before = self.file.read_bytes()
        p = self.root/"external.json"
        def run(data):
            p.write_text(dumps(data), encoding="utf-8")
            out, err = StringIO(), StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                rc = main(["brief", "--db", str(self.file), "--input", str(p), "--format", "json"])
            self.assertEqual((rc, err.getvalue()), (0, ""))
            return loads(out.getvalue())
        self.assertEqual(run(bundle())["status"], "GREY")
        self.assertEqual(run(packet())["journal_scope"], "missing")
        self.assertEqual(run(packet())["status"], "GREY")
        self.assertEqual(run(bundle("red"))["status"], "RED")
        self.assertEqual(before, self.file.read_bytes())


class TrialSourceChecks(unittest.TestCase):
    def play(self, omit_day=None):
        with TemporaryDirectory(prefix="cio-rehearsal-", dir=temp_base()) as tmp:
            source = Path(tmp)/"source"
            exercise.seed_exercise(source, feed.demo_packets())
            if omit_day:
                file = source/"rules.json"
                data = loads(file.read_text(encoding="utf-8"))
                data["signal_receipts"].pop(omit_day)
                file.write_text(dumps(data), encoding="utf-8")
            return replay_exercise(source)

    def review(self, sessions):
        return assess(sessions, demo_reviews(sessions), cutoff_at=DAYS[-1]+"T22:00:00+08:00")

    def test_simulated_complete_no_event_deliveries_are_proven_each_day(self):
        sessions = self.play()
        self.assertTrue(all(sr.complete(r.source_checks) for r, _ in sessions))
        self.assertEqual(self.review(sessions)["source_gap_days"], 0)
        self.assertEqual(render_preview(sessions).count("外部来源核对 · 4/4"), 5)

    def test_missing_receipts_block_trial_progress_despite_perfect_journal(self):
        sessions = self.play(DAYS[1])
        self.assertTrue(all(ok for _, ok in sessions))
        self.assertEqual(sessions[0][0].status, "GREY")
        report = self.review(sessions)
        self.assertEqual((report["state"], report["source_gap_days"], report["complete"]), ("waiting", 1, 4))
        self.assertEqual((report["real_days"], report["authorized"]), (0, False))
        with self.assertRaises(LedgerError):
            render_preview(sessions)

    def test_review_independently_detects_false_green_even_after_rehashing(self):
        sessions = self.play(DAYS[1])
        bad = replace(sessions[0][0], status="GREEN", unknown_scope=())
        body = asdict(bad)
        body.pop("report_hash")
        forged = replace(bad, report_hash=fingerprint(dumps(body)))
        review = self.review(((forged, True), *sessions[1:]))
        self.assertEqual(review["state"], "pause")
        self.assertIn("false_green", review["stops"])

    def test_lost_sources_on_triggered_day_do_not_remove_action_or_advance_readiness(self):
        sessions = self.play(DAYS[4])
        self.assertEqual(sessions[3][0].status, "RED")
        self.assertEqual(len(sessions[3][0].unknown_scope), 4)
        self.assertEqual(self.review(sessions)["state"], "waiting")


if __name__ == "__main__":
    unittest.main()
