"""No internet. Only simulated public market responses and timed child-process contracts."""
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
import unittest

from tools import cio_close_probe as probe, cio_public_feed as source
from tools.personal_cio.ledger import fingerprint
from tools.personal_cio.models import dumps, loads, LedgerError
from tools.personal_cio.trial import check_close, packet_rows

DAY = source.DAYS[0]
PRIOR = "2026-12-30"
NOW = "2027-01-02T07:00:00+08:00"
EVENING = DAY+"T21:00:00+08:00"


def packet(seen=NOW, fixture=None):
    return source._collect(fixture or source.Fixture(0), synthetic=False, clock=lambda: seen, close_day=DAY)


def seal(obj):
    obj.pop("sha256", None)
    obj["sha256"] = fingerprint(dumps(obj))
    return obj


def invoke(args, raw="", now=NOW):
    output, error = StringIO(), StringIO()
    with patch.object(probe, "now", return_value=now), patch("sys.stdin", StringIO(raw)), \
            redirect_stdout(output), redirect_stderr(error):
        code = probe.main(args)
    return code, output.getvalue(), error.getvalue()


def reply(obj, code=0):
    return SimpleNamespace(returncode=code, stdout=dumps(obj).encode())


class SessionTests(unittest.TestCase):
    def test_holiday_monday_boundary_and_utc(self):
        for at in (EVENING, NOW, "2027-01-03T23:59:59+08:00", "2027-01-04T06:59:59.999999Z"):
            self.assertEqual(probe.calendar_pair(at), (PRIOR, DAY))
        self.assertEqual(probe.calendar_pair("2027-01-04T07:00:00Z"), (DAY, "2027-01-04"))
        self.assertEqual(probe.calendar_pair("2027-01-05T21:00:00+08:00"), ("2027-01-04", "2027-01-05"))

    def test_unknown_calendar_and_ambiguous_instant_do_not_start_http(self):
        with patch.object(probe.subprocess, "run", side_effect=AssertionError):
            for at in ("2028-01-01T23:00:00+08:00", "2027-01-04T13:30:00+08:00",
                       "2027-01-04T09:15:00+08:00", "2027-01-02T09:15:00"):
                self.assertEqual(invoke(["--probe"], now=at)[0], 2)

    def test_late_response_cannot_be_accepted_as_original_or_by_simulator(self):
        captured = packet()
        self.assertEqual(captured["schema"], source.DELAYED)
        self.assertEqual({r["observed_at"] for r in captured["market"]}, {NOW})
        for cutoff in (EVENING, NOW):
            with self.assertRaises(LedgerError):
                check_close(captured, PRIOR, DAY, cutoff)
        with self.assertRaises(LedgerError):
            check_close(captured, PRIOR, DAY, EVENING, late_probe=True)
        with self.assertRaises(LedgerError):
            packet_rows(captured, DAY, NOW, origin="synthetic", late_probe=True)
        self.assertTrue(probe.review(captured, NOW)["complete"])
        self.assertEqual(probe.review(captured, NOW)["real_days"], 0)
        self.assertEqual(probe.review(captured, NOW)["observation"], "late_probe")

    def test_original_receipt_survives_later_weekend_recheck(self):
        ontime = packet(EVENING)
        self.assertEqual(ontime["schema"], source.SCHEMA)
        self.assertTrue(check_close(ontime, PRIOR, DAY, EVENING)["complete"])
        self.assertEqual(probe.review(ontime, NOW)["observation"], "same_day")
        with self.assertRaises(LedgerError):
            check_close(ontime, PRIOR, DAY, NOW, late_probe=True)

    def test_cannot_confirm_a_same_day_nav_before_close(self):
        today = packet(EVENING)
        for row in today["market"][-2:]:
            row["observed_at"] = DAY+"T06:59:59.999999Z"
        with self.assertRaisesRegex(LedgerError, "before end of session"):
            probe.review(seal(today), NOW)

    def test_duplicate_remote_fields_and_nonfinite_values_are_rejected(self):
        session = Mock()
        for raw in (b'{"ErrCode":1,"ErrCode":0,"Data":{}}', b'{"ErrCode":0,"Data":{"x":NaN}}',
                    b'{"ErrCode":0,"Data":{"a":1,"a":2}}'):
            session.get.return_value = Mock(status_code=200, content=raw)
            with self.assertRaises(ValueError):
                source.PublicSource(session).nav(source.FUNDS[0])

    def test_future_and_old_packets_stay_unusable_on_recheck(self):
        for at in ("2027-01-01T21:00:00+08:00", "2027-01-04T15:00:00+08:00"):
            with self.assertRaises(LedgerError):
                probe.review(packet(), at)
        # A forged observation before market close cannot pass even if the digest is updated.
        with self.assertRaises(LedgerError):
            probe.review(seal(dict(packet(), captured_at=DAY+"T14:59:59+08:00")), NOW)

    def test_no_backdating_or_mixed_receipt_days(self):
        for change in (dict(schema=source.SCHEMA), dict(origin="synthetic"),
                       dict(as_of="2027-01-01"), dict(captured_at=EVENING)):
            with self.assertRaises(LedgerError):
                probe.review(seal(dict(packet(), **change)), NOW)
        obj = packet()
        obj["market"][-2]["observed_at"] = obj["market"][-1]["observed_at"] = EVENING
        with self.assertRaises(LedgerError):
            probe.review(seal(obj), NOW)

    def test_stale_nav_dates_and_returns_still_require_review(self):
        for row, update in ((-2, dict(value_day="2026-12-29", nav_day="2026-12-29")),
                            (-1, dict(reported_daily_return="-0.001")),
                            (-1, dict(corporate_action_flag=True))):
            obj = packet()
            obj["market"][row].update(update)
            summary = probe.review(seal(obj), NOW)
            self.assertEqual((summary["complete"], summary["nav_review"]), (False, 1))

    def test_date_never_flows_into_requests(self):
        session = Mock()
        fixture = source.Fixture(0)
        data = [fixture.quotes().encode("gbk"), *(dumps(fixture.nav(c)).encode() for c in source.FUNDS)]
        session.get.side_effect = [Mock(status_code=200, content=b) for b in data]
        obj = packet(fixture=source.PublicSource(session))
        self.assertTrue(probe.review(obj, NOW)["complete"])
        self.assertEqual(session.get.call_count, 5)
        for query in session.get.call_args_list:
            self.assertNotIn(DAY, str(query))
            self.assertNotIn(NOW[:10], str(query))
        self.assertFalse(session.trust_env)

    def test_no_custom_target_and_bad_date_fails_before_request(self):
        src = Mock()
        for day in ("2027-01-03", "20270102", "2027-01-02", "bad", 1):
            with self.assertRaises(ValueError):
                source._collect(src, synthetic=False, clock=lambda: NOW, close_day=day)
        with self.assertRaises(ValueError):
            source._collect(src, synthetic=True, clock=lambda: NOW, close_day=DAY)
        src.quotes.assert_not_called()
        src.nav.assert_not_called()

    def test_controller_child_uses_exact_switch_and_no_input_channel(self):
        with patch.object(probe.subprocess, "run", return_value=reply(packet())) as started:
            rc, out, err = invoke(["--probe"])
            self.assertEqual((rc, err), (0, ""))
            result = loads(out)
            self.assertEqual(result["mode"], "network_probe")
            self.assertEqual((result["navs"], result["quotes"]), (4, 14))
            self.assertEqual(started.call_count, 1)
            args, options = started.call_args
            self.assertEqual(args[0][1:], ["-B", "-m", "tools.cio_public_feed", "--probe-close", DAY])
            self.assertEqual(options["stdin"], probe.subprocess.DEVNULL)
            self.assertNotIn("input", options)
            self.assertEqual(Path(options["cwd"]), Path(probe.__file__).resolve().parents[1])
            self.assertLess(options["timeout"], 60)
            self.assertNotIn("510300", out)
            self.assertNotIn("price", out)

    def test_offline_replay_no_second_http_and_no_input_echo(self):
        with patch.object(probe.subprocess, "run", return_value=reply(packet())) as started:
            rc, out, _ = invoke(["--collect-json"])
            self.assertEqual(rc, 0)
            code, summary, _ = invoke(["--check"], out)
            self.assertEqual(code, 0)
            self.assertEqual(loads(summary)["mode"], "offline_recheck")
            self.assertEqual(loads(summary)["packet_sha256"], loads(out)["sha256"])
            for args, raw in ((["--check"], "secret-payload"), (["--probe", "secret-payload"], ""),
                              (["--check"], "x"*140000), (["--check"], dumps(source.demo_packets()[0])),
                              (["--check"], dumps(dict(packet(), secret="secret-payload"))), ([], "")):
                rc, output, error = invoke(args, raw)
                self.assertEqual((rc, output), (2, ""))
                self.assertNotIn("secret-payload", error)
            self.assertEqual(started.call_count, 1)

    def test_failed_child_unavailable_and_degradation(self):
        fixture = source.Fixture(0)
        fixture.nav = Mock(side_effect=OSError())
        partial = packet(fixture=fixture)
        self.assertEqual(fixture.nav.call_count, 1)
        with patch.object(probe.subprocess, "run", return_value=reply(partial, 1)):
            code, out, _ = invoke(["--probe"])
            self.assertEqual(code, 1)
            self.assertEqual(loads(out)["missing"], 4)
        for broken in (reply(partial), reply(packet(), 2), reply(packet(EVENING)),
                       SimpleNamespace(returncode=0, stdout=b"bad-source")):
            with patch.object(probe.subprocess, "run", return_value=broken):
                rc, out, err = invoke(["--probe"])
                self.assertEqual((rc, out), (2, ""))
                self.assertNotIn("bad-source", err)

    def test_clock_reversal_or_receipt_before_request_rejected(self):
        before = "2027-01-02T06:59:59+08:00"
        for now in ((NOW, before), ("2027-01-02T07:00:01+08:00", NOW)):
            with patch.object(probe, "now", side_effect=now), \
                    patch.object(probe.subprocess, "run", return_value=reply(packet())), self.assertRaises(LedgerError):
                probe.fetch()
