"""Synthetic end-to-end evidence, public parser fixtures and negative path cases only."""
import ast
from contextlib import redirect_stdout, redirect_stderr
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal, localcontext
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from tools import cio_public_feed as feed, cio_trial_rehearsal as rehearsal
from tools.personal_cio import trial
from tools.personal_cio.backup_check import build_manifest, verify_restore
from tools.personal_cio.ledger import fingerprint
from tools.personal_cio.models import LedgerError, dumps, loads
from tools.personal_cio.trial_preview import render_preview


PRIOR, DAY = feed.DAYS[:2]
END = DAY+"T21:00:00+08:00"
SEEN = DAY+"T20:55:00+08:00"
CODE = feed.FUNDS[0]


def reseal(packet):
    packet.pop("sha256", None)
    packet["sha256"] = fingerprint(dumps(packet))
    return packet


def collected(source=None):
    return feed._collect(source or feed.Fixture(1), synthetic=False, clock=lambda: SEEN)


def check(packet):
    return trial.check_close(packet, PRIOR, DAY, END)


def invoke(func, args, stdin=""):
    stdout, stderr = StringIO(), StringIO()
    with redirect_stderr(stderr), redirect_stdout(stdout), patch("sys.stdin", StringIO(stdin)):
        code = func(args)
    return code, stdout.getvalue(), stderr.getvalue()


class PublicCollectorTests(unittest.TestCase):
    def test_one_way_boundary_and_demo_are_deterministic(self):
        tree = ast.parse(Path(feed.__file__).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = {node.module} if isinstance(node, ast.ImportFrom) else {n.name for n in node.names}
                self.assertLessEqual(names, {"__future__", "datetime", "decimal", "hashlib", "json",
                                             "re", "sys", "requests"})
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                self.assertNotIn(node.func.id, ("open", "input", "eval", "exec", "__import__"))
        with patch.object(feed, "PublicSource", side_effect=AssertionError):
            a = invoke(feed.main, ["--demo"])
            self.assertEqual(a, invoke(feed.main, ["--demo"]))
        self.assertEqual((a[0], a[2]), (0, ""))
        records = loads(a[1])
        self.assertEqual([r["as_of"] for r in records], list(trial.DAYS))
        for i, packet in enumerate(records):
            self.assertEqual(len(packet["market"]), 22)
            self.assertFalse(packet["missing"] or packet["errors"])
            expected = trial.DAYS[i-1] if i else "2026-12-30"
            summary = trial.check_close(packet, expected, packet["as_of"], packet["captured_at"],
                                        origin="synthetic")
            self.assertTrue(summary["complete"])
            self.assertEqual((summary["quotes"], summary["navs"]), (14, 4))

    def test_no_default_live_call_or_free_form_user_input(self):
        for func, args in ((feed.main, []), (feed.main, ["--live-public", "unlisted"]),
                           (rehearsal.main, ["--account", "unlisted"]), (trial.main, ["unlisted"])):
            with patch.object(feed, "PublicSource", side_effect=AssertionError):
                result, out, err = invoke(func, args)
            self.assertEqual((result, out), (2, ""))
            self.assertNotIn("unlisted", err)

    def test_five_fixed_requests_no_cookie_proxy_redirect_or_symbol_override(self):
        session = Mock()
        fix = feed.Fixture(1)
        content = [fix.quotes().encode("gbk"), *(dumps(fix.nav(c)).encode() for c in feed.FUNDS)]
        session.get.side_effect = [Mock(status_code=200, content=b) for b in content]
        source = feed.PublicSource(session)
        result = collected(source)
        self.assertTrue(check(result)["complete"])
        with self.assertRaises(ValueError):
            source.nav("OTHER")
        self.assertIs(session.trust_env, False)
        self.assertEqual(session.get.call_count, 5)
        self.assertEqual(session.cookies.clear.call_count, 5)
        for i, call in enumerate(session.get.call_args_list):
            self.assertEqual(call.args, (feed.NAV_URL if i else feed.QUOTE_URL,))
            self.assertFalse(call.kwargs["allow_redirects"])
            self.assertEqual(call.kwargs["timeout"], (3, 6))
            if i:
                self.assertEqual(call.kwargs["params"],
                                 dict(fundCode=feed.FUNDS[i-1], pageIndex=1, pageSize=3))
        self.assertEqual(len(feed.QUOTE_URL.split("q=")[1].split(",")), 14)
        self.assertIn("sz159928", feed.QUOTE_URL)

    def test_source_failure_is_bounded_and_missing_is_not_zero(self):
        for failure in (OSError(), Mock(status_code=403), Mock(status_code=302),
                        Mock(status_code=200, content=b'{"ErrCode":-1}'),
                        Mock(status_code=200, content=b"x"*262145)):
            session = Mock()
            session.get.side_effect = [OSError(), failure]
            packet = collected(feed.PublicSource(session))
            self.assertEqual(session.get.call_count, 2)
            self.assertEqual(packet["market"], [])
            self.assertEqual(packet["errors"], ["quotes_unavailable", "nav_source_unavailable"])
            self.assertEqual(check(packet)["missing"], 18)
            self.assertFalse(check(packet)["complete"])

    def test_one_bad_fund_does_not_discard_the_others(self):
        source = feed.Fixture(1)
        valid = source.nav
        source.nav = lambda s: {} if s == CODE else valid(s)
        packet = collected(source)
        self.assertEqual(packet["missing"], [CODE])
        self.assertEqual(packet["errors"], ["nav_invalid_"+CODE])
        self.assertEqual((check(packet)["quotes"], check(packet)["navs"]), (14, 3))

    def test_quotes_not_intraday_stale_future_zero_or_conflicting(self):
        row = feed.Fixture(1).quotes().splitlines()[0]
        result = feed._quotes(row, DAY, SEEN)
        self.assertEqual(result[0]["price"], "10.100")
        self.assertEqual(result[0]["quote_time"], DAY+"T15:00:00+08:00")
        for bad in (row.replace("150000", "145959"), row.replace("150000", "230000"),
                    row.replace("20270104", "20261231"), row.replace("~10~", "~0~"),
                    row.replace("~510300~", "~510500~"), row.replace("10.100", "NaN"),
                    row+"\n"+row.replace("10.100", "10.200"), row[:-2], row[2:]):
            self.assertEqual(feed._quotes(bad, DAY, SEEN), [])

    def test_unit_nav_reported_rate_and_corporate_action_use_actual_receipt(self):
        payload = feed.Fixture(1).nav(CODE)
        current = payload["Data"]["LSJZList"][0]
        current.update(JZZZL="1.456789", DWJZ="1.01456789", FHSP="distribution")
        with localcontext() as context:
            context.prec = 2
            prior, nav = feed._nav(CODE, payload, DAY, SEEN)
        self.assertEqual(Decimal(nav["reported_daily_return"]), Decimal("0.01456789"))
        self.assertTrue(nav["corporate_action_flag"])
        self.assertEqual(nav["price"], "1.01456789")
        self.assertNotIn("9.0000", dumps(nav))
        self.assertEqual((prior["observed_at"], nav["observed_at"]), (SEEN, SEEN))
        self.assertEqual((prior["nav_day"], nav["nav_day"]), (PRIOR, DAY))

    def test_nav_does_not_guess_unknown_fields_or_mix_funds(self):
        for bad in (dict(FCODE="no"), dict(FSRQ="2026-13-15"), dict(DWJZ="-1"), dict(DWJZ=None),
                    dict(JZZZL=""), dict(JZZZL="NaN"), dict(DWJZ="1e9")):
            payload = feed.Fixture(1).nav(CODE)
            payload["Data"]["LSJZList"][0].update(bad)
            with self.assertRaises(ValueError):
                feed._nav(CODE, payload, DAY, SEEN)
        payload = feed.Fixture(1).nav(CODE)
        rows = payload["Data"]["LSJZList"]
        rows.append(dict(rows[0], DWJZ="1.0999"))
        with self.assertRaises(ValueError):
            feed._nav(CODE, payload, DAY, SEEN)

    def test_no_clock_reversal_or_backdating_on_network_delay(self):
        times = [DAY+f"T20:00:0{i}+08:00" for i in range(7)]
        packet = feed._collect(feed.Fixture(1), synthetic=False, clock=iter(times).__next__)
        self.assertEqual(packet["captured_at"], times[-1])
        self.assertEqual({r["observed_at"] for r in packet["market"]}, set(times[1:-1]))
        self.assertTrue(check(packet)["complete"])
        for time in (DAY+"T19:59:59+08:00", feed.DAYS[2]+"T00:01:00+08:00"):
            with self.assertRaises(RuntimeError):
                feed._collect(feed.Fixture(1), synthetic=False, clock=iter([SEEN, time]).__next__)


class PacketTests(unittest.TestCase):
    def test_public_stdin_only_aggregate_or_static_errors(self):
        args = ["--check-public", PRIOR, DAY, END]
        packet = collected()
        result, out, err = invoke(trial.main, args, dumps(packet))
        self.assertEqual((result, err), (0, ""))
        self.assertEqual(loads(out), check(packet))
        self.assertNotIn(CODE, out)
        partial = deepcopy(packet)
        partial["market"].pop()
        partial["missing"] = [feed.FUNDS[-1]]
        result, out, _ = invoke(trial.main, args, dumps(reseal(partial)))
        self.assertEqual((result, loads(out)["complete"]), (1, False))
        for malformed in ('{"sensitive":', '{"sensitive":3,"sensitive":4}', "sensitive"*20000,
                          dumps(dict(packet, notes="sensitive")), dumps(feed.demo_packets()[1])):
            result, out, err = invoke(trial.main, args, malformed)
            self.assertEqual((result, out), (2, ""))
            self.assertNotIn("sensitive", err)

    def test_cannot_relabel_synthetic_or_trust_unsealed_edits(self):
        packet = collected()
        packet["market"][0]["price"] = "20"
        with self.assertRaises(LedgerError):
            check(packet)
        with self.assertRaises(LedgerError):
            check(reseal(dict(feed.demo_packets()[1], origin="public")))
        with self.assertRaises(LedgerError):
            trial.packet_rows(collected(), DAY, END, origin="synthetic")

    def test_invalid_batches_even_if_digest_was_recomputed(self):
        for change in (
            lambda p: p.update(captured_at=DAY+"T21:00:01+08:00"),
            lambda p: p["market"][0].update(observed_at=END),
            lambda p: p["market"][0].update(observed_at=DAY+"T20:54:00+08:00"),
            lambda p: p["market"][0].update(quote_time=DAY+"T14:59:59+08:00"),
            lambda p: p["market"][0].update(symbol="930999"),
            lambda p: p["market"][0].update(note="sensitive"),
            lambda p: p["market"][0].update(source="other"),
            lambda p: p["market"].append(p["market"][0]),
            lambda p: p["market"].__setitem__(1, dict(p["market"][0])),
            lambda p: p.update(missing=[CODE]),
            lambda p: p.update(missing=["000001"]),
            lambda p: p.update(errors=["untrusted"]),
            lambda p: p.update(errors=["quotes_unavailable"]),
            lambda p: p.update(market="external.json"),
            lambda p: p.update(as_of=PRIOR),
        ):
            packet = collected()
            change(packet)
            with self.assertRaises(LedgerError):
                check(reseal(packet))

    def test_no_wrong_previous_day_no_dividend_or_return_conflict_accepted(self):
        for change in (dict(corporate_action_flag=True), dict(reported_daily_return="0.00051")):
            packet = collected()
            packet["market"][-1].update(change)
            result = check(reseal(packet))
            self.assertEqual((result["nav_review"], result["complete"]), (1, False))
        packet = collected()
        packet["market"][-1].update(reported_daily_return="0.00050")
        self.assertTrue(check(reseal(packet))["complete"])
        self.assertEqual(trial.check_close(packet, "2026-12-30", DAY, END)["nav_review"], 4)
        packet["market"].pop(-2)
        self.assertEqual(check(reseal(packet))["nav_review"], 1)

    def test_quote_and_nav_cannot_swap_identities(self):
        packet = collected()
        for row in packet["market"]:
            if row["symbol"] == CODE:
                row["symbol"] = "510300"
            elif row["symbol"] == "510300":
                row["symbol"] = CODE
        with self.assertRaises(LedgerError):
            check(reseal(packet))


class TrialTests(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory(prefix="cio-rehearsal-", dir=trial.temp_base())
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.source = self.root/"source"
        self.packets = feed.demo_packets()
        rehearsal.seed_exercise(self.source, self.packets)
        self.manifest = build_manifest(self.source, rehearsal.FILES)

    def update_closes(self):
        (self.source/"closes.json").write_text(dumps(self.packets), encoding="utf-8")

    def test_rehearsal_is_read_only_deduplicated_and_reproducible(self):
        first = trial.replay_exercise(self.source)
        second = trial.replay_exercise(self.source)
        self.assertTrue(all(b.synthetic and balanced and not b.include_amounts for b, balanced in first))
        self.assertEqual(tuple(b.status for b, _ in first), rehearsal.EXPECTED)
        self.assertEqual([len(b.new_events) for b, _ in first], [0, 1, 0, 1, 0])
        self.assertIn("011840 增加", first[1][0].impact)
        self.assertIn("510300 减少", first[2][0].impact)
        self.assertNotIn("规则无变化", first[-1][0].rules)
        self.assertIn("已触发→已过期", first[-1][0].rules)
        self.assertNotIn("011840", first[-1][0].unregistered)
        self.assertEqual(rehearsal._evidence(first), rehearsal._evidence(second))
        self.assertEqual(build_manifest(self.source, rehearsal.FILES), self.manifest)

    def test_preview_requires_five_verified_synthetic_days_and_no_network(self):
        rows = trial.replay_exercise(self.source)
        html = render_preview(rows)
        self.assertEqual(html.count("<article "), 5)
        self.assertEqual(html.count('class="review"'), 5)
        self.assertIn("default-src 'none'", html)
        self.assertIn("纯合成", html)
        self.assertNotRegex(html, r"(?i)(https?:|<form|<input|fetch\(|localStorage|sessionStorage|<iframe|sendBeacon)")
        report = rows[0][0]
        for item in ((report, False), (replace(report, synthetic=False), True),
                     (replace(report, include_amounts=True), True), (replace(report, action="changed"), True)):
            with self.assertRaises(LedgerError):
                render_preview((item,)+rows[1:])
        with self.assertRaises(LedgerError):
            render_preview(rows[::-1])

    def test_drop_a_quote_preserves_unknown_and_a_confirmed_plan(self):
        for i in (1, 4):
            packet = self.packets[i]
            packet["market"] = [r for r in packet["market"] if r["symbol"] != "510300"]
            packet.update(missing=["510300"])
            reseal(packet)
        self.update_closes()
        reports = trial.replay_exercise(self.source)
        for i, color in ((0, "GREY"), (3, "RED")):
            report, balanced = reports[i]
            self.assertFalse(balanced)
            self.assertTrue(report.unknown_scope)
            self.assertEqual(report.status, color)

    def test_missing_comparison_and_cross_packet_revision(self):
        packet = self.packets[1]
        row = next(r for r in packet["market"] if r["symbol"] == "011840" and r["value_day"] == PRIOR)
        row.update(value_day="2026-12-30", nav_day="2026-12-30")
        reseal(packet)
        self.update_closes()
        report, ok = trial.replay_exercise(self.source)[0]
        self.assertEqual((report.status, ok), ("GREY", False))
        row.update(value_day=PRIOR, nav_day=PRIOR, price="0.99")
        reseal(packet)
        self.update_closes()
        with self.assertRaisesRegex(LedgerError, "revised"):
            trial.replay_exercise(self.source)

    def test_no_replay_with_reordered_dates_or_missing_journal_anchor(self):
        self.packets[1], self.packets[2] = self.packets[2], self.packets[1]
        self.update_closes()
        with self.assertRaises(LedgerError):
            trial.replay_exercise(self.source)
        self.packets.pop()
        self.update_closes()
        with self.assertRaises(LedgerError):
            trial.replay_exercise(self.source)

    def test_deny_paths_roles_and_private_root_before_io(self):
        for folder, role in ((self.root/"unexpected", "ledger"), (self.source, "../ledger"),
                             (self.source/".."/"source", "ledger"), ("other", "ledger"),
                             (Path.cwd()/"source", "closes"), ("//invalid/share/source", "rules")):
            with patch.object(trial, "_isolated", side_effect=AssertionError), self.assertRaises(LedgerError):
                trial.allowed_input(folder, role)
        for role, name in trial.ROLES.items():
            self.assertEqual(trial.allowed_input(self.source, role), self.source/name)
        with patch.object(trial, "gettempdir", return_value=str(Path.cwd())), self.assertRaises(LedgerError):
            trial.allowed_input(self.source, "ledger")

    def test_hardlink_and_hot_sqlite_files_are_denied(self):
        for ext in ("-wal", "-shm", "-journal"):
            extra = self.source/("ledger.sqlite"+ext)
            extra.touch()
            with self.assertRaises(LedgerError):
                trial.allowed_input(self.source, "ledger")
            extra.unlink()
        alias = self.root/"alias"
        alias.hardlink_to(self.source/"rules.json")
        with self.assertRaises(LedgerError):
            trial.allowed_input(self.source, "rules")

    def test_embedded_plans_only(self):
        rules = self.source/"rules.json"
        original = loads(rules.read_text(encoding="utf-8"))
        for bad in ("elsewhere.json", ["other.json"], [{"source": "price_alerts"}]):
            rules.write_text(dumps(dict(original, plans=bad)), encoding="utf-8")
            with self.assertRaises(LedgerError):
                trial.replay_exercise(self.source)

    def zip_payload(self, extra=None, change=False):
        with ZipFile(self.root/"recovered.zip", "x") as z:
            z.writestr("manifest.json", dumps(self.manifest))
            for name in rehearsal.FILES:
                if change and name == "rules.json":
                    z.writestr("payload/"+name, b"x")
                else:
                    z.write(self.source/name, "payload/"+name)
            if extra:
                z.writestr(extra, b"unexpected")

    def test_recovered_replay_and_source_stay_independent(self):
        self.zip_payload()
        restored = rehearsal._recover(self.root, self.manifest)
        self.assertTrue(verify_restore(self.manifest, restored, source=self.source))
        self.assertEqual(rehearsal._evidence(trial.replay_exercise(self.source)),
                         rehearsal._evidence(trial.replay_exercise(restored)))
        (restored/"rules.json").write_bytes(b"changed")
        self.assertFalse(verify_restore(self.manifest, restored, source=self.source))
        self.assertEqual(build_manifest(self.source, rehearsal.FILES), self.manifest)
        with self.assertRaises(FileExistsError):
            rehearsal._recover(self.root, self.manifest)

    def test_unapproved_archive_member_cannot_leave_restore_root(self):
        self.zip_payload("../unexpected")
        with self.assertRaises(LedgerError):
            rehearsal._recover(self.root, self.manifest)
        self.assertFalse((self.root/"unexpected").exists())

    def test_archive_size_is_bound_before_writing(self):
        self.zip_payload(change=True)
        with self.assertRaises(LedgerError):
            rehearsal._recover(self.root, self.manifest)
        self.assertFalse((self.root/"restored"/"ledger.sqlite").exists())


if __name__ == "__main__":
    unittest.main()
