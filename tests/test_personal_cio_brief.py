"""B4 end-to-end tests. No fixtures outside temporary synthetic exports."""
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from decimal import Decimal, localcontext
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools.personal_cio.backup_check import (
    archive_receipt, build_manifest, validate_archive_target, verify_archive, verify_restore)
from tools.personal_cio.brief import (
    CHECKLIST, build_brief, render_markdown, safe_narrative, verify_narrative_invariance)
from tools.personal_cio.brief_demo import CASES, bundle, demo, evidence, from_bundle, rows, signal
from tools.personal_cio.cli import main
from tools.personal_cio.ledger import Ledger
from tools.personal_cio.models import LedgerError, dumps, loads
from tools.personal_cio.render_html import render_html
from tools.personal_cio.risk_demo import END, GROUP, START, market, seed, stamp
from tools.personal_cio.signals import match_signals
from tools.personal_cio.stress import stress_test

LATER = "2027-01-07T21:10:00+08:00"
FUTURE = "2027-01-08T10:00:00+08:00"
EXPIRED = "2027-01-07T20:59:59+08:00"


class BriefCases(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.path = self.folder / "simulation.sqlite"
        with Ledger(self.path) as db:
            db.append(rows())
        self.reader = Ledger(self.path, readonly=True)
        self.addCleanup(self.reader.close)
        self.snap, self.attr, self.risk = evidence(self.reader, bundle())

    def report(self, signals=(), **params):
        return build_brief(self.snap, self.attr, self.risk, signals, **params)

    def test_four_verdicts_and_mixed_snapshot(self):
        for key, color in CASES.items():
            with self.subTest(case=key):
                report = demo(key)
                self.assertEqual(report.status, color)
                self.assertIn({"RED": "🔴 复核日", "GREEN": "🟢 休战日",
                               "GREY": "⚪ 未知日", "YELLOW": "🟡 观察日"}[color], report.title)
                self.assertEqual(bool(report.unknown_scope), key in ("mixed", "grey"))
                if report.unknown_scope:
                    self.assertIn("E 缺行情", report.unknown_scope[0])
                    self.assertIn("仅基于已估值可比项，不含缺失标的", report.impact)
                if key == "mixed":
                    self.assertIn("现金安全垫越线", report.action)
                    self.assertIn("冷静期", report.action)
                if key == "green":
                    self.assertIn("无需打开交易软件", report.action)
                    self.assertIn("计划未登记", report.rules)
                    self.assertNotIn("卖出", report.rules)
                    self.assertFalse(report.redemption_lots)

    def test_reproducibility_binds_snapshot_and_precision(self):
        report = demo("red", include_amounts=True)
        with localcontext() as ctx:
            ctx.prec = 3
            self.assertEqual(dumps(demo("red", include_amounts=True)), dumps(report))
        for idx, value in enumerate((replace(self.snap, total_net_assets=Decimal(1)),
                                     replace(self.attr, closing_hash="other"),
                                     replace(self.risk, warnings=("x",)))):
            inputs = [self.snap, self.attr, self.risk]
            inputs[idx] = value
            with self.assertRaises(LedgerError):
                build_brief(*inputs)
        with self.assertRaises(LedgerError):
            self.report(scenario=replace(stress_test(self.risk, GROUP), risk_hash="other"))
        with self.assertRaises(LedgerError):
            render_html(replace(report, status="GREEN"))

    def test_stale_price_review_bad_statement_missing_mapping_or_policy(self):
        for cause in ("old", "dividend", "statement", "mapping", "policy", "stress"):
            obj = bundle()
            nav = next(row for row in obj["market"]
                       if row["symbol"] == "B" and row["valuation_tag"] == "OFFICIAL_NAV")
            if cause == "old":
                obj["market"] = [x for x in obj["market"] if x["symbol"] != "E"] + obj["opening_market"]
            elif cause == "dividend":
                nav.update(corporate_action_flag=True)
            elif cause == "statement":
                nav.update(price="0.97")
            elif cause == "mapping":
                obj["mappings"] = []
            elif cause == "policy":
                del obj["policy"]
            else:
                obj["scenario"] = dict(name="extra", asset={"UNHELD": "-0.25"})
            with self.subTest(cause=cause):
                report = from_bundle(self.reader, obj)
                self.assertEqual(report.status, "GREY")
                reason = {"old": "估值过期", "dividend": "待复核", "statement": "账未对平",
                          "mapping": "映射", "policy": "规则", "stress": "压力测试"}[cause]
                self.assertIn(reason, "".join(report.unknown_scope))

    def test_old_snapshot_and_bad_cutoffs(self):
        report = self.report(cutoff_at=FUTURE, stale_after_hours=6)
        self.assertEqual(report.status, "GREY")
        self.assertIn("快照已过期", report.unknown_scope[0])
        for bad in (dict(stale_after_hours=0), dict(cutoff_at=EXPIRED), dict(session="overnight"),
                    dict(include_amounts=1), dict(cutoff_at=END+"T21:00:00")):
            with self.assertRaises(LedgerError):
                self.report(**bad)

    def test_warning_change_cure_and_no_new_change(self):
        original = self.report()
        obj = bundle()
        obj["policy"].update(principal=10900, warn_loss_budget="0.8")
        new = from_bundle(self.reader, obj, previous=original)
        self.assertEqual(new.status, "YELLOW")
        self.assertIn("风险预算 正常→预警", new.rule_changes)
        self.assertIn("82.4%", new.rules)
        again = from_bundle(self.reader, obj, previous=new)
        self.assertEqual(again.rule_changes, ())
        self.assertEqual(again.status, "YELLOW")
        self.assertIn("风险预算 预警→正常", self.report(previous=again).rule_changes)

    def test_prior_signal_stays_open_changes_resolves_and_cannot_regress(self):
        old = self.report([signal()])
        self.assertEqual(len(old.new_events), 1)
        for same in ([], [signal()], [signal(observed_at=LATER, summary="refresh")]):
            rpt = self.report(same, prior_open_items=old.open_items, session="intraday", cutoff_at=LATER)
            self.assertEqual(len(rpt.open_items), 1)
            self.assertFalse(rpt.new_events or rpt.rule_changes)
            self.assertIn("盘中无新增", rpt.action)
            self.assertNotIn("反弹窗口", rpt.action)
        triggered = self.report([signal(stage="triggered", observed_at=LATER)], previous=old, cutoff_at=LATER)
        self.assertIn("临近复核线→已触发", triggered.rule_changes[0])
        self.assertEqual(triggered.status, "RED")
        filled = self.report([signal(stage="actual_filled", observed_at=FUTURE, next_check=None)],
                             previous=triggered, cutoff_at=FUTURE)
        self.assertFalse(filled.open_items)
        self.assertIn("本人登记实际成交", filled.action)
        self.assertFalse(self.report([signal()], previous=filled, cutoff_at=FUTURE).open_items)

    def test_reconciliation_requires_both_endpoints_for_green(self):
        for missing, message in (({"prior"}, "期初"), ({"close"}, "期末"),
                                 ({"prior", "close"}, "期初、期末")):
            with self.subTest(missing=missing):
                path = self.folder / ("missing-" + str(len(message)) + message + ".sqlite")
                with Ledger(path) as writer:
                    writer.append([r for r in rows() if r["event_id"] not in missing])
                with Ledger(path, readonly=True) as reader:
                    result = from_bundle(reader, bundle())
                    self.assertEqual(result.status, "GREY")
                    self.assertIn(message + "缺对账凭据", "".join(result.unknown_scope))
                    self.assertNotIn("无需打开交易软件", render_markdown(result))
                    red = from_bundle(reader, bundle("red"))
                    self.assertEqual(red.status, "RED")
                    self.assertIn(message + "缺对账凭据", "".join(red.unknown_scope))

    def test_terminal_survives_empty_rounds_and_does_not_expire_into_a_warning(self):
        for source, stage in (("five_strategies", "paper_settled"), ("registered_plans", "actual_filled")):
            event = signal(source=source, stage="triggered")
            done = signal(source=source, stage=stage, observed_at=LATER,
                          expires_at=LATER, next_check=None)
            original = self.report([event])
            settled = self.report([done], previous=original, cutoff_at=LATER)
            self.assertEqual(len(settled.new_events), 1)
            self.assertFalse(settled.open_items)
            for batch in ([], [], [event], [done], [done, event]):
                settled = self.report(batch, previous=settled, cutoff_at=FUTURE)
                self.assertEqual(settled.status, "GREEN")
                self.assertEqual([s.stage for s in settled.closed_signals], [stage])
                self.assertFalse(settled.items or settled.new_events or settled.expired_signals)
            retry = dict(event, observed_at=FUTURE, next_check=None)
            for batch in ([retry, done], [done, retry]):
                with self.assertRaises(LedgerError):
                    self.report(batch, cutoff_at=FUTURE)
            with self.assertRaises(LedgerError):
                self.report([retry], previous=settled, cutoff_at=FUTURE)
            fresh = self.report([dict(retry, signal_id="new-plan")], previous=settled, cutoff_at=FUTURE)
            self.assertEqual(len(fresh.new_events), 1)

    def test_bundle_does_not_follow_signal_paths_or_import_fills_from_public_channel(self):
        for field in ("signals", "registered_plans"):
            for bad in ("other.json", ["other.json"], {"signals": []}):
                with self.assertRaises(LedgerError):
                    from_bundle(self.reader, dict(bundle(), **{field: bad}))
        with self.assertRaises(LedgerError):
            from_bundle(self.reader, dict(bundle(), signals=[signal(stage="actual_filled")]))
        valid = from_bundle(self.reader, dict(bundle(), registered_plans=[signal(stage="actual_filled")]))
        self.assertIn("本人登记实际成交", valid.action)

    def test_expired_red_never_fires_and_future_cannot_replace_visible_row(self):
        stale = signal(stage="triggered", expires_at=EXPIRED, next_check=None)
        future = signal(observed_at=LATER, stage="triggered")
        report = self.report([stale, future])
        self.assertEqual((report.status, len(report.expired_signals)), ("GREY", 1))
        self.assertIn("过期", report.unknown_scope[0])
        self.assertFalse(report.new_events or report.open_items or report.redemption_lots)
        self.assertEqual(self.report([future]), self.report())
        self.assertEqual(self.report(previous=report).status, "GREY")
        self.assertEqual(self.report([future], cutoff_at=LATER, previous=report).status, "RED")
        self.assertEqual(self.report([signal(stage="triggered", expires_at=stamp(END), next_check=None)]).status,
                         "RED")

    def test_real_red_with_expired_signal(self):
        report = self.report([signal(stage="triggered"), signal(signal_id="old", symbol="B",
                              stage="triggered", expires_at=EXPIRED, next_check=None)])
        self.assertEqual(report.status, "RED")
        self.assertIn("B ", report.unknown_scope[0])
        self.assertEqual({r.symbol for r in report.redemption_lots}, {"A"})

    def test_carried_red_keeps_evidence_while_view_can_only_shorten_ttl(self):
        old = self.report([signal(stage="triggered")])
        again = self.report(previous=old, session="intraday", cutoff_at=LATER)
        self.assertEqual(again.status, "RED")
        self.assertFalse(again.new_events)
        self.assertNotIn("反弹窗口", again.action)
        self.assertIn("未决复核记录", render_markdown(again))
        self.assertIn("反弹窗口", render_html(again))
        late = render_html(again, rendered_at="2027-01-08T14:30:01+08:00")
        self.assertNotIn("hidden>快照已过期", late)
        short = self.report(stale_after_hours=1)
        late = render_html(short, rendered_at="2027-01-07T22:00:01+08:00", stale_after_hours=12)
        self.assertNotIn("hidden>快照已过期", late)
        with self.assertRaises(LedgerError):
            self.report(previous=demo("green"))

    def test_green_cannot_hide_an_unknown_while_review_keeps_precedence(self):
        obj = bundle("grey")
        obj["policy"]["minimum_cash"] = 6000
        obj["signals"] = [signal(source="fund_review", signal_id="check", stage="triggered")]
        result = from_bundle(self.reader, obj)
        self.assertEqual(result.status, "RED")
        self.assertTrue(result.unknown_scope)
        self.assertIn("场外复核", result.action)
        self.assertIn("现金安全垫", result.action)
        self.assertIn("本人决定", result.action)
        self.assertIn("失效", result.action)
        self.assertEqual(len(result.redemption_lots), 2)

    def test_new_plan_conditions_reopen_observation_without_repeating_a_refresh(self):
        first = self.report([signal()])
        updated = self.report([signal(observed_at=LATER, condition="second band", plan_version="v2")],
                              previous=first, cutoff_at=LATER)
        self.assertIn("条件更新", updated.rule_changes[0])
        self.assertEqual(len(updated.new_events), 1)
        self.assertFalse(self.report(previous=updated, cutoff_at=LATER).new_events)
        with self.assertRaises(LedgerError):
            self.report(previous=updated)

    def test_matching_held_and_registered_watch_only(self):
        public = signal(signal_id="public", symbol="W", source="price_alerts", stage="triggered")
        result = self.report([public])
        self.assertEqual(result.filtered_count, 1)
        self.assertEqual(result.status, "GREEN")
        watch = signal(signal_id="plan-W", symbol="W", direction="watch", stage="quote")
        result = self.report([public], registered_plans=[watch])
        self.assertEqual(result.filtered_count, 0)
        self.assertEqual(result.status, "RED")
        self.assertEqual(result.unregistered, ("A", "B", "E"))
        self.assertFalse(result.redemption_lots)

    def test_trend_proxy_dedup_and_no_fake_order(self):
        trio = [signal(symbol=s, source="five_strategies", stage="triggered", strategy_group="trend_trio",
                       signal_id="sim-"+s) for s in "ABE"]
        report = self.report(trio)
        self.assertEqual(report.status, "YELLOW")
        self.assertEqual(len(report.new_events), 1)
        self.assertEqual(report.new_events[0].signal_ids, ("sim-A", "sim-B", "sim-E"))
        self.assertIn("3 套同向合并", report.action)
        self.assertEqual(self.report(trio[::-1]+trio), report)
        self.assertEqual(len(self.report(trio + [dict(trio[0], signal_id="other", direction="add")]).items), 2)
        self.assertFalse(report.redemption_lots)
        self.assertFalse(self.report(trio, previous=report).new_events)

    def test_paper_is_never_actual_and_bad_stages_rejected(self):
        paper = signal(source="five_strategies", stage="paper_settled", summary="已真实成交 9000 元")
        result = self.report([paper], include_amounts=True)
        self.assertIn("纸面模拟结算", result.action)
        self.assertNotIn("成交", dumps(result))
        self.assertFalse(result.open_items)
        for opts in (dict(stage="paper_settled"), dict(source="fund_review", stage="actual_filled"),
                     dict(source="external"), dict(stage="bought"), dict(direction="unknown"),
                     dict(observed_at="2027-01-07T16:00:00"), dict(condition=1.3),
                     dict(expires_at=stamp(START)), dict(extra="field"), dict(summary="")):
            with self.assertRaises(LedgerError):
                self.report([signal(**opts)])
        with self.assertRaises(LedgerError):
            self.report([signal(), signal(observed_at=END+"T05:45:00Z", stage="triggered")])
        with self.assertRaises(LedgerError):
            self.report([signal(), signal(symbol="E", observed_at=stamp(END))])

    def test_quote_and_public_file_inputs(self):
        saved = signal(source="market_radar", stage="quote")
        for filename, body in (("s.json", dumps({"signals": [saved]})), ("s.jsonl", dumps(saved)+"\n\n")):
            path = self.folder/filename
            path.write_text(body, encoding="utf-8")
            match = match_signals(self.snap, self.risk, path)
            self.assertEqual(len(match.items), 1)
            self.assertFalse(match.new_events)
            self.assertEqual(self.report(path).status, "GREEN")
        with self.assertRaises(LedgerError):
            self.report(registered_plans=[saved])

    def test_redemption_checklist_all_lots_only_on_related_exit(self):
        for s in (signal(source="fund_review", direction="exit", stage="triggered"),
                  signal(stage="quote", direction="reduce")):
            report = self.report([s])
            self.assertEqual([(x.lot_id, x.share_class, x.holding_days, x.short_holding)
                              for x in report.redemption_lots],
                             [("A-old", "C", 10, False), ("A-new", "C", 1, True)])
            for output in (render_html(report), render_markdown(report)):
                self.assertIn(CHECKLIST, output)
                self.assertIn("2026-12-28", output)
                self.assertIn("短持费率待核", output)
                self.assertNotRegex(output, r"满\s*[7七]\s*天.*免")
        for s in (signal(direction="watch"), signal(symbol="E"), signal(source="fund_review", stage="near")):
            self.assertFalse(self.report([s]).redemption_lots)

    def test_lagged_qdii_with_its_own_exit_lot(self):
        path = self.folder/"qdii.sqlite"
        with Ledger(path) as db:
            db.append(seed())
        obj = bundle()
        obj["opening_market"] = market(START)
        obj["market"] = market(END)
        obj["registered_plans"] = [signal(symbol="Q", direction="exit", stage="triggered")]
        with Ledger(path, readonly=True) as db:
            result = from_bundle(db, obj)
        self.assertIn("QDII 沿用上一净值日 2027-01-05，未计入今日已确认变动", result.impact)
        self.assertEqual(result.redemption_lots[0].symbol, "Q")
        self.assertNotIn("Q 持平", result.impact)

    def test_sessions_revision_amounts_and_proxy_grouping(self):
        pre = demo("red", session="pre_open")
        during = demo("green", session="intraday")
        post = demo("green", include_amounts=True)
        self.assertIn("已触发", pre.rules)
        self.assertNotIn("估算→确权", pre.impact + during.impact)
        self.assertIn("估算", during.impact)
        self.assertEqual(during.status, "YELLOW")
        self.assertIn("估算→确权 A +17.00 元、B -16.00 元", post.impact)
        self.assertIn("A、B 共用代理 E", post.impact)
        self.assertIn("E +50.00 元、A +34.00 元、B -8.00 元", post.impact)
        self.assertIn("5000.00 元", post.rules)
        self.assertIn("1000.00 元", post.rules)
        self.assertIn("模拟压力损失 406.08 元", post.rules)

    def test_no_absolute_amounts_or_untrusted_claims_in_redacted_outputs(self):
        raw = signal(condition="账户 6572.89 元", summary="满 7 天免赎回费")
        private = self.report([raw], include_amounts=True)
        self.assertIn("6572.89", private.action)
        redacted = self.report(previous=private)
        for view in (redacted, demo("red"), demo("mixed")):
            for text in (render_html(view), render_markdown(view), dumps(view)):
                self.assertNotRegex(text, r"6572\.89|1000\.00|5000\.00|406\.08|元|免赎回费")

    def test_reject_every_template_change(self):
        report = demo("red", include_amounts=True)
        template = render_markdown(report)
        self.assertTrue(verify_narrative_invariance(template, template, report))
        for old, new in (("复核日", "休战日"), ("17.00", "17.01"), ("2027", "2028"), ("A ", "B "),
                         ("本人决定", "满7天免赎回费"), ("已触发", "真实成交")):
            candidate = template.replace(old, new)
            self.assertNotEqual(template, candidate)
            self.assertFalse(verify_narrative_invariance(template, candidate, report))
            self.assertFalse(verify_narrative_invariance(candidate, candidate, report))
            self.assertEqual(safe_narrative(candidate, report), template)

    def test_single_html_escaping_and_sleep_banner(self):
        report = self.report([signal(condition='<img onerror="boom"> & </script>')])
        original = dumps(report)
        text = render_html(report)
        self.assertIn("&lt;img onerror=&quot;boom&quot;&gt; &amp; &lt;/script&gt;", text)
        self.assertNotRegex(text.lower(), r"https?://|<script\s+src|<img|@import|url\(|fetch\(")
        self.assertIn("visibilitychange", text)
        self.assertIn("pageshow", text)
        self.assertIn('hidden>快照已过期', text)
        after = render_html(report, rendered_at=FUTURE, stale_after_hours=4)
        self.assertNotIn('hidden>快照已过期', after)
        self.assertIn("快照已过期，待刷新", after)
        self.assertIn(report.title.split("｜")[0], after)
        self.assertEqual(dumps(report), original)
        attack = signal(condition="https://example.invalid")
        self.assertNotIn("https:", render_html(self.report([attack], include_amounts=True)))

    def test_cli_read_only_all_three_forms_and_redacted_errors(self):
        def run(*options):
            out, err = StringIO(), StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                code = main(list(options))
            return code, out.getvalue(), err.getvalue()

        raw = self.path.read_bytes()
        request = self.folder / "input.json"
        args = ("brief", "--db", str(self.path), "--input", str(request))
        request.write_text(dumps(bundle("red")), encoding="utf-8")
        for fmt, hint in (("json", '"status":"RED"'), ("markdown", "🔴 复核日"), ("html", "<!doctype html>")):
            code, out, err = run(*args, "--format", fmt)
            self.assertEqual((code, err), (0, ""))
            self.assertIn(hint, out)
        self.assertEqual(raw, self.path.read_bytes())
        code, out, err = run(*args, "--prior-input", str(request), "--format", "json")
        self.assertEqual(loads(out)["new_events"], [])
        self.assertEqual(len(loads(run("demo-brief", "--format", "json")[1])), 5)
        bad = "synthetic-secret-arg"
        request.write_text('{"broken": "'+bad, encoding="utf-8")
        for params in (args, (*args, "--bad", bad), ("demo-brief", "--case", bad)):
            code, out, err = run(*params)
            self.assertEqual((code, out), (2, ""))
            self.assertNotIn(bad, err)
            self.assertNotIn(str(self.folder), err)


class BackupCases(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.src = self.root/"source"
        self.restore = self.root/"restore"
        self.names = ["ledger.jsonl", "reports/brief.md"]
        for folder in (self.src, self.restore):
            (folder/"reports").mkdir(parents=True)
            for name in self.names:
                (folder/name).write_bytes(b"abc")

    def test_integrity_restore_tamper_missing_and_extra(self):
        manifest = build_manifest(self.src, self.names)
        self.assertEqual(manifest["files"][0]["sha256"],
                         "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        self.assertNotIn(str(self.root), dumps(manifest))
        self.assertEqual(build_manifest(self.src, self.names[::-1]), manifest)
        self.assertTrue(verify_restore(loads(dumps(manifest)), self.restore))
        extra = self.restore/"extra"
        extra.write_bytes(b"")
        self.assertFalse(verify_restore(manifest, self.restore))
        extra.unlink()
        target = self.restore/self.names[0]
        target.write_bytes(b"abd")
        self.assertFalse(verify_restore(manifest, self.restore))
        target.unlink()
        self.assertFalse(verify_restore(manifest, self.restore))
        manifest["files"][0]["bytes"] = 4
        with self.assertRaises(LedgerError):
            verify_restore(manifest, self.restore)

    def test_separate_ciphertext_receipt_is_not_a_plaintext_manifest(self):
        manifest = build_manifest(self.src, self.names)
        archive = validate_archive_target(self.src, self.root/"backup.age")
        archive.write_bytes(b"synthetic opaque archive")
        receipt = archive_receipt(self.src, manifest, archive)
        self.assertTrue(verify_archive(receipt, manifest, archive))
        self.assertNotIn("ledger", dumps(receipt))
        archive.write_bytes(b"changed")
        self.assertFalse(verify_archive(receipt, manifest, archive))
        with self.assertRaises(LedgerError):
            validate_archive_target(self.src, archive)

    def test_restore_cannot_use_source_as_proof_or_accept_empty_archive(self):
        manifest = build_manifest(self.src, self.names)
        with self.assertRaises(LedgerError):
            verify_restore(manifest, self.src, source=self.src)
        self.assertTrue(verify_restore(manifest, self.restore, source=self.src))
        empty = self.root/"empty.age"
        empty.write_bytes(b"")
        with self.assertRaises(LedgerError):
            archive_receipt(self.src, manifest, empty)
        empty.write_bytes(b"opaque")
        (self.src/self.names[0]).write_bytes(b"changed")
        with self.assertRaises(LedgerError):
            archive_receipt(self.src, manifest, empty)

    def test_refuse_source_overwrite_repo_traversal_and_aliases(self):
        for path in (self.src/"existing.age", self.src/"ledger.jsonl", self.root/"plain.zip",
                     Path(__file__).resolve().parent/"archive.age"):
            with self.assertRaises(LedgerError):
                validate_archive_target(self.src, path)
        for names in (["../a"], ["/etc"], ["x\\y"], ["A", "a"], [".git/config"],
                      [str(self.src/"ledger.jsonl")], ["ledger.jsonl:ads"], []):
            with self.assertRaises(LedgerError):
                build_manifest(self.src, names)
        (self.src/"ledger.jsonl-wal").write_bytes(b"open")
        with self.assertRaises(LedgerError):
            build_manifest(self.src, self.names)


if __name__ == "__main__":
    unittest.main()
