"""Synthetic, temporary five-session rehearsal. No account, network or arbitrary path arguments."""
from __future__ import annotations

from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile, BadZipFile

from tools.personal_cio.backup_check import (
    archive_receipt, build_manifest, validate_archive_target, verify_archive, verify_restore)
from tools.personal_cio.brief import render_markdown
from tools.personal_cio.ledger import Ledger
from tools.personal_cio.models import dumps, loads, require
from tools.personal_cio.render_html import render_html
from tools.personal_cio.signal_receipts import synthetic_silence
from tools.personal_cio.trial import DAYS, ROLES, exercise_folder, replay_exercise, temp_base
from tools.personal_cio.valuation import capture_journal

FILES = tuple(ROLES.values())
EXPECTED = ("GREEN", "YELLOW", "YELLOW", "RED", "GREY")


def _synthetic_closes():
    # A separate process gets no file handles, portfolio, asset list, rules or dates from this side.
    result = subprocess.run([sys.executable, "-B", "-m", "tools.cio_public_feed", "--demo"],
                            cwd=Path(__file__).resolve().parents[1], stdin=subprocess.DEVNULL,
                            capture_output=True, timeout=20, check=True)
    return loads(result.stdout.decode("utf-8"))


def seed_exercise(folder, packets):
    """Create a new synthetic journal. Statement amounts are fixed independently of the quote parser."""
    require(folder.name == "source", "expected new source directory")
    exercise_folder(folder, create=True)
    first, etf, fund = DAYS[0], "510300", "011840"
    transactions = [
        dict(event_id="initial", kind="deposit", account="demo", day=first, amount=10000),
        dict(event_id="market", kind="buy", account="demo", symbol=etf, asset_type="etf",
             day=first, shares=10, amount=100),
        dict(event_id="示例批次", kind="buy", account="demo", symbol=fund, share_class="C",
             asset_type="otc_fund", day=first, shares=100, amount=100),
    ]
    closes = ("10000", "10001", "10001.50", "9996", "10001", "10000")
    receipts = []
    for i, day in enumerate(DAYS):
        with Ledger(folder/ROLES["ledger"]) as writer:
            if i == 0:
                writer.append(transactions)
            writer.append([dict(kind="statement", day=day, event_id=f"reconcile-{i}", equity=closes[i])])
        with Ledger(folder/ROLES["ledger"], readonly=True) as reader:
            receipts.append(capture_journal(reader, day+"T21:00:00+08:00"))
    policy = dict(version="synthetic-v1", principal=10000, loss_budget=1000, minimum_cash=3500,
                  max_symbol="0.3", max_proxy="0.5", max_sector="0.6", max_exploration="0.1",
                  min_holding_days=7, validation_days=10, required_days=60, exploration_symbols=[])
    mappings = [dict(symbol=s, effective_day=first, observed_at=first+"T20:00:00+08:00",
                     source="fixture_only", sectors=["sample"], proxy_symbol=etf) for s in (etf, fund)]
    plans = [dict(signal_id="fixture-plan", source="registered_plans", symbol=fund, direction="reduce",
                  signal_day=day, stage=stage, observed_at=day+"T18:00:00+08:00",
                  expires_at=DAYS[4]+"T23:00:00+08:00", summary="合成计划", condition="模拟边界")
             for day, stage in ((DAYS[2], "near"), (DAYS[4], "triggered"))]
    sources = {d: synthetic_silence(d, d+"T20:50:00+08:00", d+"T23:00:00+08:00") for d in DAYS[1:]}
    rules = dict(exercise="synthetic-v3", journal_receipts=receipts, policy=policy, mappings=mappings, plans=plans,
                 signal_receipts=sources,
                 scenario=dict(name="demo_shock", proxy={etf: "-0.08"}))
    (folder/ROLES["rules"]).write_text(dumps(rules), encoding="utf-8")
    (folder/ROLES["closes"]).write_text(dumps(packets), encoding="utf-8")


def _gpg():
    # Git for Windows supplies an MSYS build even when gpg is not on PATH.
    bundled = Path("C:/Program Files/Git/usr/bin/gpg.exe")
    exe = shutil.which("gpg")
    require(exe or (sys.platform == "win32" and bundled.is_file()), "GnuPG is required")
    gpg = Path(exe).resolve() if exe else bundled
    conf = gpg.with_name("gpgconf"+gpg.suffix)
    require(conf.is_file(), "GnuPG helper is required")
    return gpg, conf


def _roundtrip(root, source, manifest, archive):
    require(exercise_folder(source) == root/"source" and archive == root/"sealed.gpg",
            "expected an isolated archive")
    gpg, conf = _gpg()
    home = root/"gnupg"
    home.mkdir(mode=0o700)
    home_arg = str(home)
    if sys.platform == "win32" and gpg.parent.as_posix().lower().endswith("/git/usr/bin"):
        home_arg = "/"+home.drive[0].lower()+home.as_posix()[2:]
    with ZipFile(root/"export.zip", "x", compression=ZIP_DEFLATED) as package:
        package.writestr("manifest.json", dumps(manifest))
        for name in FILES:
            package.write(source/name, "payload/"+name)
    # Exercise-only secret: never in process arguments, a log, the environment, or a file.
    secret = secrets.token_urlsafe(32).encode("ascii") + b"\n"
    base = [str(gpg), "--no-options", "--homedir", home_arg, "--batch", "--no-tty",
            "--no-symkey-cache", "--pinentry-mode", "loopback", "--passphrase-fd", "0"]

    def run(*args):
        subprocess.run(base+list(args), cwd=root, input=secret, capture_output=True, check=True, timeout=30)

    try:
        run("--output", archive.name, "--symmetric", "--cipher-algo", "AES256", "export.zip")
        receipt = archive_receipt(source, manifest, archive)
        require(verify_archive(receipt, manifest, archive), "ciphertext mismatch")
        run("--output", "recovered.zip", "--decrypt", archive.name)
    finally:
        subprocess.run([str(conf), "--homedir", home_arg, "--kill", "gpg-agent"], cwd=root,
                       capture_output=True, check=True, timeout=10)
    return receipt


def _recover(root, manifest):
    restored = exercise_folder(root/"restored", create=True)
    with ZipFile(root/"recovered.zip", "r") as package:
        expected = ["manifest.json"] + ["payload/"+name for name in FILES]
        require(sorted(package.namelist()) == sorted(expected), "archive file set mismatch")
        sizes = {"payload/"+r["path"]: r["bytes"] for r in manifest["files"]}
        sizes["manifest.json"] = len(dumps(manifest).encode())
        require(all(r.file_size == sizes[r.filename] for r in package.infolist()), "archive length mismatch")
        require(package.read("manifest.json") == dumps(manifest).encode(), "manifest mismatch")
        # Never extract arbitrary archive paths. Every destination is a fixed, new file.
        for name in FILES:
            with (restored/name).open("xb") as output:
                output.write(package.read("payload/"+name))
    return restored


def _evidence(rows):
    return [(brief.report_hash, balanced, render_markdown(brief), render_html(brief))
            for brief, balanced in rows]


def rehearse(*, preview=False, review_demo=False):
    require(not (preview and review_demo), "choose one rehearsal output")
    packets = _synthetic_closes()
    with TemporaryDirectory(prefix="cio-rehearsal-", dir=temp_base()) as tmp:
        root = Path(tmp).resolve()
        source = root/"source"
        seed_exercise(source, packets)
        manifest = build_manifest(source, FILES)
        first = replay_exercise(source)
        require(tuple(b.status for b, _ in first) == EXPECTED and all(ok for _, ok in first),
                "synthetic accounting or verdict mismatch")
        require([len(b.new_events) for b, _ in first] == [0, 1, 0, 1, 0], "duplicate or missing event")
        archive = validate_archive_target(source, root/"sealed.gpg")
        _roundtrip(root, source, manifest, archive)
        restored = _recover(root, manifest)
        require(verify_restore(manifest, restored, source=source), "restored files mismatch")
        second = replay_exercise(restored)
        require(_evidence(first) == _evidence(second) and verify_restore(manifest, restored, source=source),
                "replay drift")
        if preview:
            from tools.personal_cio.trial_preview import render_preview
            return render_preview(second)
        if review_demo:
            from tools.personal_cio.trial_review import demonstrate
            return demonstrate(second)
        return dict(mode="synthetic", real_days=0, authorized=False, external_archive="gpg_verified",
                    restored_files=len(FILES), identical_replays=len(second),
                    sessions=[dict(day=b.as_of, status=b.status, balanced=ok,
                                   new_events=len(b.new_events), unresolved=len(b.open_items))
                              for b, ok in second])


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    if args not in ([], ["--preview-html"], ["--review-demo"]):
        print("Synthetic rehearsal accepts only --preview-html or --review-demo.", file=sys.stderr)
        return 2
    try:
        print(rehearse(preview=True) if args == ["--preview-html"] else dumps(rehearse(review_demo=bool(args))))
        return 0
    except (OSError, ValueError, BadZipFile, sqlite3.Error, subprocess.SubprocessError) as exc:
        print("Synthetic rehearsal stopped: "+type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
