"""Offline integrity checks around an external encrypted backup, never an encryptor.

Keep the plaintext manifest inside the encrypted package, and its receipt separately.
Call only on a quiescent synthetic export, never on a live SQLite/WAL directory.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
import re
from tempfile import gettempdir

from .events import local_path
from .ledger import fingerprint
from .models import dumps, require

ROOT = Path(__file__).resolve().parents[2]
SCRATCH = ROOT / "data" / "_scratch" / "personal-cio-b1"
TEMP = Path(gettempdir()).resolve()


def _path(raw, *, archive=False):
    original = Path(raw)
    require(".." not in original.parts and not original.as_posix().startswith("//"), "invalid backup path")
    resolved = local_path(original)
    require(original.absolute() == resolved, "redirected backup path")
    outside = (resolved != TEMP and resolved.is_relative_to(TEMP) and not resolved.is_relative_to(ROOT))
    require(outside or (not archive and resolved != SCRATCH and resolved.is_relative_to(SCRATCH)),
            "backup outside rehearsal boundary")
    base = TEMP if outside else SCRATCH
    for part in resolved.relative_to(base).parts:
        base = base/part
        require(not base.is_symlink() and not getattr(base, "is_junction", lambda: False)(),
                "links disabled in backups")
    return resolved


def _directory(raw):
    root = _path(raw)
    require(root.is_dir(), "expected isolated export folder")
    return root


def _name(name):
    require(isinstance(name, str) and 0 < len(name) <= 256 and all(
        re.fullmatch(r"[\w-][\w.-]*", p) and not p.endswith(".") for p in name.split("/")),
        "relative export filename required")
    require(not name.lower().endswith(("-wal", "-shm", "-journal")), "live database files disabled")
    return name


def _digest(path):
    require(path.is_file() and path.stat().st_nlink == 1, "regular standalone file required")
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            h.update(chunk)
            size += len(chunk)
    return {"bytes": size, "sha256": h.hexdigest()}


def build_manifest(source, files):
    """Hash only an explicit allowlist. Store portable relative names, never source paths."""
    root = _directory(source)
    require(isinstance(files, (list, tuple)) and files, "explicit backup list required")
    names = sorted(_name(n) for n in files)
    require(len(names) == len(set(n.casefold() for n in names)), "duplicate export entry")
    rows = []
    for name in names:
        path = _path(root/name)
        require(path.is_relative_to(root), "backup entry escaped root")
        require(not any(path.with_name(path.name+tail).exists() for tail in ("-wal", "-shm", "-journal")),
                "use a closed database export")
        rows.append(dict(path=name, **_digest(path)))
    return {"version": 1, "files": rows, "manifest_sha256": fingerprint(dumps(rows))}


def _entries(manifest):
    require(isinstance(manifest, dict) and set(manifest) == {"version", "files", "manifest_sha256"}
            and type(manifest["version"]) is int and manifest["version"] == 1
            and type(manifest["files"]) is list and manifest["files"], "invalid manifest")
    names = []
    for row in manifest["files"]:
        require(isinstance(row, dict) and set(row) == {"path", "bytes", "sha256"}
                and type(row["bytes"]) is int and row["bytes"] >= 0
                and isinstance(row["sha256"], str) and re.fullmatch("[a-f0-9]{64}", row["sha256"]),
                "invalid manifest entry")
        names.append(_name(row["path"]))
    require(fingerprint(dumps(manifest["files"])) == manifest["manifest_sha256"]
            and names == sorted(names) and len(set(x.casefold() for x in names)) == len(names),
            "manifest integrity failure")
    return names


def _target(source, target):
    root = _directory(source)
    path = _path(target, archive=True)
    require(not path.is_relative_to(root) and path.parent.is_dir()
            and path.suffix.lower() in (".age", ".gpg", ".enc") and _name(path.name),
            "expected separate external archive target")
    return path


def validate_archive_target(source, target):
    """Preflight only. The external archiver must also exclusively create the destination."""
    path = _target(source, target)
    require(not path.exists(), "refusing to overwrite archive")
    return path


def archive_receipt(source, manifest, archive):
    """Bind opaque archive bytes to the original manifest; no validation of encryption or keys."""
    files = _entries(manifest)
    require(build_manifest(source, files) == manifest, "export changed during backup")
    digest = _digest(_target(source, archive))
    require(digest["bytes"] > 0, "empty archive")
    return dict(manifest_sha256=manifest["manifest_sha256"], **digest)


def verify_archive(receipt, manifest, archive):
    _entries(manifest)
    return receipt == dict(manifest_sha256=manifest["manifest_sha256"],
                           **_digest(_path(archive, archive=True)))


def _restored_names(root, folder):
    for entry in folder.iterdir():
        item = _path(entry)
        require(item.is_relative_to(root), "restored entry escaped root")
        if item.is_dir():
            yield from _restored_names(root, item)
        else:
            yield item.relative_to(root).as_posix()


def verify_restore(manifest, restored_dir, *, source=None):
    """Verify a dedicated plaintext restore in a different, preselected rehearsal directory."""
    files = _entries(manifest)
    root = _directory(restored_dir)
    if source is not None:
        origin = _directory(source)
        require(not root.is_relative_to(origin) and not origin.is_relative_to(root),
                "expected a separate restoration directory")
    if sorted(_restored_names(root, root)) != files:
        return False
    return build_manifest(root, files) == manifest
