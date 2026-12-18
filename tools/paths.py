"""Shared project and build output paths for local tools."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / 'dist'


def write_dist(name: str, content: str) -> Path:
    DIST.mkdir(exist_ok=True)
    target = DIST / name
    tmp = target.with_suffix('.tmp')
    tmp.write_text(content, encoding='utf8')
    tmp.replace(target)
    return target
