import re
import subprocess
import sys
import unittest
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
INDEXES = (ROOT / "PROJECT_INDEX.md", ROOT / "ai-plan/INDEX.md",
           ROOT / "Doc/README.md", *sorted(p for p in (ROOT / "Doc").glob("*.md") if p.name != "README.md"))
CHECK_GIT = __name__ == "__main__" and "--check-git" in sys.argv


class ProjectIndexTests(unittest.TestCase):
    def test_local_links(self):
        files = set(INDEXES)
        for index in INDEXES:
            links = re.findall(r"\]\(([^)\n]+)\)", index.read_text(encoding="utf-8"))
            self.assertTrue(links, f"{index.name} 未找到 Markdown 链接")
            for link in links:
                url = urlsplit(link)
                if url.scheme or url.netloc or not url.path:
                    continue
                target = (index.parent / unquote(url.path)).resolve()
                with self.subTest(index=index.name, link=link):
                    self.assertTrue(target.is_relative_to(ROOT) and target.is_file(), "仓库文件不存在")
                    files.add(target)
        if CHECK_GIT:
            tracked = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode("utf-8")
            missing = {p.relative_to(ROOT).as_posix() for p in files} - set(tracked.split("\0"))
            if missing:
                self.fail(f"有 {len(missing)} 个文件尚未纳入 Git：\n" + "\n".join(sorted(missing)))


if __name__ == "__main__":
    unittest.main(argv=[arg for arg in sys.argv if arg != "--check-git"])
