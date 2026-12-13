"""The test fixture includes deliberately private, unrelated files."""

from hashlib import sha256
from pathlib import Path
import sys
import tempfile
import unittest
from uuid import uuid4
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
import release


class SourceBundle(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        for name in release.PUBLIC:
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_text('{"version":"1.0.0-rc.1"}', encoding="utf-8")

    def test_private_data_and_extra_source_files_do_not_ship(self):
        for name in (".codex/config.toml", ".coordinator/inbox.sqlite3",
                     ".coordinator/trials/example/account.txt", ".env",
                     ".agents/skills/project-coordinator/scripts/private.py"):
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_text("local-only", encoding="utf-8")
        output = self.root / "dist"
        expected = release.build(self.root, check=True)
        self.assertFalse(output.exists())
        label, count, digest = release.build(self.root)
        self.assertEqual((label, count, digest), expected)
        archive = output / (label + ".zip")
        self.assertEqual(sha256(archive.read_bytes()).hexdigest(), digest)
        self.assertEqual((output / (archive.name + ".sha256")).read_text().split(),
                         [digest, archive.name])
        with ZipFile(archive) as bundle:
            self.assertEqual(set(bundle.namelist()), {f"{label}/{n}" for n in release.PUBLIC})
            for name in bundle.namelist():
                self.assertEqual(bundle.read(name), (output / name).read_bytes())
                self.assertNotIn(b"local-only", bundle.read(name))
        (output / label / "README.md").write_text("edited", encoding="utf-8")
        with self.assertRaises(ValueError):
            release.build(self.root)
        self.assertEqual((output / label / "README.md").read_text(), "edited")

    def test_fail_closed_on_missing_or_personal_data(self):
        path = self.root / "README.md"
        path.unlink()
        with self.assertRaises(ValueError):
            release.build(self.root)
        identifier = str(uuid4())
        for text in (str(self.root), identifier[:14] + "7" + identifier[15:],
                     "http://127.0.0.1:1234/" + "x" * 32 + "/"):
            path.write_text(text, encoding="utf-8")
            with self.assertRaises(ValueError):
                release.build(self.root)
        self.assertFalse((self.root / "dist").exists())
