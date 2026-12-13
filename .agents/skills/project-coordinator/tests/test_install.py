"""The installer must write only to a new config in a temporary checkout."""

from contextlib import redirect_stderr, redirect_stdout
import importlib.util
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[4] / "install.py"
spec = importlib.util.spec_from_file_location("coordinator_install", SOURCE)
install = importlib.util.module_from_spec(spec)
spec.loader.exec_module(install)


class InstallerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.root = self.base / "项目 总管's workspace"
        self.config = self.root / ".codex" / "config.toml"
        for name in install.REQUIRED:
            file = self.root / install.SKILL / name
            file.parent.mkdir(parents=True, exist_ok=True)
            file.touch()
        project = patch.object(install, "ROOT", self.root)
        project.start()
        self.addCleanup(project.stop)

    def run_cli(self, *args, tools=True):
        out, err = StringIO(), StringIO()
        with patch.object(install.shutil, "which", return_value="test.exe" if tools else None) as which:
            with redirect_stdout(out), redirect_stderr(err):
                code = install.main(args)
        if "--print" not in args and code == 0:
            which.assert_any_call("codex.exe" if os.name == "nt" else "codex")
        return code, out.getvalue(), err.getvalue()

    def test_print_roundtrips_paths_and_arguments_without_writes(self):
        with patch.object(install, "ROOT", self.root / '"a"'), \
                patch.object(sys, "executable", str(self.root / 'Python "双引号" 🐍' / "python.exe")):
            code, fragment, err = self.run_cli("--print")
            self.assertEqual((code, err), (0, ""))
            self.assertEqual(fragment.splitlines()[0], "[mcp_servers.project_coordinator]")
            if install.tomllib is not None:
                values = install.tomllib.loads(fragment)["mcp_servers"]["project_coordinator"]
            else:
                values = {k: json.loads(v) for k, v in (
                    line.split(" = ", 1) for line in fragment.splitlines()[1:])}
            self.assertEqual(values["command"], sys.executable)
            self.assertEqual(values["cwd"], str(install.ROOT))
            self.assertEqual(values["args"], ["-B", "-X", "utf8", "-u",
                                              ".agents/skills/project-coordinator/scripts/sidebar.py"])
            self.assertEqual((values["startup_timeout_sec"], values["tool_timeout_sec"]), (10, 35))
        self.assertFalse(self.config.parent.exists())

    def test_read_only_check_and_repeat_install(self):
        self.assertEqual(self.run_cli("--check")[0], 1)
        self.assertFalse(self.config.parent.exists())
        self.assertEqual(self.run_cli()[0], 0)
        original = self.config.read_bytes()
        self.assertEqual(original, self.run_cli("--print")[1].encode("utf-8"))
        with patch.object(install, "tomllib", None):
            self.assertEqual(self.run_cli("--check")[0], 0)
            self.assertEqual(self.run_cli()[0], 0)
        self.assertEqual(self.run_cli("--check", tools=False)[0], 1)
        self.assertEqual(self.config.read_bytes(), original)

    def test_never_overwrite_different_or_malformed_config(self):
        self.config.parent.mkdir()
        for original in (b"", b"\xff", b"[existing]\nvalue = 4\n",
                         b"mcp_servers = 1\n", b"[mcp_servers.project_coordinator]\ncommand='old'"):
            self.config.write_bytes(original)
            for args in ((), ("--check",)):
                with self.subTest(original=original, args=args):
                    code, _, error = self.run_cli(*args)
                    self.assertEqual(code, 1)
                    self.assertIn("--print", error)
                    self.assertEqual(self.config.read_bytes(), original)

    @unittest.skipIf(install.tomllib is None, "Semantic TOML checks require Python 3.11+")
    def test_existing_equivalent_section_survives_with_unrelated_settings(self):
        self.config.parent.mkdir()
        original = "# keep me\n[unrelated]\nport = 1\n" + self.run_cli("--print")[1]
        self.config.write_text(original, encoding="utf-8")
        self.assertEqual(self.run_cli()[0], 0)
        self.assertEqual(self.config.read_text(encoding="utf-8"), original)

    def test_refuses_linked_config_directory(self):
        other = self.base / "unrelated"
        other.mkdir()
        if os.name == "nt":
            # Creating a real symlink can require a privilege on Windows.
            # Exercise the directory junction attributes without elevating.
            self.config.parent.mkdir()
            junction = SimpleNamespace(st_mode=stat.S_IFDIR,
                                       st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
            with patch.object(Path, "lstat", return_value=junction):
                self.assertEqual(self.run_cli()[0], 1)
            self.assertFalse(self.config.exists())
        else:
            self.config.parent.symlink_to(other, target_is_directory=True)
            self.assertEqual(self.run_cli()[0], 1)
        self.assertEqual(list(other.iterdir()), [])

    def test_incomplete_release_and_old_python_do_not_write(self):
        with patch.object(sys, "version_info", (3, 9)):
            self.assertEqual(self.run_cli()[0], 1)
        (self.root / install.SKILL / "scripts/sidebar.py").unlink()
        code, _, err = self.run_cli()
        self.assertEqual(code, 1)
        self.assertIn("scripts/sidebar.py", err)
        self.assertFalse(self.config.parent.exists())

    def test_cwd_does_not_select_install_target(self):
        script = shutil.copyfile(SOURCE, self.root / "install.py")

        def launch(*args):
            return subprocess.run([sys.executable, "-B", str(script), *args],
                                  cwd=self.base, capture_output=True, encoding="utf-8")

        self.assertEqual(launch("--check", "--print").returncode, 2)
        self.assertEqual(launch("--print").returncode, 0)
        self.assertFalse(self.config.exists())
        result = launch()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.base / ".codex").exists())
        self.assertEqual(self.config.read_text(encoding="utf-8"), launch("--print").stdout)


if __name__ == "__main__":
    unittest.main()
