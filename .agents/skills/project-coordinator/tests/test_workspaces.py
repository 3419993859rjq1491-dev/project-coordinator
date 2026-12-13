"""Task registry, retries, native thread binding and read-only projection."""

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import overview
import records
import workspaces as ws


class WorkspaceRegistry(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.here = Path(folder.name).resolve()
        self.repo = self.here / "仓库 名"
        self.root, self.old, self.child, self.other = [str(uuid4()) for _ in range(4)]
        self.args = self.root, "orders", self.repo
        self.sha = "a" * 40
        self.mock(records, "DIRECTORY", self.here / ".coordinator")
        self.mock(ws, "MANAGED", self.here / "worktrees")
        self.mock(ws, "read_threads", return_value=[{"id": self.child}, {"id": self.other}])
        self.plan = self.mock(ws.git_workspace, "plan", side_effect=lambda repo, branch, base, path:
                              dict(repo=repo, branch=branch, base=self.sha, dirty=True))
        self.create = self.mock(ws.git_workspace, "create")
        self.inspect = self.mock(ws.git_workspace, "inspect",
                                 return_value=dict(status="ready", changed=0, ahead=0, behind=0))

    def mock(self, obj, name, *args, **kwargs):
        p = patch.object(obj, name, *args, **kwargs)
        self.addCleanup(p.stop)
        return p.start()

    def test_plan_is_read_only_and_rejects_occupied_paths(self):
        plan = ws.prepare(*self.args, preview=True)
        self.assertEqual(plan["branch"], "codex/orders")
        self.assertEqual(plan["base"], self.sha)
        path = Path(plan["path"])
        self.assertEqual(path.parents[1], ws.MANAGED)
        self.assertEqual(path.name, self.repo.name)
        self.assertFalse(records.DIRECTORY.exists())
        self.assertFalse(path.exists())
        path.mkdir(parents=True)
        for preview in (True, False):
            with self.assertRaises(ValueError):
                ws.prepare(*self.args, preview=preview)
        self.create.assert_not_called()

    def test_independent_tasks_and_reuse(self):
        original = ws.prepare(*self.args, branch="custom/orders", base=self.sha)
        item = ws.prepare(self.root, "items", self.repo)
        self.assertTrue(original["created"] and original["sourceDirty"])
        self.assertNotEqual(item["branch"], original["branch"])
        self.assertNotEqual(item["path"], original["path"])
        self.inspect.return_value.update(status="dirty", changed=3)
        reused = ws.prepare(*self.args)
        self.assertFalse(reused["created"])
        self.assertEqual(reused["branch"], "custom/orders")
        self.assertEqual(reused["changed"], 3)
        self.assertEqual(self.create.call_count, 2)
        self.assertEqual(ws.entries(self.old), [])
        with self.assertRaises(ValueError):
            ws.prepare(self.root, "orders", self.here / "other", preview=True)
        for args in (dict(base="b" * 40), dict(branch="codex/other")):
            with self.assertRaises(ValueError):
                ws.prepare(*self.args, **args)
        with self.assertRaises(ValueError):
            ws.refresh(self.root, "orders", self.here / "other")
        self.assertEqual(self.create.call_count, 2)

    def test_interrupted_reservation_can_be_checked_then_retried(self):
        self.create.side_effect = [OSError("interrupted"), None]
        with self.assertRaises(OSError):
            ws.prepare(*self.args)
        self.inspect.return_value.update(status="missing")
        self.assertFalse(ws.refresh(*self.args)["established"])
        self.inspect.return_value.update(status="ready")
        self.assertTrue(ws.prepare(*self.args)["created"])
        self.assertEqual(self.plan.call_args.args[2], self.sha)
        self.assertEqual(self.create.call_args_list[0], self.create.call_args_list[1])
        self.inspect.return_value.update(status="missing")
        self.assertFalse(ws.prepare(*self.args)["created"])
        self.assertEqual(self.create.call_count, 2)

    def test_one_verified_child_per_task_and_explicit_reassignment(self):
        ws.prepare(*self.args)
        ws.prepare(self.root, "items", self.repo)
        for invalid in (self.root, self.old, "invalid"):
            with self.assertRaises(ValueError):
                ws.refresh(*self.args, invalid)
        self.inspect.return_value.update(status="mismatch")
        self.assertIsNone(ws.refresh(*self.args, self.child)["child"])
        self.assertFalse(ws.views(self.root))
        self.inspect.return_value.update(status="ready")
        ws.refresh(*self.args, self.child)
        ws.refresh(*self.args, self.child)
        with self.assertRaises(ValueError):
            ws.refresh(*self.args, self.other)
        with self.assertRaises(ValueError):
            ws.refresh(self.root, "items", self.repo, self.child)
        with self.assertRaises(ValueError):
            ws.unbind(self.root, "orders", self.other)
        ws.unbind(self.root, "orders", self.child)
        ws.refresh(*self.args, self.other)
        self.assertEqual(list(ws.views(self.root)), [self.other])
        self.assertEqual(self.create.call_count, 2)

    def test_panel_reads_only_scoped_snapshots_including_saved_history(self):
        ws.prepare(*self.args)
        ws.refresh(*self.args, self.child)
        self.inspect.return_value.update(status="mismatch")
        ws.refresh(*self.args)
        self.inspect.reset_mock()
        records.record_path(self.root).write_text(json.dumps(
            {"threads": {self.child: {"git": {"branch": "untrusted"}}}}))
        task = dict(id=self.child, status="done", updated=2, lastTurnId="t")
        with patch.object(overview, "read_threads", side_effect=lambda _: [task.copy()]):
            panel = overview.Panel(self.root)
            status, data = panel.dispatch("data")
            self.assertEqual(status, 200)
            git = data["threads"][0]["git"]
            self.assertEqual(git["branch"], "codex/orders")
            self.assertEqual(git["status"], "mismatch")
            self.assertNotIn("git", overview.snapshot(self.old)["threads"][0])
            self.assertEqual(panel.dispatch("git/" + self.child, {}, writing=True)[0], 404)
        with patch.object(overview, "read_threads", side_effect=RuntimeError):
            saved = overview.snapshot(self.old, self.root)["threads"][0]
            self.assertEqual(saved["git"], git)
            self.assertTrue(saved["savedOnly"])
        self.inspect.assert_not_called()

    def test_unsafe_paths_and_invalid_ids_are_rejected(self):
        for args in [(self.root, "../other", self.repo), (self.root, "bad/path", self.repo),
                     ("invalid", "orders", self.repo), (self.root, "orders", "relative"),
                     (self.root, "orders", self.here)]:
            with self.assertRaises(ValueError):
                ws.prepare(*args)
        self.plan.assert_not_called()
        self.create.assert_not_called()

    def test_check_cli_returns_failure_and_updates_the_old_view(self):
        ws.prepare(*self.args)
        ws.refresh(*self.args, self.child)
        self.inspect.return_value.update(status="missing")
        output = io.StringIO()
        with patch.dict(os.environ, CODEX_THREAD_ID=self.root), redirect_stdout(output):
            with self.assertRaises(SystemExit) as err:
                ws.main(["check", "--repo", str(self.repo), "--task", "orders"])
        self.assertEqual(err.exception.code, 1)
        self.assertEqual(json.loads(output.getvalue())["status"], "missing")
        self.assertEqual(ws.views(self.root)[self.child]["status"], "missing")


if __name__ == "__main__":
    unittest.main()
