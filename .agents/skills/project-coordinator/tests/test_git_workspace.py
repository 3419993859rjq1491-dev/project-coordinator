"""Git plumbing against private, disposable repos, without persistent linked checkouts."""

import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import git_workspace as workspace


@unittest.skipUnless(shutil.which("git"), "Git unavailable")
class WorkspaceTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        self.repo = self.root / "临时 仓库"
        self.repo.mkdir()
        settings = patch.dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                              GIT_AUTHOR_NAME="Test", GIT_AUTHOR_EMAIL="test@example.invalid",
                              GIT_COMMITTER_NAME="Test", GIT_COMMITTER_EMAIL="test@example.invalid")
        settings.start()
        self.addCleanup(settings.stop)
        run = workspace._git

        def disallow_checkouts(repo, *args, **kwargs):
            self.assertNotEqual(args[:2], ("worktree", "add"))
            return run(repo, *args, **kwargs)

        guard = patch.object(workspace, "_git", disallow_checkouts)
        guard.start()
        self.addCleanup(guard.stop)
        # Use a real .git file as in a linked worktree. Only registration is simulated.
        self.git("init", "-q", "--initial-branch=main", "--separate-git-dir=" + str(self.root / "meta"))
        (self.repo / "old.txt").write_bytes(b"initial")
        self.git("add", "old.txt")
        self.git("commit", "-qm", "initial")
        self.sha = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return workspace._git(self.repo, *args)

    def test_plan_pins_commit_and_preserves_uncommitted_files(self):
        branch = "codex/测试"
        self.git("tag", "start")
        self.git("commit", "--allow-empty", "-qm", "next")
        self.assertFalse(workspace.plan(self.repo, branch)["dirty"])
        (self.repo / "old.txt").write_bytes(b"user edits")
        planned = workspace.plan(self.repo, branch, "start")
        self.assertEqual(planned, dict(repo=str(self.repo), branch=branch, base=self.sha, dirty=True))
        self.assertEqual((self.repo / "old.txt").read_bytes(), b"user edits")
        self.assertEqual(self.git("branch", "--show-current"), "main")
        self.assertEqual(self.git("branch", "--list", branch), "")

    def test_rejects_nested_path_bad_refs_collisions_and_missing_base(self):
        nested = self.repo / "directory"
        nested.mkdir()
        for repo, branch, base in [(nested, "codex/x", "HEAD"), (self.repo, "main", "HEAD"),
                                   (self.repo, "main/x", "HEAD"), (self.repo, "--force", "HEAD"),
                                   (self.repo, "bad..branch", "HEAD"), (self.repo, "@{-1}", "HEAD"),
                                   (self.repo, "codex/x", "unknown"), (self.repo, "codex/x", "-v")]:
            with self.subTest(branch=branch, base=base), self.assertRaises((RuntimeError, ValueError)):
                workspace.plan(repo, branch, base)

    def test_repo_without_commits_stays_empty(self):
        empty = self.root / "empty"
        empty.mkdir()
        workspace._git(empty, "init", "-q", "--initial-branch=main")
        with self.assertRaisesRegex(RuntimeError, "起点"):
            workspace.plan(empty, "codex/new")
        self.assertFalse(workspace._git(empty, "for-each-ref"))

    def test_missing_checkout_still_owns_registered_branch_and_location(self):
        stale = self.root / "消失的 工作树"
        run = workspace._git

        def simulate(repo, *args, **kwargs):
            if args[:2] == ("worktree", "list"):
                return (run(repo, *args, **kwargs) +
                        f"worktree {stale}\0HEAD {self.sha}\0branch refs/heads/stale\0prunable gone\0\0")
            return run(repo, *args, **kwargs)

        with patch.object(workspace, "_git", simulate):
            with self.assertRaisesRegex(ValueError, "分支已存在"):
                workspace.plan(self.repo, "stale")
            with self.assertRaisesRegex(ValueError, "路径已登记"):
                workspace.create(self.repo, "codex/new", self.sha, stale)
        self.assertFalse(stale.exists())

    def test_create_rechecks_availability_and_uses_pinned_commit(self):
        path = self.root / "新 工作树"
        planned = workspace.plan(self.repo, "codex/new")
        self.git("commit", "--allow-empty", "-qm", "moved")
        with self.assertRaises(ValueError):
            workspace.create(self.repo, "codex/new", "HEAD", path)
        with self.assertRaises(ValueError):
            workspace.create(self.repo, "codex/new", self.sha, self.repo)
        with self.assertRaises(ValueError):
            workspace.create(self.repo, "codex/new", self.sha, "relative")
        run = workspace._git
        additions = []

        def simulate(repo, *args, **kwargs):
            if args[:2] == ("worktree", "add"):
                additions.append((repo, args))
                return ""
            return run(repo, *args, **kwargs)

        with patch.object(workspace, "_git", simulate):
            workspace.create(planned["repo"], planned["branch"], planned["base"], path)
            self.git("branch", "codex/new")
            with self.assertRaises(ValueError):
                workspace.create(self.repo, "codex/new", self.sha, path)
        self.assertEqual(additions, [(self.repo, ("worktree", "add", "-b", "codex/new", "--",
                                                   str(path), self.sha))])

    def test_status_counts_renames_once_and_checks_the_baseline(self):
        def status(base):
            return workspace.inspect(self.repo, "main", base, self.repo)

        with patch.object(workspace, "_trees", return_value=[(str(self.repo), "refs/heads/main")]):
            self.assertEqual(status(self.sha), dict(status="ready", changed=0, ahead=0, behind=0))
            self.git("commit", "--allow-empty", "-qm", "next")
            self.git("mv", "old.txt", "renamed.txt")
            (self.repo / "新增.txt").write_bytes(b"new")
            self.assertEqual(status(self.sha), dict(status="dirty", changed=2, ahead=1, behind=0))
            self.git("commit", "-qm", "rename")
            newer = self.git("rev-parse", "HEAD")
            self.assertEqual(status(newer)["changed"], 1)
            self.assertEqual(workspace.inspect(self.repo, "other", self.sha, self.repo)["status"],
                             "mismatch")
            self.git("branch", "-m", "different")
            self.assertEqual(status(self.sha)["status"], "mismatch")
            self.git("checkout", "-qb", "main", self.sha)
            self.assertEqual(status(newer), dict(status="mismatch", changed=1, ahead=0, behind=2))

    def test_missing_unregistered_unrelated_and_unavailable(self):
        def status(path):
            return workspace.inspect(self.repo, "main", self.sha, path)["status"]

        self.assertEqual(status(self.root / "missing"), "missing")
        self.assertEqual(status(self.repo), "mismatch")
        other = self.root / "other"
        other.mkdir()
        workspace._git(other, "init", "-q", "--initial-branch=main",
                       "--separate-git-dir=" + str(self.root / "other-meta"))
        with patch.object(workspace, "_trees", return_value=[(str(other), "refs/heads/main")]):
            self.assertEqual(status(other), "mismatch")
        with patch.object(workspace, "_git", side_effect=RuntimeError("unavailable")):
            self.assertEqual(status(self.repo), "unknown")


if __name__ == "__main__":
    unittest.main()
