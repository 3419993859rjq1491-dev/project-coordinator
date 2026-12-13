"""All requests use a private temporary database. No Codex connections."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import inbox
import records


class InboxTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name) / "测试 收件箱"
        folder = patch.object(records, "DIRECTORY", self.folder)
        folder.start()
        self.addCleanup(folder.stop)
        self.root, self.child, self.turn, self.id, self.other = [str(uuid4()) for _ in range(5)]
        self.key = self.root, self.child, self.id
        self.args = self.root, self.child, self.turn, " 请核对边界 ", self.id

    def test_lazy_persistence_and_retry(self):
        self.assertEqual(inbox.list_items(self.root), [])
        self.assertFalse(self.folder.exists())
        item = inbox.submit(*self.args)
        self.assertTrue((self.folder / "inbox.sqlite3").is_file())
        self.assertEqual(item, dict(id=self.id, threadId=self.child, turnId=self.turn,
                                    text="请核对边界", state="queued", created=item["created"],
                                    updated=item["created"], reply=""))
        self.assertIsInstance(item["created"], int)
        self.assertEqual(inbox.submit(*self.args), item)
        self.assertEqual(inbox.list_items(self.root, self.child), [item])
        for turn, text in [(self.other, item["text"]), (self.turn, "改需求")]:
            with self.assertRaises(inbox.Conflict):
                inbox.submit(self.root, self.child, turn, text, self.id)
        cancelled = inbox.cancel(*self.key)
        self.assertEqual(cancelled["state"], "cancelled")
        self.assertEqual(inbox.submit(*self.args), cancelled)
        with self.assertRaises(inbox.Conflict):
            inbox.claim(*self.key)

    def test_isolation_across_coordinators_and_children(self):
        item = inbox.submit(*self.args)
        self.assertEqual(inbox.list_items(self.other), [])
        self.assertEqual(inbox.list_items(self.root, self.other), [])
        with self.assertRaises(inbox.Conflict):
            inbox.cancel(self.other, self.child, self.id)
        with self.assertRaises(inbox.Conflict):
            inbox.claim(self.root, self.other, self.id)
        other = inbox.submit(self.root, self.other, self.turn, "另一项", self.id)
        self.assertEqual(inbox.list_items(self.root), [item, other])
        self.assertEqual(inbox.list_items(self.root, self.other), [other])

    def test_single_claim_and_only_claimant_can_finish(self):
        def receive(actor):
            try:
                inbox.claim(*self.key, actor=actor)
                return actor
            except inbox.Conflict:
                return None

        actors = [self.root, self.child]
        with ThreadPoolExecutor(2) as pool:
            attempts = list(pool.map(inbox.submit, *zip(self.args, self.args)))
            self.assertEqual(attempts[0], attempts[1])
            owners = [owner for owner in pool.map(receive, actors) if owner]
        self.assertEqual(len(owners), 1)
        self.assertEqual(len(inbox.list_items(self.root)), 1)
        owner = owners[0]
        actors.remove(owner)
        with self.assertRaises(inbox.Conflict):
            inbox.finish(*self.key, "done", "结果", actor=actors[0])
        with self.assertRaises(inbox.Conflict):
            inbox.cancel(*self.key)
        blocked = inbox.finish(*self.key, "blocked", "需要补充信息", actor=owner)
        self.assertEqual(blocked["state"], "blocked")
        done = inbox.finish(*self.key, "done", "已核对", actor=owner)
        self.assertEqual(done["reply"], "已核对")
        self.assertEqual(inbox.submit(*self.args)["state"], "done")
        with self.assertRaises(inbox.Conflict):
            inbox.claim(*self.key, actor=owner)

    def test_invalid_fields_do_not_create_database(self):
        for index, value in [(0, None), (1, self.root), (2, "bad"), (3, " "), (3, "x\0"),
                             (3, "a"*8001), (3, []), (4, 2)]:
            args = list(self.args)
            args[index] = value
            with self.subTest(index=index), self.assertRaises(ValueError):
                inbox.submit(*args)
        with self.assertRaises(ValueError):
            inbox.finish(*self.key, "queued", "无效")
        with self.assertRaises(ValueError):
            inbox.finish(*self.key, "done", "")
        self.assertFalse(self.folder.exists())

    def cli(self, actor, *args):
        out = StringIO()
        with patch.dict(os.environ, CODEX_THREAD_ID=actor), redirect_stdout(out), redirect_stderr(StringIO()):
            inbox.main(args)
        return json.loads(out.getvalue())

    def test_cli_scope_and_pending_items(self):
        item = inbox.submit(*self.args)
        scope = ["--root", self.root, "--child", self.child]
        self.assertEqual(self.cli(self.root, "list"), [item])
        self.assertEqual(self.cli(self.child, *scope, "list"), [item])
        with self.assertRaises(SystemExit):
            self.cli(self.other, *scope, "list")
        with self.assertRaises(SystemExit):
            self.cli(self.child, "--root", self.root, "list")
        with self.assertRaises(SystemExit):
            self.cli(self.root, "claim", self.id)
        self.assertEqual(self.cli(self.child, *scope, "claim", self.id)["state"], "received")
        self.cli(self.child, *scope, "blocked", self.id, "--reply", "待确认")
        self.assertEqual(self.cli(self.root, "list")[0]["state"], "blocked")
        self.cli(self.child, *scope, "done", self.id, "--reply", "已确认")
        self.assertEqual(self.cli(self.root, "list"), [])
        self.assertEqual(self.cli(self.root, "list", "--all")[0]["state"], "done")


if __name__ == "__main__":
    unittest.main()
