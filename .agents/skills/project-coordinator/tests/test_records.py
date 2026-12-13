"""Run with python -B -m unittest discover -s tests from the skill folder."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import overview
import records


class ProjectRecords(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        folder = patch.object(records, "DIRECTORY", self.folder)
        folder.start()
        self.addCleanup(folder.stop)
        self.root, self.prev, self.child = [str(uuid4()) for _ in range(3)]
        self.task = dict(id=self.child, status="done", updated=22,
                         canReply=True, lastTurnId=str(uuid4()), messages=[])
        reader = patch.object(overview, "read_threads", side_effect=lambda _: [self.task.copy()])
        self.reader = reader.start()
        self.addCleanup(reader.stop)
        self.previous = records.record_path(self.prev)
        self.previous.write_text(json.dumps({
            "focus": "旧目标", "threads": {self.child: dict(
                title="历史", updated=22, state="accepted", summary="原结论")}}), encoding="utf-8")
        self.fields = dict(name="接续", focus="新目标", notes=["注意时间"],
                           suggestions=["检查时区"], files=[{"name": "文档", "path": "说明.md"}],
                           previous=self.prev)

    def save(self, action, **args):
        return records.change(self.root, dict(root=self.root, version=records.read(self.root)[1],
                                              action=action, **args), self.reader)

    def test_read_old_and_restore_context_only(self):
        original = self.previous.read_bytes()
        self.assertEqual(records.catalog(self.root)[0]["id"], self.prev)
        old = overview.snapshot(self.root, self.prev)
        self.assertFalse(old["threads"][0]["canReply"])
        self.assertEqual(old["threads"][0]["status"], "accepted")
        self.save("context", fields=self.fields)
        current = overview.snapshot(self.root)
        self.assertEqual(current["previous"], self.prev)
        self.assertEqual(current["threads"][0]["status"], "done")
        self.assertTrue(current["threads"][0]["canReply"])
        self.assertEqual(self.previous.read_bytes(), original)

    def test_stale_save_does_not_overwrite_new_notes(self):
        version = self.save("context", fields=self.fields)
        with self.assertRaises(records.Conflict):
            records.change(self.root, dict(root=self.root, version="", action="context",
                                           fields=dict(self.fields, notes=[])), self.reader)
        self.assertEqual(records.read(self.root)[1], version)
        self.assertFalse(list(self.folder.glob("*.tmp")))

    def test_reopen_and_same_second_new_turn(self):
        args = dict(id=self.child, turn=self.task["lastTurnId"], updated=22)
        self.save("resolve", **args)
        self.save("context", fields=self.fields)
        self.assertEqual(overview.snapshot(self.root)["threads"][0]["status"], "accepted")
        self.save("reopen", **args)
        self.assertEqual(overview.snapshot(self.root)["threads"][0]["status"], "review")
        self.task["lastTurnId"] = str(uuid4())
        self.assertEqual(overview.snapshot(self.root)["threads"][0]["status"], "done")
        with self.assertRaises(records.Conflict):
            self.save("resolve", **args)

    def test_missing_or_running_task_cannot_be_accepted(self):
        self.task["status"] = "running"
        for child in (self.child, str(uuid4())):
            with self.assertRaises(records.Conflict):
                self.save("resolve", id=child, turn=self.task["lastTurnId"], updated=22)
        self.assertFalse(records.record_path(self.root).exists())

    def test_offline_history_is_not_live(self):
        self.reader.side_effect = RuntimeError()
        old = overview.snapshot(self.root, self.prev)
        self.assertTrue(old["offline"])
        self.assertEqual(old["threads"][0]["summary"], "原结论")
        self.assertEqual(old["threads"][0]["status"], "unknown")
        with self.assertRaises(RuntimeError):
            overview.snapshot(self.root)

    def test_missing_and_broken_records(self):
        (self.folder / "extra.json").write_text("{}")
        (self.folder / f"{uuid4()}.json").write_text("{")
        self.assertEqual(len(records.catalog(self.root)), 1)
        with self.assertRaises(LookupError):
            overview.snapshot(self.root, str(uuid4()))
        with self.assertRaises(ValueError):
            self.save("context", fields=dict(self.fields, previous=self.root))
        with self.assertRaises(ValueError):
            self.save("context", fields=dict(self.fields, notes="one"))
        self.assertFalse(records.record_path(self.root).exists())
