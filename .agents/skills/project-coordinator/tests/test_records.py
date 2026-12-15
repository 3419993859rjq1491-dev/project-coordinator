"""Run with python -B -m unittest discover -s tests from the skill folder."""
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

    def test_register_only_verified_native_child_and_preserve_user_fields(self):
        self.save("context", fields=self.fields)
        self.save("resolve", id=self.child, turn=self.task["lastTurnId"], updated=22)
        before, version = records.read(self.root)
        with patch.dict(os.environ, CODEX_THREAD_ID=self.root), redirect_stdout(StringIO()) as stream:
            overview.main(["--register", self.child, "--title", " 面板 ", "--brief", "同步显示"])
        result = json.loads(stream.getvalue())
        self.assertTrue(result["changed"])
        self.assertNotEqual(result["version"], version)
        before["threads"][self.child].update(title="面板", brief="同步显示")
        self.assertEqual(records.read(self.root), (before, result["version"]))
        self.reader.assert_called_with(self.root)
        retry = records.register(self.root, self.child, "覆盖", "新内容", self.reader)
        self.assertFalse(retry["changed"])
        self.assertEqual(records.read(self.root), (before, result["version"]))

    def test_registration_rejects_missing_and_mixed_targets_without_writing(self):
        with patch.dict(os.environ, CODEX_THREAD_ID=self.root), redirect_stderr(StringIO()):
            args = ["--register", self.child, "--title", "面板"]
            for invalid in (args + ["--list"], args + ["--handover", self.prev],
                            args + ["--project", self.prev], args + ["--brief", "字"*301],
                            ["--register", self.prev, "--title", "历史任务"],
                            ["--register", self.root, "--title", "本身"],
                            ["--register", self.child], ["--title", "未指定"],
                            ["--register", self.child, "--title", " "]):
                with self.assertRaises(SystemExit) as error:
                    overview.main(invalid)
                self.assertEqual(error.exception.code, 2)
        self.assertEqual(records.read(self.root), ({}, ""))
        self.assertEqual(overview.Panel(self.root).dispatch("record", dict(
            action="register", id=self.child, title="面板", root=self.root, version=""), writing=True)[0], 400)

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

    def cli(self, *args):
        output = StringIO()
        with patch.dict(os.environ, CODEX_THREAD_ID=self.root), redirect_stdout(output), redirect_stderr(StringIO()):
            overview.main(list(args))
        return json.loads(output.getvalue())

    def test_handover_preview_and_confirm_only_selected_conclusions(self):
        other = str(uuid4())
        old, _ = records.read(self.prev)
        old.update(name="旧项目", notes=["注意时间", "旧约定"], suggestions=["旧建议"],
                   files=[dict(name="旧称", path="说明.md"), dict(name="A", path="a.md")])
        old["threads"][other] = dict(state="accepted", summary="不应带入")
        self.previous.write_text(json.dumps(old), encoding="utf-8")
        target = records.record_path(self.root)
        current_tasks = {other: dict(title="现有任务")}
        target.write_text(json.dumps(dict(self.fields, previous="", threads=current_tasks)), encoding="utf-8")
        before = {p: p.read_bytes() for p in self.folder.iterdir()}
        args = ["--handover", self.prev, "--conclusion", self.child]
        preview = self.cli(*args)
        self.assertFalse(preview["applied"])
        self.assertEqual({p: p.read_bytes() for p in self.folder.iterdir()}, before)
        self.assertNotIn("不应带入", str(preview))
        self.assertNotIn("原结论", str(self.cli("--handover", self.prev)))
        fields = preview["fields"]
        self.assertEqual(fields["name"], "接续")
        self.assertEqual(fields["focus"], "新目标\n旧目标")
        self.assertEqual(fields["notes"][:2], ["注意时间", "旧约定"])
        self.assertEqual(fields["suggestions"], ["检查时区", "旧建议"])
        self.assertEqual([f["name"] for f in fields["files"]], ["文档", "A"])
        for marker in ("需复核", self.prev, self.child, "原结论"):
            self.assertIn(marker, fields["notes"][-1])
        applied = self.cli(*args, "--confirm", preview["token"])
        self.assertTrue(applied["applied"])
        self.assertEqual(records.read(self.root), (dict(fields, threads=current_tasks), applied["version"]))
        self.assertEqual(self.previous.read_bytes(), before[self.previous])
        self.assertEqual(self.cli(*args)["fields"], fields)
        self.reader.assert_not_called()

    def test_handover_only_conclusions_preserves_edits_without_trial_context(self):
        old, _ = records.read(self.prev)
        old.update(name="试验项目", notes=["旧授权"], suggestions=["发布"],
                   files=[dict(name="试验仓库", path="trial")])
        self.previous.write_text(json.dumps(old), encoding="utf-8")
        base = dict(self.fields, previous="", threads={str(uuid4()): dict(title="进行中")})
        base["files"].append(dict(name="第二个名称", path="说明.md"))
        records.record_path(self.root).write_text(json.dumps(base), encoding="utf-8")
        args = ["--handover", self.prev, "--include", "none", "--conclusion", self.child]
        preview = self.cli(*args)
        for marker in ("试验项目", "旧授权", "旧目标", "发布", "试验仓库"):
            self.assertNotIn(marker, str(preview))
        # Even with an existing name, a different selection needs a fresh preview.
        different = [*args[:3], "name", *args[4:]]
        self.assertEqual(self.cli(*different)["fields"], preview["fields"])
        with self.assertRaises(SystemExit):
            self.cli(*different, "--confirm", preview["token"])
        self.assertEqual(records.read(self.root)[0], base)
        self.cli(*args, "--confirm", preview["token"])
        saved, _ = records.read(self.root)
        self.assertIn("原结论", saved["notes"].pop())
        self.assertEqual(saved, dict(base, previous=self.prev))
        # Dropping the conclusion also changes the selection after deduplication.
        token = self.cli(*args)["token"]
        with self.assertRaises(SystemExit):
            self.cli(*args[:4], "--confirm", token)

    def test_handover_selected_groups_only(self):
        old = dict(self.fields, previous="")
        self.previous.write_text(json.dumps(old), encoding="utf-8")
        args = ["--handover", self.prev, "--include", "files", "--include", "focus"]
        preview = self.cli(*args)
        self.assertEqual(preview["fields"], dict(name="", focus=old["focus"], notes=[],
                         suggestions=[], files=old["files"], previous=self.prev))
        self.cli(*args, "--confirm", preview["token"])
        self.assertEqual(records.read(self.root)[0], preview["fields"])

    def test_confirmation_checks_both_versions_and_selection(self):
        args = ["--handover", self.prev]
        token = self.cli(*args)["token"]
        with self.assertRaises(SystemExit):
            self.cli(*args, "--conclusion", self.child, "--confirm", token)
        self.previous.write_bytes(self.previous.read_bytes() + b" ")
        with self.assertRaises(SystemExit):
            self.cli(*args, "--confirm", token)
        self.assertFalse(records.record_path(self.root).exists())
        preview = self.cli(*args)
        self.save("context", fields=self.fields)
        before = records.read(self.root)
        with self.assertRaises(SystemExit):
            self.cli(*args, "--confirm", preview["token"])
        self.assertEqual(records.read(self.root), before)

    def test_stale_panel_handover_rejected_even_for_same_source(self):
        version = self.save("context", fields=self.fields)
        payload = dict(root=self.root, version=version, action="handover",
                       fields=self.fields, sourceVersion=records.read(self.prev)[1])
        self.previous.write_text("{}", encoding="utf-8")
        panel = overview.Panel(self.root)
        self.assertEqual(panel.dispatch("record", payload, writing=True)[0], 409)
        self.assertEqual(records.read(self.root)[1], version)
        payload.pop("sourceVersion")
        self.assertEqual(panel.dispatch("record", payload, writing=True)[0], 400)

    def test_invalid_handover_never_launches_panel_or_writes(self):
        self.previous.write_text(json.dumps({"threads": {
            self.child: dict(state="review", summary="未验收")}}), encoding="utf-8")
        with patch.object(overview, "launch") as launch:
            for args in (["--confirm", "abc"], ["--conclusion", self.child], ["--include", "none"],
                         ["--handover", self.prev, "--include", "none", "--include", "focus"],
                         ["--handover", self.prev, "--include", "threads"],
                         ["--handover", self.root], ["--handover", str(uuid4())],
                         ["--handover", self.prev, "--list"],
                         ["--handover", self.prev, "--conclusion", self.child]):
                with self.subTest(args=args), self.assertRaises(SystemExit):
                    self.cli(*args)
            launch.assert_not_called()
        self.assertFalse(records.record_path(self.root).exists())

    def test_rejects_cycles_and_concurrent_opposing_links(self):
        target = records.record_path(self.root)
        target.write_text("{}", encoding="utf-8")
        ancestor = str(uuid4())
        records.record_path(ancestor).write_text(json.dumps({"previous": self.root}), encoding="utf-8")
        self.previous.write_text(json.dumps({"previous": ancestor}), encoding="utf-8")
        with self.assertRaises(ValueError):
            records.handover(self.root, self.prev)
        with self.assertRaises(ValueError):
            self.save("context", fields=self.fields)
        self.previous.write_text("{}", encoding="utf-8")
        previews = [records.handover(a, b) for a, b in ((self.root, self.prev), (self.prev, self.root))]

        def attempt(body):
            try:
                records.change(body["root"], dict(body, action="handover"), None)
                return True
            except (records.Conflict, ValueError):
                return False

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sum(pool.map(attempt, previews)), 1)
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
