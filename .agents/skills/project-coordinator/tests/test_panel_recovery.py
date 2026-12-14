"""Cross-check the desktop adapter and a disposable local coordinator."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import inbox
import overview
import progress
import records
import sidebar
import wake


def uid():
    return str(uuid4())


class PanelRecovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        directory = patch.object(records, "DIRECTORY", Path(tmp.name))
        directory.start()
        self.addCleanup(directory.stop)
        self.root, self.past, self.child, self.turn, self.req = (uid() for _ in range(5))
        self.task = dict(id=self.child, parent=self.root, updated=10, canReply=True,
                         status="done", lastTurnId=self.turn, messages=[])
        reader = patch.object(overview, "read_threads", side_effect=lambda root:
                              [self.task.copy()] if root == self.root else [])
        reader.start()
        self.addCleanup(reader.stop)
        for root in (self.root, self.past):
            records.record_path(root).write_text(json.dumps({"name": root}), encoding="utf-8")
        self.app = sidebar.Sidebar()
        self.app.root = None

    def submit(self):
        body = dict(requestId=self.req, turnId=self.turn, text="隔离测试")
        code, _ = overview.Panel(self.root).dispatch("request/" + self.child, body, writing=True)
        self.assertEqual(code, 202)

    def test_first_load_without_query_and_invalid_query(self):
        panel = overview.Panel(self.root)
        for path in ("data", "data?", "data?project=" + self.root):
            status, result = panel.dispatch(path)
            self.assertEqual(status, 200, path)
            self.assertEqual(result["root"], self.root)
        self.assertEqual(panel.dispatch("data?invalid")[0], 400)
        self.assertEqual(panel.dispatch("chat/" + self.child)[0], 200)

    def test_only_bound_host_can_start_probe_or_reserve_notification(self):
        self.submit()
        probe = uid()
        for path, body in (("probe", dict(id=probe)), ("wake/" + self.child,
                           dict(requestId=self.req, attempt=uid(), state="sending"))):
            args = dict(root=self.root, path=path, body=body)
            for host in (None, self.past):
                reply = self.app.call("coordinator_update", args, host)["_meta"]["panel"]
                self.assertEqual(reply["status"], 403)
            reply = self.app.call("coordinator_update", args, self.root)["_meta"]["panel"]
            self.assertIn(reply["status"], (200, 201))
        self.assertEqual(overview.snapshot(self.root)["probe"]["state"], "pending")
        wake.confirm(self.root, probe)
        self.assertEqual(overview.snapshot(self.root)["probe"]["state"], "confirmed")
        self.assertIsNone(overview.snapshot(self.root, self.past)["probe"])
        [item] = overview.Panel(self.root).chat_view(self.child)["requests"]
        self.assertEqual(item["notification"]["state"], "sending")
        self.assertEqual(item["state"], "queued")

    @patch.object(overview, "idle_status")
    def test_idle_dispatch_rechecks_binding_and_turn(self, status):
        self.submit()
        panel, prior = overview.Panel(self.root), uid()
        self.assertEqual(panel.dispatch("idle")[0], 403)
        self.assertEqual(panel.dispatch("idle?project=" + self.past, bound=True)[0], 404)
        status.assert_not_called()
        status.return_value = {"state": "busy"}
        self.assertEqual(panel.dispatch("idle", bound=True), (200, {"state": "busy"}))
        for path, body in (("probe", dict(id=uid())), ("wake/" + self.child,
                           dict(requestId=self.req, attempt=uid(), state="sending"))):
            body["idleTurn"] = prior
            for state in ({"state": "busy"}, {"state": "hold"}, {"state": "idle", "turn": uid()}):
                status.return_value = state
                self.assertEqual(panel.dispatch(path, body, writing=True, bound=True)[0], 409)
            status.return_value = {"state": "idle", "turn": prior}
            self.assertIn(panel.dispatch(path, body, writing=True, bound=True)[0], (200, 201))
        self.assertEqual(wake.probe(self.root)["idleTurn"], prior)
        self.assertEqual(wake.views(self.root, self.child)[self.req]["state"], "sending")

    def test_pause_and_new_turn_block_notification_before_sending(self):
        self.submit()
        panel = overview.Panel(self.root)
        body = dict(requestId=self.req, attempt=uid(), state="sending")
        for state, turn in (("paused", self.turn), ("done", uid())):
            self.task.update(status=state, lastTurnId=turn)
            status, _ = panel.dispatch("wake/" + self.child, body, bound=True, writing=True)
            self.assertEqual(status, 409)
            self.assertFalse(wake.views(self.root, self.child))

    def test_recovery_across_turns_does_not_transfer_or_repeat_work(self):
        self.submit()
        key = self.root, self.child, self.req
        inbox.claim(*key, actor=self.child)
        self.task.update(lastTurnId=uid(), status="running")
        self.assertEqual(overview.snapshot(self.root)["recovery"], [])
        self.task.update(status="done")
        [suggestion] = overview.snapshot(self.root)["recovery"]
        self.assertEqual(suggestion["action"], "resume")
        self.assertEqual(suggestion["turnId"], self.task["lastTurnId"])
        self.assertEqual(overview.snapshot(self.root, self.past)["recovery"], [])
        with self.assertRaises(inbox.Conflict):
            inbox.claim(*key, actor=self.child)
        with self.assertRaises(inbox.Conflict):
            inbox.finish(*key, "done", "代填", actor=self.root)
        inbox.finish(*key, "done", "已补回执", actor=self.child)
        self.assertEqual(overview.snapshot(self.root)["recovery"], [])
        self.assertEqual(len(inbox.list_items(self.root)), 1)

    def test_progress_preserves_edits_and_never_follows_into_history(self):
        before = records.read(self.root)
        progress.publish(self.past, "历史进度", "done")
        with patch.object(progress, "time") as clock:
            clock.time.return_value = 1234
            progress.publish(self.root, "首次进度", "working")
            progress.publish(self.root, "最新进度", "working")
            self.assertEqual(overview.snapshot(self.root)["progress"]["message"], "最新进度")
            self.assertIsNone(overview.snapshot(self.root, self.past)["progress"])
            clock.time.return_value += 300
            self.assertEqual(progress.latest(self.root)["state"], "previous")
        self.assertEqual(before, records.read(self.root))
        self.assertEqual(len(records.catalog(self.root)), 1)
        with self.assertRaises(ValueError):
            progress.publish(self.root, "  ", "working")
        progress._path(self.root).write_text("invalid", encoding="utf-8")
        self.assertIsNone(overview.snapshot(self.root)["progress"])
