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

    def test_change_check_is_local_read_only_and_scoped(self):
        panel = overview.Panel(self.root)
        current = panel.dispatch("data")[1]
        self.assertTrue(current["changeToken"])
        self.assertIsNone(overview.snapshot(self.root, self.past)["changeToken"])
        progress.publish(self.past, "其他主对话", "working")
        before = {p: p.read_bytes() for p in records.DIRECTORY.rglob("*") if p.is_file()}
        with patch.object(overview, "read_threads", side_effect=AssertionError), \
                patch.object(records, "catalog", side_effect=AssertionError):
            expected = dict(root=self.root, changeToken=current["changeToken"])
            self.assertEqual(panel.dispatch("changes"), (200, expected))
            args = dict(root=self.root, path="changes")
            result = self.app.call("coordinator_read", args, self.root)["_meta"]["panel"]
            self.assertEqual(result, dict(status=200, body=expected))
            other = self.app.call("coordinator_read", args, self.past)["_meta"]["panel"]
            self.assertEqual(other["status"], 403)
            for path in ("changes?", "changes?project=" + self.past, "changes/" + self.child):
                self.assertEqual(panel.dispatch(path)[0], 404)
            self.assertEqual(panel.dispatch("changes", {}, writing=True)[0], 404)
        self.assertEqual(before, {p: p.read_bytes() for p in records.DIRECTORY.rglob("*") if p.is_file()})

    @patch("time.time", return_value=1000)
    def test_registration_and_progress_bypass_fresh_cache(self, clock):
        panel = overview.Panel(self.root)
        initial = panel.dispatch("data")[1]
        records.register(self.root, self.child, "右栏同步", "本轮任务", overview.read_threads)
        changed = panel.dispatch("changes")[1]["changeToken"]
        self.assertNotEqual(changed, initial["changeToken"])
        data = panel.dispatch("data")[1]
        self.assertEqual(data["threads"][0]["title"], "右栏同步")
        self.assertEqual(changed, data["changeToken"])
        for message in ("派工", "交付"):
            progress.publish(self.root, message, "working")
            self.assertNotEqual(panel.dispatch("changes")[1]["changeToken"], data["changeToken"])
            data = panel.dispatch("data")[1]
            self.assertEqual(data["progress"]["message"], message)
            self.assertIs(data, panel.dispatch("data")[1])

    def test_dispatch_during_native_scan_is_not_absorbed_by_old_snapshot(self):
        panel = overview.Panel(self.root)
        def slow_scan(root):
            progress.publish(root, "刚刚派出", "working")
            return []
        with patch.object(overview, "read_threads", side_effect=slow_scan):
            old = panel.dispatch("data")[1]
        self.assertIsNone(old["progress"])
        self.assertNotEqual(old["changeToken"], panel.dispatch("changes")[1]["changeToken"])
        new = panel.dispatch("data")[1]
        self.assertEqual(new["threads"][0]["id"], self.child)
        self.assertEqual(new["progress"]["message"], "刚刚派出")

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

    @patch.object(overview, "idle_status")
    def test_final_idle_read_observes_withdrawal_during_native_check(self, status):
        self.submit()
        panel, attempt = overview.Panel(self.root), uid()
        key = self.root, self.child, self.req
        wake.begin(*key, attempt)
        path = f"idle/{self.child}/{self.req}/{attempt}"
        self.assertEqual(panel.dispatch(path)[0], 403)
        self.assertEqual(panel.dispatch(path, {}, bound=True, writing=True)[0], 404)
        self.assertEqual(panel.dispatch(path+"?project="+self.past, bound=True)[0], 404)
        self.assertEqual(panel.dispatch("idle/"+self.child, bound=True)[0], 404)
        status.assert_not_called()
        idle = dict(state="idle", turn=uid())
        status.return_value = idle
        self.assertEqual(panel.dispatch(path, bound=True), (200, idle))
        self.assertEqual(panel.dispatch(path.replace(attempt, uid()), bound=True), (200, {"state":"hold"}))
        def withdraw(root):
            inbox.cancel(*key)
            return idle
        status.side_effect = withdraw
        self.assertEqual(panel.dispatch(path, bound=True), (200, {"state":"hold"}))

    @patch.object(overview, "idle_status")
    def test_trace_is_bound_and_delivery_never_confirms_a_probe(self, idle):
        panel, test, prior = overview.Panel(self.root), uid(), uid()
        def write(**params):
            return panel.dispatch("probe", dict(id=test, **params), bound=True, writing=True)
        self.assertTrue(panel.dispatch("data")[1]["probeTrace"])
        self.assertFalse(overview.snapshot(self.root, self.past)["probeTrace"])
        for invalid in (dict(wait="ready"), dict(wait="bad"), dict(delivery="confirmed"),
                        dict(wait="start", idleTurn=prior), dict(wait="start", text="x")):
            self.assertEqual(write(**invalid)[0], 400)
        for body in (dict(wait="start"), dict(wait="ready", idleTurn=prior), dict(delivery="accepted")):
            self.assertEqual(panel.dispatch("probe", dict(id=test, **body), writing=True)[0], 403)
        self.assertIsNone(wake.probe(self.root))
        self.assertEqual(write(wait="start")[1]["state"], "waiting")
        self.assertEqual(panel.dispatch("data")[1]["probe"]["state"], "waiting")
        self.assertEqual(write(delivery="accepted")[0], 409)
        idle.assert_not_called()
        idle.return_value = {"state": "busy"}
        self.assertEqual(write(wait="ready", idleTurn=prior)[0], 409)
        idle.return_value = {"state": "idle", "turn": prior}
        self.assertEqual(write(wait="ready", idleTurn=prior)[0], 201)
        self.assertEqual(write(wait="cancelled")[0], 409)
        code, result = write(delivery="accepted")
        self.assertEqual((code, result["state"], result["delivery"]), (200, "pending", "accepted"))
        self.assertIsNone(result["confirmed"])
        self.assertEqual(result, panel.dispatch("data")[1]["probe"])
        self.assertEqual(write(state="cancelled")[0], 409)

    def test_cancel_unsent_idle_probe_only_from_bound_panel(self):
        panel, prior, test = overview.Panel(self.root), uid(), uid()
        wake.start_probe(self.root, test, idle_turn=prior)
        self.assertEqual(panel.dispatch("data")[1]["probe"]["state"], "pending")
        body = dict(id=test, state="cancelled")
        self.assertEqual(panel.dispatch("probe", body, writing=True)[0], 403)
        for invalid in (dict(body, state="confirmed"), dict(body, idleTurn=prior),
                        dict(body, extra=True)):
            self.assertEqual(panel.dispatch("probe", invalid, bound=True, writing=True)[0], 400)
        self.assertEqual(panel.dispatch("probe", dict(body, id=uid()), bound=True, writing=True)[0], 409)
        code, saved = panel.dispatch("probe", body, bound=True, writing=True)
        self.assertEqual((code, saved["state"]), (200, "cancelled"))
        self.assertEqual(panel.dispatch("data")[1]["probe"], saved)
        self.assertEqual(panel.dispatch("probe", dict(id=uid()), bound=True, writing=True)[0], 201)
        self.assertEqual(panel.dispatch("probe", body, bound=True, writing=True)[0], 409)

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
