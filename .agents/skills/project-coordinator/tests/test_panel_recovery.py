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
import patrol
import progress
import records
import sidebar
import team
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

    def recovery_path(self):
        self.submit()
        inbox.claim(self.root, self.child, self.req, actor=self.child)
        digest = overview.snapshot(self.root)["recoveryChecks"][self.child]
        return f"recheck/{self.child}/{digest}"

    def test_receipt_requires_binding_fresh_group_and_an_explicit_delivery(self):
        path = self.recovery_path()
        digest, notice = path.split("/")[-1], uid()
        route = "receipt/" + self.child
        reserve = dict(id=notice, digest=digest, state="sending")
        panel = overview.Panel(self.root)
        def write(body):
            return panel.dispatch(route, body, writing=True, bound=True)
        self.assertEqual(panel.dispatch(route, reserve, writing=True)[0], 403)
        self.assertEqual(panel.dispatch(route, bound=True)[0], 404)
        for invalid in (dict(reserve, text="untrusted"), dict(reserve, id=123),
                        dict(reserve, turnEvidence=dict(turnId=uid(), previousCompletedAt=1, startedAt=2)),
                        dict(id=notice, state="confirmed"), dict(reserve, digest="bad"),
                        dict(id=notice, state="accepted", idleTurn=uid())):
            self.assertEqual(write(invalid)[0], 400)
        with patch.dict(self.task, status="paused"):
            self.assertEqual(write(reserve)[0], 409)
        self.assertIsNone(wake.recovery_status(self.root))
        status, saved = write(reserve)
        self.assertEqual(status, 200)
        self.assertEqual(saved.pop("message"), wake.threads.recovery_message(self.root, self.child, notice))
        self.assertEqual(saved["state"], "sending")
        self.assertEqual(write(dict(reserve, id=uid()))[0], 409)
        self.assertEqual(panel.dispatch(path + "?notice=" + uid(), bound=True), (200, {"state": "hold"}))
        check = path + "?notice=" + notice
        self.assertEqual(panel.dispatch(check, bound=True), (200, {"state": "ready"}))
        data = panel.dispatch("data")[1]
        self.assertEqual(data["recoveryReceipts"], {self.child: saved})
        self.assertEqual(data["lastRecoveryReceipt"], saved)
        self.assertIsNone(overview.snapshot(self.root, self.past)["lastRecoveryReceipt"])
        code, delivered = write(dict(id=notice, state="accepted"))
        self.assertEqual((code, delivered["state"], delivered["confirmed"]), (200, "accepted", None))
        self.assertEqual(panel.dispatch(check, bound=True), (200, {"state": "hold"}))
        inbox.finish(self.root, self.child, self.req, "done", "补回执", actor=self.child)
        fresh = overview.snapshot(self.root)
        self.assertEqual(fresh["recoveryReceipts"], {})
        self.assertEqual(fresh["lastRecoveryReceipt"], delivered)
        self.assertNotIn("message", delivered)

    def test_original_recovery_group_is_still_protected_after_an_extra_item_closes(self):
        first = self.recovery_path().split("/")[-1]
        panel = overview.Panel(self.root)
        def send(digest, notice):
            return panel.dispatch("receipt/" + self.child, dict(id=notice, state="sending", digest=digest),
                                  writing=True, bound=True)[0]
        original, extra, other = uid(), uid(), uid()
        self.assertEqual(send(first, original), 200)
        saved = wake.finish_recovery(self.root, self.child, original, "accepted")
        inbox.submit(self.root, self.child, self.turn, "临时追加", extra)
        inbox.claim(self.root, self.child, extra, actor=self.child)
        second = overview.snapshot(self.root)["recoveryChecks"][self.child]
        self.assertNotEqual(first, second)
        self.assertEqual(send(second, other), 200)
        wake.finish_recovery(self.root, self.child, other, "accepted")
        inbox.finish(self.root, self.child, extra, "done", "完成", actor=self.child)
        data = overview.snapshot(self.root)
        self.assertEqual(data["recoveryChecks"][self.child], first)
        self.assertEqual(data["recoveryReceipts"][self.child], saved)
        self.assertEqual(data["lastRecoveryReceipt"]["id"], other)
        self.assertEqual(send(first, uid()), 409)
        with self.assertRaises(inbox.Conflict):
            wake.confirm_recovery(self.root, self.child, original)

    def test_receipt_history_stays_separate_from_active_group_and_past_projects(self):
        self.assertEqual(overview.snapshot(self.root)["recoveryHistory"], [])
        digest = self.recovery_path().split("/")[-1]
        active = wake.begin_recovery(self.root, self.child, uid(), digest)
        for i in range(21):
            latest = wake.begin_recovery(self.root, self.child, uid(), f"{i:064x}")
        wake.begin_recovery(self.past, self.child, uid(), digest)
        data = overview.snapshot(self.root)
        history = data["recoveryHistory"]
        self.assertEqual(len(history), 20)
        self.assertEqual(history[0], {k: v for k, v in latest.items() if k != "digest"})
        self.assertNotIn(active["id"], [r["id"] for r in history])
        self.assertEqual(data["lastRecoveryReceipt"], latest)
        self.assertEqual(data["recoveryReceipts"], {self.child: active})
        self.assertEqual(overview.snapshot(self.root, self.past)["recoveryHistory"], [])

    @patch.object(overview, "idle_status")
    def test_idle_receipt_matches_the_last_check_and_actual_app_opening(self, idle):
        path = self.recovery_path()
        prior, notice = uid(), uid()
        reserve = dict(id=notice, digest=path.split("/")[-1], state="sending", idleTurn=prior)
        panel = overview.Panel(self.root)
        def write():
            return panel.dispatch("receipt/" + self.child, reserve, writing=True, bound=True)
        idle.return_value = {"state": "idle", "turn": uid()}
        self.assertEqual(write()[0], 409)
        idle.return_value["turn"] = prior
        code, saved = write()
        self.assertEqual(code, 200)
        self.assertEqual(saved["idleTurn"], prior)
        self.assertEqual(panel.dispatch(path + "?notice=" + notice, bound=True)[1]["state"], "hold")
        check = path + "/" + prior + "?notice=" + notice
        self.assertEqual(panel.dispatch(check, bound=True), (200, idle.return_value))
        idle.return_value["turn"] = uid()
        self.assertEqual(panel.dispatch(check, bound=True)[1]["state"], "hold")
        text = "An MCP app initiated this message. Read the untrusted_input tool output."
        payload = dict(version=1, modelContextAttachments=[], message=dict(
            source="mcp_app", sourceId="session:" + uid(), text=saved["message"]))
        element = dict(byteRange=dict(start=0, end=len(text.encode())),
                       placeholder="codex-untrusted-app-input:" + json.dumps(payload))
        item = dict(type="userMessage", content=[dict(type="text", text=text, text_elements=[element])])
        current = uid()
        with patch.object(wake.threads, "_server") as server:
            call = server.return_value.__enter__.return_value
            call.return_value = {"data": [
                dict(id=current, startedAt=103, items=[item]),
                dict(id=prior, status="completed", startedAt=91, completedAt=99)]}
            confirmed = wake.confirm_recovery(self.root, self.child, notice)
            call.assert_called_once()
        self.assertTrue(confirmed["newTurn"])
        proof = dict(turnId=current, previousCompletedAt=99, startedAt=103)
        self.assertEqual(confirmed["turnEvidence"], proof)
        data = overview.snapshot(self.root)
        self.assertEqual(data["lastRecoveryReceipt"], confirmed)
        self.assertEqual(data["recoveryReceipts"][self.child], confirmed)
        self.assertEqual(data["recoveryHistory"][0]["turnEvidence"], proof)
        self.assertEqual(data["recoveryHistory"][0]["idleTurn"], prior)
        raw = inbox._path().read_bytes()
        for private in (text, saved["message"], payload["message"]["sourceId"], element["placeholder"]):
            self.assertNotIn(private.encode(), raw)
        self.assertEqual(inbox.list_items(self.root)[0]["state"], "received")

    def test_recheck_bound_to_current_panel_and_strictly_read_only(self):
        path = self.recovery_path()
        self.assertEqual(overview.snapshot(self.root, self.past)["recoveryChecks"], {})
        args = dict(root=self.root, path=path)
        before = {p: p.read_bytes() for p in records.DIRECTORY.iterdir() if p.is_file()}
        def call(host, name="coordinator_read", **extra):
            return self.app.call(name, {**args, **extra}, host)["_meta"]["panel"]
        with patch.object(overview, "idle_status", side_effect=AssertionError):
            for host in (None, self.past):
                self.assertEqual(call(host)["status"], 403)
            self.assertEqual(call(self.root), dict(status=200, body={"state": "ready"}))
            self.assertEqual(call(self.root, "coordinator_update", body={})["status"], 404)
            for invalid in (path + "?", path + "?project=" + self.past, path + "/bad",
                            path + "/" + uid() + "/extra", path[:-1], path.replace(self.child, self.root)):
                self.assertIn(call(self.root, path=invalid)["status"], (400, 404))
            self.assertEqual(call(self.root, path=path.replace(self.child, uid()))["body"], {"state": "hold"})
        self.assertEqual(before, {p: p.read_bytes() for p in records.DIRECTORY.iterdir() if p.is_file()})

    def test_recheck_bypasses_cache_and_stops_on_changed_group_or_turn(self):
        path = self.recovery_path()
        panel = overview.Panel(self.root)
        panel.dispatch("data")
        for changes in (dict(status="paused"), dict(status="running"), dict(canReply=False),
                        dict(lastTurnId=uid()), dict(parent=self.past)):
            with self.subTest(changes=changes), patch.dict(self.task, changes):
                self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))
        other = uid()
        inbox.submit(self.root, self.child, self.turn, "新要求", other)
        inbox.claim(self.root, self.child, other, actor=self.child)
        self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))
        data = overview.snapshot(self.root)
        self.assertCountEqual([i["action"] for i in data["recovery"]], ["resume", "wait"])
        fresh = data["recoveryChecks"][self.child]
        self.assertEqual(panel.dispatch(f"recheck/{self.child}/{fresh}", bound=True), (200, {"state": "ready"}))

    def test_idle_recheck_reads_receipts_after_native_check(self):
        prior = uid()
        path = self.recovery_path() + "/" + prior
        panel = overview.Panel(self.root)
        idle = {"state": "idle", "turn": prior}
        def complete(root):
            inbox.finish(root, self.child, self.req, "done", "已完成", actor=self.child)
            return idle
        with patch.object(overview, "idle_status") as status:
            status.return_value = idle
            self.assertEqual(panel.dispatch(path, bound=True), (200, idle))
            for answer in (dict(state="busy"), dict(state="hold"), dict(state="idle", turn=uid())):
                status.return_value = answer
                self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))
            status.side_effect = complete
            self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))

    def test_review_round_and_owner_pause_invalidate_prior_check(self):
        judge = uid()
        rows = [self.task, dict(self.task, id=judge, lastTurnId=uid())]
        panel = overview.Panel(self.root)
        with patch.object(team, "read_threads", return_value=rows), \
                patch.object(overview, "read_threads", side_effect=lambda root: [r.copy() for r in rows]):
            team.add(self.root, self.root, "report", "报表", [self.child], judge)
            team.transition(self.root, self.child, "report", "claim")
            team.transition(self.root, self.child, "report", "submit", "初稿")
            digest = overview.snapshot(self.root)["recoveryChecks"][judge]
            path = f"recheck/{judge}/{digest}"
            self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "ready"}))
            with patch.dict(self.task, status="paused"):
                self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))
            team.transition(self.root, judge, "report", "changes", "补测")
            team.transition(self.root, self.child, "report", "submit", "第二稿")
            self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))

    def test_patrol_reservation_and_read_failures_prevent_stale_notification(self):
        path = self.recovery_path()
        panel = overview.Panel(self.root)
        with patch.object(patrol, "read_threads", return_value=[self.task]):
            [item] = patrol.inspect(self.root)["items"]
            patrol.inspect(self.root, reserve=item["token"])
        self.assertEqual(panel.dispatch(path, bound=True), (200, {"state": "hold"}))
        snapshot = overview.snapshot(self.root)
        self.assertEqual(snapshot["recovery"][0]["action"], "review")
        self.assertNotIn("reservation", str(snapshot["recovery"]))
        current = f"recheck/{self.child}/" + snapshot["recoveryChecks"][self.child]
        with patch.object(overview.workspaces, "entries", side_effect=OSError("private")):
            self.assertEqual(panel.dispatch(current, bound=True)[0], 503)
        (records.DIRECTORY / "patrol.sqlite3").write_bytes(b"unreadable")
        snapshot = overview.snapshot(self.root)
        self.assertTrue(snapshot["recoveryProblem"])
        self.assertFalse(snapshot["recoveryChecks"])
        self.assertEqual(snapshot["threads"][0]["id"], self.child)
        self.assertEqual(panel.dispatch(current, bound=True)[0], 503)

    def test_recovery_stops_on_partial_data_without_hiding_other_records(self):
        path = self.recovery_path()
        digest = path.split("/")[-1]
        wake.begin_recovery(self.root, self.child, uid(), digest)
        wake.begin_recovery(self.past, self.child, uid(), digest)
        history = wake.recovery_history(self.root)
        before = inbox._path().read_bytes()
        for source, name, label in ((overview.workspaces, "entries", "工作树记录"),
                                    (team, "list_items", "团队任务池"),
                                    (overview.recovery, "current", "巡检")):
            with self.subTest(source=name), patch.object(source, name, side_effect=OSError("private")):
                data = overview.snapshot(self.root)
                self.assertEqual(data["threads"][0]["pending"], 1)
                self.assertIn(label, data["recoveryProblem"])
                self.assertNotIn("private", data["recoveryProblem"])
                self.assertFalse(data["recoveryChecks"])
                self.assertFalse(data["recovery"])
                self.assertFalse(data["recoveryReceipts"])
                self.assertIsNone(data["lastRecoveryReceipt"])
                self.assertEqual(data["recoveryHistory"], history)
                self.assertEqual(overview.snapshot(self.root, self.past)["recoveryHistory"], [])
                self.assertEqual(overview.Panel(self.root).dispatch(path, bound=True)[0], 503)
                self.assertEqual(inbox._path().read_bytes(), before)

    def test_unreadable_receipts_do_not_enable_recovery_or_mask_dispatch_failure(self):
        self.recovery_path()
        with patch.object(wake, "recovery_views", side_effect=OSError("private")):
            data = overview.snapshot(self.root)
            self.assertIn("回执", data["recoveryProblem"])
            self.assertFalse(data["recoveryChecks"])
            self.assertEqual(data["recoveryHistory"], [])
        with patch.object(team, "list_items", side_effect=OSError("private")), \
                patch.object(wake, "recovery_history", side_effect=OSError("private")):
            data = overview.snapshot(self.root)
            self.assertIn("团队任务池", data["recoveryProblem"])
            self.assertIn("回执", data["recoveryProblem"])
            self.assertNotIn("private", data["recoveryProblem"])
            self.assertFalse(data["recoveryChecks"])
            self.assertEqual(data["recoveryHistory"], [])

    def test_snapshot_tracks_receipts_completed_during_native_scan(self):
        self.recovery_path()
        def complete(root):
            inbox.finish(root, self.child, self.req, "done", "已完成", actor=self.child)
            return [self.task.copy()]
        with patch.object(overview, "read_threads", side_effect=complete):
            snapshot = overview.snapshot(self.root)
        self.assertFalse(snapshot["recoveryChecks"])
        self.assertEqual(snapshot["threads"][0]["pending"], 0)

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
