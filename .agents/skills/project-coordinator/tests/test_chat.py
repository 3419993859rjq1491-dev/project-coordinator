"""Exercise the panel state machine without starting a Codex process."""

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import chat


class ChatTests(unittest.TestCase):
    def setUp(self):
        self.chat = chat.Chat()
        self.queue = []
        self.forks = []
        for name, effect in (("Thread", self.thread), ("Timer", None), ("Fork", self.fork)):
            replacement = patch.object(chat, name, side_effect=effect)
            replacement.start()
            self.addCleanup(replacement.stop)

    def thread(self, *, target, args, daemon):
        # Drive completion explicitly, with a chance to inspect in-flight state.
        return Mock(start=lambda: self.queue.append(lambda: target(*args)))

    def fork(self):
        fork = Mock(id=None, mode="live")
        fork.open.side_effect = lambda *_: setattr(fork, "id", "temporary")
        fork.ask.side_effect = lambda text, request_id, update: update("答：" + text)
        self.forks.append(fork)
        return fork

    def submit(self, key, turn="original"):
        self.chat.submit("root", "source", turn, key, key)

    def finish(self):
        self.queue.pop(0)()
        return self.chat.view()

    def test_duplicates_and_busy(self):
        self.assertIsNone(self.chat.view()["mode"])
        self.submit("first")
        self.submit("first")
        with self.assertRaises(chat.ChatError):
            self.submit("second")
        self.assertTrue(self.chat.view()["busy"])
        self.assertEqual(len(self.queue), 1)
        view = self.finish()
        self.assertEqual(view["mode"], "live")
        self.submit("first")
        self.assertEqual(self.queue, [])
        self.assertEqual(self.chat.view(), view)
        self.submit("second")
        self.assertEqual(len(self.finish()["messages"]), 4)
        self.forks[0].open.assert_called_once_with("root", "source", "original")
        self.forks[0].check_turn.assert_called_once_with("source", "original")

    def test_new_source_turn_discards_previous_branch(self):
        self.submit("first")
        self.finish()
        self.submit("second", turn="updated")
        self.forks[0].close.assert_called_once()
        view = self.finish()
        self.assertEqual(view["turnId"], "updated")
        self.assertEqual([m["text"] for m in view["messages"]], ["second", "答：second"])
        self.forks[1].open.assert_called_once_with("root", "source", "updated")

    def test_failure_keeps_transcript_but_separates_new_context(self):
        self.submit("first")
        self.finish()

        def interrupted(text, request_id, update):
            update("未完成")
            raise chat.ChatError("连接已断开")

        self.forks[0].ask.side_effect = interrupted
        self.submit("second")
        failed = self.finish()
        self.assertFalse(failed["busy"])
        self.assertEqual(failed["error"], "连接已断开")
        self.assertEqual(failed["messages"][-2]["text"], "未完成")
        self.assertEqual(failed["messages"][-1]["role"], "notice")
        self.forks[0].close.assert_called_once()

        self.submit("retry")
        recovered = self.finish()
        self.assertFalse(recovered["error"])
        self.assertEqual(recovered["messages"][:-2], failed["messages"])
        self.forks[1].open.assert_called_once_with("root", "source", "original")
        self.assertEqual(self.forks[1].ask.call_count, 1)
        self.chat.close()
        self.chat.close()
        self.forks[1].close.assert_called_once()

    def test_connection_loss_before_answer(self):
        self.submit("first")
        self.finish()
        self.forks[0].check_turn.side_effect = BrokenPipeError("internal error")
        self.submit("second")
        view = self.finish()
        self.assertFalse(view["busy"])
        self.assertNotIn("internal error", view["error"])
        self.assertEqual(self.forks[0].ask.call_count, 1)
        self.assertIsNone(self.chat.fork)


class ForkTests(unittest.TestCase):
    def test_disconnected_pipe_still_closes_output(self):
        process = Mock()
        process.poll.return_value = 1
        process.stdin.close.side_effect = BrokenPipeError
        with patch.object(chat.shutil, "which", return_value="codex"), \
                patch.object(chat.subprocess, "Popen", return_value=process):
            chat.Fork().close()
        process.kill.assert_not_called()
        process.wait.assert_called_once()
        process.stdout.close.assert_called_once()


class SessionTests(unittest.TestCase):
    """Stub only the transport. Exercise mode selection, context and routing."""

    def setUp(self):
        with patch.object(chat.shutil, "which", return_value="codex"), \
                patch.object(chat.subprocess, "Popen"):
            self.session = chat.Fork()
        self.calls = []
        self.session.call = self.call
        self.session.events = self.events
        self.row = {
            "id": "worker", "modelProvider": "openai", "createdAt": 1, "cwd": str(chat.PROJECT),
            "parentThreadId": "root", "source": {"subAgent": {"thread_spawn": {"parent_thread_id": "root"}}},
        }
        self.turn = {"id": "t", "status": "interrupted", "startedAt": 2, "items": [
            {"type": "userMessage", "text": "private"},
            {"type": "commandExecution", "text": "private"},
            {"type": "agentMessage", "phase": "commentary", "delivery": {}, "text": "private"},
            {"type": "agentMessage", "phase": "commentary", "text": "progress"},
        ]}
        self.response = {
            "thread": {"id": "temporary", "ephemeral": True, "status": {"type": "idle"}},
            "sandbox": {"type": "readOnly"}, "modelProvider": "openai", "cwd": str(chat.PROJECT),
        }
        self.note = {"brief": "task", "turn": "t"}
        data = {"threads": {"worker": self.note, "other": {"brief": "private"}}, "notes": ["private"]}
        read = patch.object(chat.records, "read", return_value=(data, ""))
        self.read = read.start()
        self.addCleanup(read.stop)

    def call(self, method, params):
        self.calls.append((method, params))
        if method == "turn/start":
            self.assertEqual(params["threadId"], "temporary")
        if method == "thread/turns/list":
            self.assertEqual(params["itemsView"], "full")
            self.assertEqual(params["limit"], 1)
        return {
            "initialize": {}, "config/read": {"config": {"mcp_servers": {"server": {}}}},
            "thread/list": {"data": [self.row]}, "thread/turns/list": {"data": [self.turn]},
            "thread/fork": self.response, "thread/start": self.response, "turn/start": {"turn": {"id": "answer"}},
        }[method]

    def events(self):
        yield {"method": "item/completed", "params": {
            "threadId": "temporary", "turnId": "answer",
            "item": {"type": "agentMessage", "id": "r", "phase": "final_answer", "text": "ok"},
        }}
        yield {"method": "turn/completed", "params": {
            "threadId": "temporary", "turn": {"status": "completed", "id": "answer"},
        }}

    def test_live_refreshes_context_even_after_completion(self):
        self.session.open("root", "worker", "t")
        self.assertEqual(self.session.mode, "live")
        method, options = self.calls[-1]
        self.assertEqual(method, "thread/start")
        self.assertNotIn("threadId", options)
        self.assertTrue(options["ephemeral"])
        self.assertEqual(options["sandbox"], "read-only")
        self.assertEqual(options["config"]["web_search"], "disabled")
        self.assertFalse(any(options["config"]["features"].values()))
        self.assertFalse(options["config"]["mcp_servers"]["server"]["enabled"])

        self.session.ask("first", "1", Mock())
        first = json.loads(self.calls[-1][1]["input"][0]["text"])
        self.assertEqual(first, {"任务简述": "task", "当前轮状态": "尚未确认结束",
                                 "本轮最近公开回复": ["progress"], "用户问题": "first"})
        self.note["brief"] = "new"
        self.turn.update(status="completed", completedAt=5)
        self.turn["items"].append({"type": "agentMessage", "phase": "final_answer", "text": "result"})
        self.session.check_turn("worker", "t")
        self.session.ask("second", "2", Mock())
        second = json.loads(self.calls[-1][1]["input"][0]["text"])
        self.assertEqual(second, {"任务简述": "new", "当前轮状态": "已完成",
                                  "本轮最近公开回复": ["progress", "result"], "用户问题": "second"})
        self.assertEqual(self.session.mode, "live")
        starts = [m for m, _ in self.calls if m in ("thread/start", "thread/fork")]
        self.assertEqual(starts, ["thread/start"])

    def test_only_selected_git_snapshot_is_sent_and_refreshed(self):
        git = dict(branch="codex/test", base="a" * 40, status="dirty", changed=2,
                   ahead=1, behind=0, checked=1700000000, repo="private", path="private")
        with patch.object(chat.workspaces, "views", return_value={"worker": git, "other": {"branch": "private"}}):
            self.session.open("root", "worker", "t")
            self.session.ask("哪个分支", "1", Mock())
            text = self.calls[-1][1]["input"][0]["text"]
            self.assertNotIn("private", text)
            self.assertEqual(json.loads(text)["Git 快照"]["branch"], "codex/test")
            git.update(status="ready", changed=0)
            self.session.check_turn("worker", "t")
            self.session.ask("改动呢", "2", Mock())
            self.assertEqual(json.loads(self.calls[-1][1]["input"][0]["text"])["Git 快照"]["changed"], 0)
            self.turn.update(status="completed", completedAt=5)
            self.session.mode = None
            self.session.open("root", "worker", "t")
            self.assertEqual(self.session.mode, "fork")
            self.session.ask("基线", "3", Mock())
            self.assertEqual(json.loads(self.calls[-1][1]["input"][0]["text"])["Git 快照"]["base"], "a" * 40)

    def test_missing_progress_and_outdated_brief(self):
        self.turn.update(status="inProgress", items=[])
        self.note["turn"] = "old"
        self.session.open("root", "worker", "t")
        self.assertEqual(self.session.progress["任务简述"], "")
        self.assertEqual(self.session.progress["本轮最近公开回复"], [])
        self.read.side_effect = OSError()
        self.session.check_turn("worker", "t")
        self.assertEqual(self.session.progress["任务简述"], "")

    def test_completed_fork_remains_pinned_and_rejects_later_turn(self):
        self.turn.update(status="completed", completedAt=5)
        self.session.open("root", "worker", "t")
        method, options = self.calls[-1]
        self.assertEqual(self.session.mode, "fork")
        self.assertEqual(method, "thread/fork")
        self.assertEqual(options["threadId"], "worker")
        self.assertEqual(options["lastTurnId"], "t")
        self.session.ask("normal", "1", Mock())
        self.assertEqual(self.calls[-1][1]["input"][0]["text"], "normal")
        self.turn["id"] = "new"
        with self.assertRaises(chat.ChatError):
            self.session.check_turn("worker", "t")

    def test_rejects_unrelated_worker_provider_or_unsafe_session(self):
        self.row["modelProvider"] = "other"
        with self.assertRaises(chat.ChatError):
            self.session.open("root", "worker", "t")
        self.row["modelProvider"] = "openai"
        with self.assertRaises(chat.ChatError):
            self.session.open("root", "not-worker", "t")
        self.assertFalse(any(m == "thread/start" for m, _ in self.calls))
        self.response["thread"]["id"] = "worker"
        with self.assertRaises(chat.ChatError):
            self.session.open("root", "worker", "t")
        self.assertIsNone(self.session.id)


if __name__ == "__main__":
    unittest.main()
