"""Offline tests for thread discovery and the read-only reply history."""

from io import BytesIO
import json
from pathlib import Path
from queue import Queue
import sys
import threading
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import threads
import overview
import sidebar


def child(name="child", parent="root", **fields):
    return {
        "id": name, "createdAt": 100, "updatedAt": 200, "cwd": str(threads.PROJECT),
        "source": {"subAgent": {"thread_spawn": {"parent_thread_id": parent}}},
        "parentThreadId": parent, **fields,
    }


def reply(text, **fields):
    return {"type": "agentMessage", "phase": "final_answer", "text": text, **fields}


def turn(n, **fields):
    return {"id": str(n), "startedAt": 100 + n,
            "items": [reply(str(n), id=f"msg-{n}")], **fields}


class SidebarTransportTests(unittest.TestCase):
    def setUp(self):
        self.root = str(uuid4())

    def call(self, identifier, path, *, host=None, body=None):
        args = dict(root=self.root, path=path)
        if body is not None:
            args["body"] = body
        params = dict(name="coordinator_read" if body is None else "coordinator_update",
                      arguments=args, _meta={"threadId": host or self.root})
        return json.dumps(dict(jsonrpc="2.0", id=identifier, method="tools/call", params=params)).encode()

    def run_server(self, source):
        self.received = received = Queue()

        class Sink(BytesIO):
            def write(self, line):
                received.put(json.loads(line))
                return super().write(line)

        sink = Sink()
        previous = set(threading.enumerate())
        sidebar.serve(source, sink)
        self.assertFalse(set(threading.enumerate()) - previous)
        replies = [json.loads(line) for line in sink.getvalue().splitlines()]
        by_id = {reply["id"]: reply for reply in replies}
        self.assertEqual(len(by_id), len(replies))
        return by_id

    def test_independent_reads_bypass_slow_panel_lock(self):
        for path in ("data", "thread/" + str(uuid4())):
            with self.subTest(path=path):
                started, release = threading.Event(), threading.Event()
                idle, finish = threading.Event(), threading.Event()

                def scan(*args, **kwargs):
                    started.set()
                    if not release.wait(5):
                        raise TimeoutError
                    return {"threads": [], "messages": []}

                def status(root):
                    idle.set()
                    if not finish.wait(5):
                        raise TimeoutError
                    return {"state": "busy"}

                def requests():
                    try:
                        yield self.call("slow", path)
                        self.assertTrue(started.wait(2))
                        yield self.call("idle", "idle")
                        self.assertTrue(idle.wait(2))
                        yield self.call("changes", "changes")
                        yield self.call("wrong", "changes", host=str(uuid4()))
                        yield b'{"jsonrpc":"2.0","id":"ping","method":"ping"}'
                        fast = {self.received.get(timeout=2)["id"] for _ in range(3)}
                        self.assertEqual(fast, {"ping", "changes", "wrong"})
                        finish.set()
                        self.assertEqual(self.received.get(timeout=2)["id"], "idle")
                        yield self.call("check", "idle/" + "/".join(str(uuid4()) for _ in range(3)))
                        self.assertEqual(self.received.get(timeout=2)["id"], "check")
                    finally:
                        finish.set()
                        release.set()

                with patch.object(overview, "snapshot", scan), patch.object(overview, "read_conversation", scan), \
                        patch.object(overview, "idle_status", status), patch.object(overview, "change_token", return_value="ok"):
                    replies = self.run_server(requests())
                self.assertEqual(replies.pop("ping")["result"], {})
                panel = {k: v["result"]["_meta"]["panel"] for k, v in replies.items()}
                self.assertEqual(panel["changes"]["body"], {"root": self.root, "changeToken": "ok"})
                self.assertEqual(panel["wrong"]["status"], 403)
                self.assertEqual(panel["slow"]["status"], 200)
                for key in ("idle", "check"):
                    self.assertEqual(panel[key]["body"], {"state": "busy"})

    def test_read_burst_preserves_write_order_and_cleanup(self):
        started, release = threading.Event(), threading.Event()
        actions = []

        def read(*args):
            started.set()
            if not release.wait(5):
                raise TimeoutError
            return 200, {}

        def write(panel, kind, tid, payload):
            actions.append(payload["n"])
            return 200, payload

        def requests():
            try:
                yield self.call(0, "data")
                self.assertTrue(started.wait(2))
                for n in range(1, 21):
                    yield self.call(n, "data")
                for n in (21, 22):
                    yield self.call(n, "record", body={"n": n})
                yield b'{"jsonrpc":"2.0","id":23,"method":"ping"}'
                while self.received.get(timeout=2)["id"] != 23:
                    pass
                self.assertEqual(actions, [])
            finally:
                release.set()

        def cleanup(panel, closing=False):
            if closing:
                actions.append("closed")

        with patch.object(overview.Panel, "read", read), patch.object(overview.Panel, "write", write), \
                patch.object(overview.Panel, "cleanup", cleanup):
            replies = self.run_server(requests())
        self.assertEqual(actions, [21, 22, "closed"])
        self.assertEqual(set(replies), set(range(24)))
        self.assertEqual(replies[20]["error"]["code"], -32000)
        for n in (21, 22):
            self.assertEqual(replies[n]["result"]["_meta"]["panel"]["body"], {"n": n})

    def test_malformed_notifications_and_errors(self):
        with patch.object(overview.Panel, "dispatch", side_effect=RuntimeError):
            replies = self.run_server([
                b"bad json", b'{"jsonrpc":"2.0","method":"notifications/initialized"}',
                b'{"jsonrpc":"2.0","id":1,"method":"ping","params":[]}',
                b'{"jsonrpc":"2.0","id":2,"method":"unknown"}',
                self.call(3, "idle"), self.call(4, None),
                b'{"jsonrpc":"2.0","id":5,"method":"ping"}',
            ])
        self.assertEqual(replies.pop(5)["result"], {})
        self.assertEqual({k: v["error"]["code"] for k, v in replies.items()},
                         {None: -32602, 1: -32602, 2: -32601, 3: -32603, 4: -32602})


class IdleTests(unittest.TestCase):
    def setUp(self):
        service = patch.object(threads, "_server")
        self.call = service.start().return_value.__enter__.return_value
        self.addCleanup(service.stop)

    def test_idle_requires_definite_normal_completion(self):
        for state, end, expected in [
            ("completed", 115, "idle"), ("completed", None, "hold"),
            ("failed", 115, "hold"), ("interrupted", 115, "hold"),
            ("interrupted", None, "busy"), ("inProgress", None, "busy"),
        ]:
            self.call.return_value = {"data": [turn(1, status=state, completedAt=end)]}
            result = threads.idle_status("root")
            self.assertEqual(result["state"], expected)
            self.assertEqual(result.get("turn"), "1" if expected == "idle" else None)
        self.call.return_value = {"data": []}
        self.assertEqual(threads.idle_status("root"), {"state": "hold"})

    def test_proof_requires_adjacent_turn_and_first_user_message(self):
        msg = dict(type="userMessage", content=[dict(type="text", text="项目总管唤醒测试（主对话 root，测试编号 abc）。")])
        old = turn(1, status="completed", completedAt=101)
        current = turn(2, items=[msg])
        self.call.return_value = {"data": [current, old]}
        self.assertTrue(threads.probe_started_turn("root", "1", "abc"))
        self.assertFalse(threads.probe_started_turn("root", "2", "abc"))
        self.assertFalse(threads.probe_started_turn("root", "1", "other"))
        current["items"].insert(0, dict(type="userMessage", content=[]))
        self.assertFalse(threads.probe_started_turn("root", "1", "abc"))

    def test_busy_native_shape_and_ambiguous_end_times(self):
        # A separate app-server returns no threadId and an unfinished interrupted
        # turn for this running desktop coordinator.
        busy = turn(2, status="interrupted", completedAt=None, itemsView="summary")
        self.call.return_value = {"data": [busy]}
        self.assertEqual(threads.idle_status("root"), {"state": "busy"})
        for change in (dict(threadId="elsewhere"), dict(completedAt=True),
                       dict(completedAt=100), dict(completedAt="103")):
            record = turn(2, status="completed", completedAt=103)
            record.update(change)
            self.call.return_value = {"data": [record]}
            self.assertEqual(threads.idle_status("root"), {"state": "hold"})

    def test_only_the_opening_message_after_completion_can_prove_idle_startup(self):
        marker = dict(type="text", text="项目总管唤醒测试（主对话 root，测试编号 abc）。")
        msg = dict(type="userMessage", content=[marker])
        old = turn(1, status="completed", completedAt=102)
        current = turn(2, status="interrupted", completedAt=None, items=[msg])
        self.call.return_value = {"data": [current, old]}
        self.assertTrue(threads.probe_started_turn("root", "1", "abc"))
        for before, after in (
            (dict(completedAt=True), {}),
            (dict(status="interrupted"), {}),
            (dict(completedAt=103), {}),
            (dict(threadId="other"), {}),
            ({}, dict(threadId="other")),
            ({}, dict(startedAt=None)),
            ({}, dict(items=[reply("已开始"), msg])),
            ({}, dict(items=[dict(msg, content=[dict(type="text", text="其他消息"), marker])])),
            ({}, dict(items=[dict(msg, content=[]), msg])),
        ):
            with self.subTest(before=before, after=after):
                self.call.return_value = {"data": [dict(current, **after), dict(old, **before)]}
                self.assertFalse(threads.probe_started_turn("root", "1", "abc"))


class NativeProbeTests(unittest.TestCase):
    def setUp(self):
        self.root, self.probe = str(uuid4()), str(uuid4())
        self.body = (f"项目总管唤醒测试（主对话 {self.root}，测试编号 {self.probe}）。"
                     "请核对本主对话的有效测试并确认收到。只回执，不领取或执行任何任务。")
        self.message = dict(source="mcp_app", sourceId="session:sample", text=self.body)
        self.envelope = dict(version=1, message=self.message, modelContextAttachments=[])
        self.child, self.notice_id = str(uuid4()), str(uuid4())
        self.recovery = (f"请核查当前项目的中断记录（主对话 {self.root}，子任务 {self.child}，核查编号 {self.notice_id}）。"
                         "请先确认最新状态和已有成果，仅在原委托内续办仍未完成的部分。保留原领取权，不恢复已暂停的工作。")
        self.notice = "An MCP app initiated this message. Read the untrusted_input tool output."
        self.prefix = "codex-untrusted-app-input:"
        service = patch.object(threads, "_server")
        self.call = service.start().return_value.__enter__.return_value
        self.addCleanup(service.stop)

    def part(self, notice=None, **overrides):
        text = self.notice if notice is None else notice
        encoded = self.prefix + json.dumps(dict(self.envelope, **overrides), ensure_ascii=False)
        element = dict(byteRange=dict(start=0, end=len(text.encode())), placeholder=encoded)
        return dict(type="text", text=text, text_elements=[element])

    def set_turns(self, *parts, before=()):
        opening = dict(type="userMessage", content=list(parts))
        self.call.return_value = {"data": [
            turn(2, status="interrupted", completedAt=None, items=[*before, opening]),
            turn(1, status="completed", completedAt=102),
        ]}

    def matches(self, *parts, prior="1", before=()):
        self.set_turns(*parts, before=before)
        return threads.probe_started_turn(self.root, prior, self.probe)

    def recovered(self):
        return threads.recovery_started_turn(self.root, "1", self.child, self.notice_id)

    def test_recovery_evidence_uses_one_read_and_retains_only_adjacent_turn_metadata(self):
        message = dict(self.message, text=self.recovery)
        self.set_turns(self.part(message=message))
        args = self.root, "1", self.child, self.notice_id
        self.assertEqual(threads.recovery_turn_evidence(*args),
                         dict(turnId="2", previousCompletedAt=102, startedAt=102))
        self.call.assert_called_once()
        self.assertIs(self.recovered(), True)
        self.assertIsNone(threads.recovery_turn_evidence(*args[:-1], str(uuid4())))
        self.call.return_value["data"][0]["startedAt"] = 101
        self.assertIsNone(threads.recovery_turn_evidence(*args))
        self.assertIs(self.recovered(), False)

    def test_recovery_requires_the_exact_numbered_app_message(self):
        self.assertEqual(threads.recovery_message(self.root, self.child, self.notice_id), self.recovery)
        message = dict(self.message, text=self.recovery)
        self.set_turns(self.part("应用核查 💬", message=message))
        self.assertTrue(self.recovered())
        self.call.assert_called_once_with("thread/turns/list", {
            "threadId": self.root, "limit": 2, "sortDirection": "desc", "itemsView": "full",
        })
        self.assertFalse(threads.probe_started_turn(self.root, "1", self.probe))
        for wrong in (self.body, self.recovery + " ", "引用 " + self.recovery,
                      self.recovery.replace(self.root, str(uuid4())),
                      self.recovery.replace(self.child, str(uuid4())),
                      self.recovery.replace(self.notice_id, str(uuid4())),
                      self.recovery.replace("，核查编号 " + self.notice_id, "")):
            with self.subTest(wrong=wrong):
                self.set_turns(self.part(message=dict(message, text=wrong)))
                self.assertFalse(self.recovered())

    def test_recovery_rejects_plaintext_attachments_and_late_messages(self):
        message = dict(self.message, text=self.recovery)
        part = self.part(message=message)
        plain = dict(type="text", text=self.recovery)
        for wrong in (plain, dict(plain, text_elements=[]), dict(part, text="引用 " + part["text"]),
                      self.part(message=message, modelContextAttachments=[{}]),
                      self.part(message=dict(message, source="user")),
                      self.part(message=dict(message, sourceId="other:sample"))):
            self.set_turns(wrong)
            self.assertFalse(self.recovered())
        self.set_turns(part, dict(type="image", url="attachment"))
        self.assertFalse(self.recovered())
        self.set_turns(part, before=[dict(type="userMessage", content=[plain])])
        self.assertFalse(self.recovered())

    def test_recovery_needs_an_adjacent_completed_turn_and_propagates_read_errors(self):
        self.set_turns(self.part(message=dict(self.message, text=self.recovery)))
        current, old = self.call.return_value["data"]
        for rows in ([], [current], [current, dict(old, id="0")],
                     [current, dict(old, completedAt=103)], [current, dict(old, status="failed")],
                     [dict(current, threadId="other"), old], [dict(current, id="1"), old]):
            self.call.return_value = {"data": rows}
            self.assertFalse(self.recovered())
        self.call.return_value = {"data": [current, dict(old, id=None)]}
        self.assertFalse(threads.recovery_started_turn(self.root, None, self.child, self.notice_id))
        self.call.side_effect = OSError("no connection")
        with self.assertRaises(OSError):
            self.recovered()

    def test_native_shape_localized_notice_and_plaintext(self):
        self.assertEqual(self.part()["text_elements"][0]["byteRange"], dict(start=0, end=72))
        self.assertTrue(self.matches(self.part()))
        self.assertTrue(self.matches(self.part("应用发出的消息 💬")))
        self.assertTrue(self.matches(dict(type="text", text=self.body, text_elements=[])))
        self.assertFalse(self.matches(dict(type="text", text=self.body + "附加消息")))
        self.assertFalse(self.matches(dict(type="text", text=self.body, textElements=[{}])))
        self.assertFalse(self.matches(self.part(), prior="0"))
        self.assertFalse(self.matches(self.part(), before=[dict(type="userMessage", content=[])]))
        self.assertFalse(self.matches(dict(type="text", text="引用"), self.part()))
        self.assertFalse(self.matches(self.part(), dict(type="image", url="attachment")))
        self.assertFalse(self.matches(dict(self.part(), attachments=[self.body])))

    def test_only_one_element_covering_the_full_utf8_text(self):
        part = self.part("应用消息")
        element = part["text_elements"][0]
        for span in (None, {}, dict(start=1, end=12), dict(start=0, end=4),
                     dict(start=False, end=12), dict(start=0, end=12.0), dict(start=0, end=13)):
            with self.subTest(span=span):
                self.assertFalse(self.matches(dict(part, text_elements=[dict(element, byteRange=span)])))
        for elements in ([], None, {}, [None], [element, element]):
            self.assertFalse(self.matches(dict(part, text_elements=elements)))
        self.assertFalse(self.matches(dict(part, text="引用 " + part["text"])))
        self.assertFalse(self.matches(dict(type="text", text=element["placeholder"])))

    def test_rejects_untrusted_source_attachments_or_different_body(self):
        for version in (True, 1.0, 2, "1", None):
            self.assertFalse(self.matches(self.part(version=version)))
        for values in (dict(message=None), dict(modelContextAttachments=[self.message]),
                       dict(modelContextAttachments=None), dict(quote=self.message)):
            self.assertFalse(self.matches(self.part(**values)))
        for fields in (dict(source="user"), dict(sourceId="session:"), dict(sourceId="session: "),
                       dict(sourceId="other:app"), dict(sourceId=None),
                       dict(text="引用 " + self.body), dict(text=self.body + "附加消息"),
                       dict(text=self.body.split("。")[0]), dict(text=[self.body]),
                       dict(text=self.body.replace(self.root, str(uuid4()))),
                       dict(text=self.body.replace(self.probe, str(uuid4())))):
            self.assertFalse(self.matches(self.part(message=dict(self.message, **fields))))

    def test_rejects_malformed_or_duplicate_json_and_cannot_fall_back_to_visible_text(self):
        part = self.part()
        element = part["text_elements"][0]
        encoded = json.dumps(self.envelope)
        for value in (None, encoded, "other:" + encoded, self.prefix + "{", self.prefix + "[]",
                      self.prefix + encoded + encoded, self.prefix + '{"version":2,' + encoded[1:],
                      self.prefix + "[" * 2000 + "]" * 2000):
            element["placeholder"] = value
            self.assertFalse(self.matches(part))
        self.assertFalse(self.matches(dict(part, text=self.body)))


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.rows = [child()]
        self.pages = {}
        self.requests = []
        service = patch.object(threads, "_server")
        service.start().return_value.__enter__.return_value = self.call
        self.addCleanup(service.stop)

    def call(self, method, params):
        if method == "thread/list":
            self.assertEqual(params["ancestorThreadId"], "root")
            return {"data": self.rows}
        self.assertEqual(method, "thread/turns/list")
        self.assertEqual(params["threadId"], "child")
        self.assertEqual(params["itemsView"], "full")
        self.assertEqual(params["sortDirection"], "desc")
        self.assertEqual(params["limit"], 20)
        cursor = params.get("cursor")
        self.requests.append(cursor)
        return self.pages[cursor]

    def test_exclusive_and_inclusive_pages_keep_equal_text(self):
        self.pages = {
            None: {"data": [turn(5), turn(4)], "nextCursor": "A/+?="},
            "A/+?=": {"data": [turn(3), turn(2)], "nextCursor": "B"},
            "B": {"data": [turn(2), turn(1, items=[reply("2", id="msg-1")])]},
        }
        first = threads.read_conversation("root", "child")
        self.assertTrue(first["hasEarlier"])
        self.assertRegex(first["nextCursor"], "^[a-zA-Z0-9_-]+$")
        second = threads.read_conversation("root", "child", first["nextCursor"])
        third = threads.read_conversation("root", "child", second["nextCursor"])
        self.assertFalse(third["hasEarlier"])
        self.assertIsNone(third["nextCursor"])
        self.assertEqual(self.requests, [None, "A/+?=", "B"])
        messages = third["messages"] + second["messages"] + first["messages"]
        self.assertEqual([m["id"] for m in messages], [f"msg-{i}" for i in range(1, 6)])
        self.assertEqual([m["text"] for m in messages], ["2", "2", "3", "4", "5"])

    def test_rejects_unrelated_or_malformed_cursor_before_reading_turns(self):
        self.pages[None] = {"data": [turn(3)], "nextCursor": "A"}
        token = threads.read_conversation("root", "child")["nextCursor"]
        for root, thread, cursor in [
            ("other", "child", token), ("root", "sibling", token),
            ("root", "child", token[1:]), ("root", "child", "!!"),
            ("root", "child", "x" * 3073), ("root", "child", ""),
        ]:
            with self.subTest(root=root, thread=thread, cursor=cursor[:10]):
                with self.assertRaises(ValueError):
                    threads.read_conversation(root, thread, cursor)
        self.rows.clear()
        with self.assertRaises(LookupError):
            threads.read_conversation("root", "child", token)
        self.assertEqual(self.requests, [None])

    def test_no_public_messages_on_middle_page_does_not_lose_older_replies(self):
        self.pages[None] = {"data": [turn(4, items=[])], "nextCursor": "A"}
        self.pages["A"] = {"data": [turn(3)], "nextCursor": "A"}
        empty = threads.read_conversation("root", "child")
        self.assertFalse(empty["messages"])
        self.assertTrue(empty["hasEarlier"])
        older = threads.read_conversation("root", "child", empty["nextCursor"])
        self.assertEqual(older["messages"][0]["text"], "3")
        self.assertIsNone(older["nextCursor"])  # Never loop on a stuck cursor.

    def test_excludes_parent_history_and_nonpublic_items(self):
        self.pages[None] = {"data": [
            turn(4, items=[
                reply("progress", phase="commentary", startedAtMs=104000),
                reply("hidden", phase="other"), reply("reasoning", type="reasoning"),
                reply("internal", delivery={}), reply("pending", moderation={}),
                reply("user", type="userMessage"), reply("tool", type="commandExecution"),
                reply("  "), reply("before", startedAtMs=99999), reply("done"),
            ]),
            turn(3, threadId="somebody-else"),
            turn(-1),
        ], "nextCursor": "inherited"}
        page = threads.read_conversation("root", "child")
        self.assertEqual([m["text"] for m in page["messages"]], ["progress", "done"])
        self.assertEqual(page["messages"][0]["time"], 104)
        self.assertFalse(page["hasEarlier"])

    def test_same_second_parent_turn_is_not_replayed(self):
        def uid(ms):
            return str(UUID(int=(ms << 80) | (7 << 76) | (2 << 62)))
        row = child(uid(100500))
        inherited = turn(0, id=uid(100450), items=[reply("inherited", startedAtMs=100625)])
        self.assertEqual(list(threads._public_replies(row, inherited)), [])
        own = turn(0, id=uid(100510), items=[reply("own", startedAtMs=100700)])
        self.assertEqual(next(threads._public_replies(row, own))["text"], "own")


class ThreadTests(unittest.TestCase):
    def test_full_chain_must_reach_root_in_project(self):
        pages = {
            None: {"data": [
                child("grandchild", "parent"), child("orphan", "unknown"),
                child("left", "right"), child("right", "left"),
                child("different", parentThreadId="disagrees"),
                child("external", cwd=str(threads.PROJECT.parent)),
            ], "nextCursor": "page2"},
            "page2": {"data": [child("parent")]},
        }
        rows = threads._descendants(lambda _, p: pages[p["cursor"]], "root")
        self.assertEqual({row["id"] for row, _ in rows}, {"parent", "grandchild"})

    @patch.object(threads.time, "time", return_value=500)
    def test_status_and_reply_eligibility(self, _now):
        for status, ended, updated, expected, eligible in [
            ("completed", 450, 450, "done", True),
            ("completed", None, 450, "done", False),
            ("failed", 450, 450, "blocked", True),
            ("interrupted", 450, 450, "paused", True),
            ("interrupted", None, 450, "running", False),
            ("interrupted", None, 380, "unknown", False),
            ("inProgress", None, 450, "running", False),
        ]:
            with self.subTest(status=status, ended=ended, updated=updated):
                record = turn(2, status=status, completedAt=ended)
                data = threads._summary(lambda *_: {"data": [record]}, child(updatedAt=updated), {})
                self.assertEqual(data["status"], expected)
                self.assertIs(data["canReply"], eligible)


if __name__ == "__main__":
    unittest.main()
