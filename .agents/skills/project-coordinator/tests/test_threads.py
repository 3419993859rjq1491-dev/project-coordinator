"""Offline tests for thread discovery and the read-only reply history."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import threads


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
