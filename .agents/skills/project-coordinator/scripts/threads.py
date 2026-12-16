"""Read the project coordinator's descendants through Codex's stdio API."""

import base64
from contextlib import contextmanager
import hmac
import json
import os
from pathlib import Path
import shutil
import subprocess
import threading
import time
from uuid import UUID


PROJECT = Path(__file__).resolve().parents[4]
_HISTORY_LIMIT = 20
_CURSOR_KEY = os.urandom(32)


def _descendants(call, root_id):
    rows = {}
    cursor = None
    while True:
        page = call("thread/list", {
            "sourceKinds": ["subAgentThreadSpawn"], "ancestorThreadId": root_id,
            "cwd": str(PROJECT), "limit": 100, "cursor": cursor,
        })
        for row in page["data"]:
            source = row.get("source")
            if not isinstance(source, dict) or Path(row.get("cwd") or "") != PROJECT:
                continue
            info = source.get("subAgent", {}).get("thread_spawn", {})
            parent = info.get("parent_thread_id")
            if not parent or parent != row.get("parentThreadId") or row["id"] == root_id:
                continue
            rows[row["id"]] = (row, info)
        cursor = page.get("nextCursor")
        if not cursor:
            break

    # Check the entire parent chain before requesting any turn data. A child
    # can precede its parent on the next page. Reject orphans and cycles.
    for row, info in rows.values():
        parent = row["parentThreadId"]
        seen = set()
        while parent in rows and parent not in seen:
            seen.add(parent)
            parent = rows[parent][0]["parentThreadId"]
        if parent == root_id:
            yield row, info


def _status(turn, updated):
    status = turn.get("status")
    if status == "interrupted":
        # A second app-server sees unfinished desktop turns as interrupted.
        if turn.get("completedAt") is not None:
            return "paused"
        if turn.get("startedAt") and 0 <= time.time() - updated < 120:
            return "running"
        return "unknown"
    return {"completed": "done", "failed": "blocked", "inProgress": "running"}.get(
        status, "unknown"
    )


def _uuid_ms(value):
    try:
        uid = UUID(str(value))
        return uid.int >> 80 if uid.version == 7 else None
    except ValueError:
        return None


def _reply_cutoff(row, turn):
    """Earliest valid message time in ms, or None for a foreign/inherited turn."""
    # Forks can inherit history. Codex's UUIDv7 gives the exact creation
    # millisecond even if a parent's message and its fork share a second.
    created = row.get("createdAt")
    if (created is None or (turn.get("startedAt") or 0) < created
            or turn.get("threadId", row["id"]) != row["id"]):
        return None
    birth_ms = max(created * 1000, _uuid_ms(row["id"]) or 0)
    turn_id = turn.get("id")
    turn_ms = _uuid_ms(turn_id)
    return None if turn_ms is not None and turn_ms < birth_ms else birth_ms


def _public_replies(row, turn):
    birth_ms = _reply_cutoff(row, turn)
    if birth_ms is None:
        return

    # Never reconstruct a handoff from tool arguments or other context.
    for index, item in enumerate(turn.get("items", [])):
        if item.get("type") != "agentMessage" or item.get("phase") not in (
            "commentary", "final_answer"
        ):
            continue
        if item.get("moderation") is not None or item.get("delivery") is not None:
            continue
        text = item.get("text")
        if not isinstance(text, str) or not text.strip():
            continue
        stamp = item.get("startedAtMs") or item.get("completedAtMs")
        if (stamp or turn["startedAt"] * 1000) < birth_ms:
            continue
        yield {"id": item.get("id") or f"{turn.get('id')}:{index}",
               "role": "agent", "text": text, "time": stamp // 1000 if stamp else None}


def latest_turn(call, thread_id):
    data = call("thread/turns/list", {
        "threadId": thread_id, "limit": 1, "sortDirection": "desc",
    })["data"]
    turn = data[0] if data else {}
    turn_id = turn.get("id") if isinstance(turn.get("id"), str) else ""
    ended = turn.get("completedAt")
    # A stale or interrupted turn without an end timestamp might still be running.
    can_reply = (
        bool(turn_id)
        and turn.get("status") in ("completed", "failed", "interrupted")
        and type(ended) is int and ended > 0
    )
    return turn, can_reply


def _completed_at(turn):
    started, ended = turn.get("startedAt"), turn.get("completedAt")
    if (turn.get("status") == "completed" and type(ended) is int and ended > 0
            and (started is None or type(started) is int and 0 < started <= ended)):
        return ended


def idle_status(root):
    """A separate app-server may see an unfinished desktop turn as interrupted."""
    with _server() as call:
        turn, _ = latest_turn(call, root)
    if turn.get("threadId", root) == root and isinstance(turn.get("id"), str) and turn["id"]:
        if _completed_at(turn):
            return {"state": "idle", "turn": turn["id"]}
        if (turn.get("status") in ("inProgress", "interrupted")
                and turn.get("startedAt") and turn.get("completedAt") is None):
            return {"state": "busy"}
    return {"state": "hold"}


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate field in app message")
    return fields


def _matches_notice(part, body, legacy_text):
    """Match one complete app message. Only legacy probes allow plain text."""
    if (not isinstance(part, dict) or part.get("type") != "text"
            or set(part) - {"type", "text", "text_elements"}):
        return False
    text = part.get("text")
    if not isinstance(text, str) or not text.strip():
        return False
    elements = part.get("text_elements", [])
    if elements == []:
        return text in legacy_text

    # The visible text is a host notice. Only one replacement spanning the
    # entire notice is a standalone message. Never search quoted fragments.
    if not isinstance(elements, list) or len(elements) != 1 or not isinstance(elements[0], dict):
        return False
    element = elements[0]
    span = element.get("byteRange")
    value = element.get("placeholder")
    prefix = "codex-untrusted-app-input:"
    if (set(element) != {"byteRange", "placeholder"} or not isinstance(span, dict)
            or type(span.get("start")) is not int or type(span.get("end")) is not int
            or not isinstance(value, str) or not value.startswith(prefix)):
        return False
    try:
        if span != {"start": 0, "end": len(text.encode("utf-8"))}:
            return False
        payload = json.loads(value[len(prefix):], object_pairs_hook=_unique_fields)
    except (ValueError, RecursionError):
        return False
    if (not isinstance(payload, dict) or set(payload) != {"version", "message", "modelContextAttachments"}
            or type(payload["version"]) is not int or payload["version"] != 1
            or payload["modelContextAttachments"] != []):
        return False
    message = payload["message"]
    if not isinstance(message, dict) or set(message) != {"source", "sourceId", "text"}:
        return False
    source_id = message["sourceId"]
    return (message["source"] == "mcp_app" and isinstance(source_id, str)
            and source_id.startswith("session:") and len(source_id) > len("session:")
            and source_id.isprintable() and not any(c.isspace() for c in source_id)
            and message["text"] == body)


def _notice_turn_evidence(root, prior, body, *, legacy_text=()):
    """Return only the matched turn ID and timestamps from the same native read."""
    with _server() as call:
        turns = call("thread/turns/list", {
            "threadId": root, "limit": 2, "sortDirection": "desc", "itemsView": "full",
        })["data"]
    if not isinstance(turns, list) or len(turns) != 2 or not all(isinstance(t, dict) for t in turns):
        return None
    current, previous = turns
    ended = _completed_at(previous)
    started = current.get("startedAt")
    if (previous.get("id") != prior or not ended or type(started) is not int or started < ended
            or not isinstance(current.get("id"), str) or not current["id"]
            or current["id"] == prior or any(t.get("threadId", root) != root for t in turns)):
        return None
    # A user can steer an already running turn. Only its opening message and
    # opening text block can establish that this notice initiated the turn.
    items = current.get("items")
    if (not isinstance(items, list) or not items or not isinstance(items[0], dict)
            or items[0].get("type") != "userMessage"):
        return None
    parts = items[0].get("content")
    if not isinstance(parts, list) or len(parts) != 1 or not _matches_notice(parts[0], body, legacy_text):
        return None
    return {"turnId": current["id"], "previousCompletedAt": ended, "startedAt": started}


def probe_started_turn(root, prior, probe_id):
    marker = f"项目总管唤醒测试（主对话 {root}，测试编号 {probe_id}）"
    body = marker + "。请核对本主对话的有效测试并确认收到。只回执，不领取或执行任何任务。"
    return _notice_turn_evidence(root, prior, body, legacy_text=(marker, marker + "。", body)) is not None


def recovery_message(root, child, notice_id):
    return (f"请核查当前项目的中断记录（主对话 {root}，子任务 {child}，核查编号 {notice_id}）。"
            "请先确认最新状态和已有成果，仅在原委托内续办仍未完成的部分。保留原领取权，不恢复已暂停的工作。")


def recovery_turn_evidence(root, prior, child, notice_id):
    if not isinstance(prior, str) or not prior.strip():
        return None
    return _notice_turn_evidence(root, prior, recovery_message(root, child, notice_id))


def recovery_started_turn(root, prior, child, notice_id):
    return recovery_turn_evidence(root, prior, child, notice_id) is not None


def _summary(call, row, info):
    turn, can_reply = latest_turn(call, row["id"])
    texts = [message["text"].strip() for message in _public_replies(row, turn)]
    path = info.get("agent_path") or ""
    return {
        "id": row["id"], "parent": row["parentThreadId"], "path": path,
        "title": row.get("name") or path.rsplit("/", 1)[-1] or "子任务",
        "status": _status(turn, row["updatedAt"]), "updated": row["updatedAt"],
        "lastTurnId": turn.get("id"), "canReply": can_reply,
        "messages": [t if len(t) <= 1800 else t[:1799] + "…" for t in texts[-5:]],
    }


def read_threads(root_id: str) -> list[dict]:
    """Return only public agent messages. Never resume or mutate any thread."""
    with _server() as call:
        return [_summary(call, row, info) for row, info in _descendants(call, root_id)]


def _page_token(root, thread, cursor, anchor):
    # Treat the app-server's cursor as opaque. Bind it to its original child
    # and this panel process, without storing a growing list of page handles.
    data = json.dumps([root, thread, cursor, anchor], separators=(",", ":")).encode()
    signature = hmac.digest(_CURSOR_KEY, data, "sha256")
    return base64.urlsafe_b64encode(signature + data).decode().rstrip("=")


def _page_position(root, thread, token):
    if token is None:
        return None, None
    if not isinstance(token, str) or not 0 < len(token) <= 3072:
        raise ValueError("无效的历史记录位置")
    raw = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
    signature, data = raw[:32], raw[32:]
    if not hmac.compare_digest(signature, hmac.digest(_CURSOR_KEY, data, "sha256")):
        raise ValueError("历史记录位置已失效")
    source, child, cursor, anchor = json.loads(data)
    if (source, child) != (root, thread):
        raise ValueError("历史记录不属于当前子任务")
    return cursor, anchor


def read_conversation(root_id: str, thread_id: str, cursor=None) -> dict:
    """Return one chronological page. Pass nextCursor to read the preceding page."""
    position, anchor = _page_position(root_id, thread_id, cursor)
    with _server() as call:
        row = next((r for r, _ in _descendants(call, root_id) if r["id"] == thread_id), None)
        if row is None:
            raise LookupError("未找到本主对话下的子任务")
        page = call("thread/turns/list", {
            "threadId": row["id"], "limit": _HISTORY_LIMIT, "sortDirection": "desc",
            "itemsView": "full", "cursor": position,
        })
        # Current Codex cursors are exclusive. Ignore a repeated boundary turn
        # too, without merging distinct replies that happen to have equal text.
        turns = [t for t in page["data"] if anchor is None or t.get("id") != anchor]
        messages = [
            reply for turn in reversed(turns) for reply in _public_replies(row, turn)
        ]
        after = page.get("nextCursor")
        token = None
        if after and after != position and turns and _reply_cutoff(row, turns[-1]) is not None:
            token = _page_token(root_id, thread_id, after, turns[-1].get("id"))
        return {"id": row["id"], "messages": messages, "hasEarlier": bool(token),
                "nextCursor": token}


@contextmanager
def _server():
    # Prefer the native binary on Windows so a timeout terminates the server
    # itself, without leaving the npm launcher's child process behind.
    cli = shutil.which("codex.exe" if os.name == "nt" else "codex")
    if not cli:
        raise FileNotFoundError("找不到 Codex 客户端")
    with subprocess.Popen(
        [cli, "app-server", "--stdio"], cwd=PROJECT, stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    ) as process:
        request_id = 0

        def call(method, params):
            nonlocal request_id
            request_id += 1
            request = {"method": method, "params": params}
            if method != "initialized":
                request["id"] = request_id
            process.stdin.write(json.dumps(request).encode() + b"\n")
            process.stdin.flush()
            if "id" not in request:
                return
            for line in process.stdout:
                reply = json.loads(line)
                if reply.get("id") == request_id and "method" not in reply:
                    if "error" in reply:
                        raise RuntimeError(f"Codex 无法读取任务记录 ({method})")
                    return reply["result"]
            raise RuntimeError("Codex 读取超时或连接已断开")

        deadline = threading.Timer(8, process.kill)
        deadline.start()
        try:
            call("initialize", {
                "clientInfo": {"name": "project_coordinator", "version": "1.0.0"},
                "capabilities": {"experimentalApi": True},
            })
            call("initialized", {})
            yield call
        finally:
            try:
                process.stdin.close()
                process.wait(timeout=1)
            except (BrokenPipeError, subprocess.TimeoutExpired):
                process.kill()
            finally:
                deadline.cancel()
