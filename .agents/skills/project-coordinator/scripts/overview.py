"""Local project panel with isolated, temporary Codex Q&A."""

import argparse
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import parse_qs
from uuid import UUID

import inbox
import progress
import records
import recovery
import team
import wake
import workspaces
from chat import Chat, ChatError, validate
from threads import PROJECT, idle_status, read_conversation, read_threads, recovery_message

PAGE = Path(__file__).resolve().parents[1] / "assets" / "overview.html"
_READ_ERRORS = (OSError, ValueError, KeyError, TypeError, RecursionError, sqlite3.Error)


def _change_token(root, version, note):
    data = json.dumps([root, version, note], sort_keys=True).encode()
    return sha256(data).hexdigest()


def change_token(root):
    """Check local dispatch signals without scanning Codex sessions or other projects."""
    return _change_token(root, records.read(root)[1], progress.latest(root))


def _recovery_checks(root, threads, followups):
    """Identify the exact group the user saw. A digest never grants claim rights."""
    groups = {}
    for item in followups:
        groups.setdefault(item["threadId"], []).append(item)
    checks = {}
    for row in threads:
        child = row["id"]
        group = groups.get(child)
        if (not group or row.get("status") not in ("done", "blocked")
                or row.get("canReply") is not True or not row.get("lastTurnId")
                or any(i["turnId"] != row["lastTurnId"] or i["action"] == "hold" for i in group)
                or not any(i["action"] in ("resume", "review") for i in group)):
            continue
        stamp = json.dumps([root, row["status"], group], sort_keys=True)
        checks[child] = sha256(stamp.encode()).hexdigest()
    return checks


def _recheck(root, path, notice=None):
    """Bypass the panel cache. Re-read local records after the slow native reads."""
    parts = path.split("/")
    if len(parts) not in (2, 3):
        raise LookupError
    child, digest = parts[:2]
    inbox._scope(root, child)
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ValueError
    turn = inbox._identifier(parts[2]) if len(parts) == 3 else None
    threads = read_threads(root)
    if turn and idle_status(root) != {"state": "idle", "turn": turn}:
        return {"state": "hold"}
    # Optional display views can suppress a storage error. A notification must
    # instead stop if we cannot establish who owns the unfinished work.
    board = team.list_items(root, root)
    git = {r["child"]: r for r in workspaces.entries(root) if r["child"]}
    requests = inbox.list_items(root, include_claimant=True)
    followups = recovery.current(root, threads, requests, board, git)
    if _recovery_checks(root, threads, followups).get(child) != digest:
        return {"state": "hold"}
    if notice is not None:
        current = wake.recovery_status(root, child)
        if (not current or current["id"] != notice or current["state"] != "sending"
                or current["digest"] != digest or current.get("idleTurn") != turn):
            return {"state": "hold"}
    return {"state": "idle", "turn": turn} if turn else {"state": "ready"}


def snapshot(root, selected=None, *, include_catalog=False):
    selected = selected or root
    historical = selected != root
    context, version = records.read(selected)
    if historical and not version:
        raise LookupError
    # Bind the token to the inputs of this snapshot. A dispatch during the native
    # scan must remain visible to the next lightweight check.
    status_note = None if historical else progress.latest(root)
    notes = context.get("threads", {})
    offline = False
    try:
        threads = read_threads(selected)
    except Exception:
        if not historical:
            raise
        threads, offline = [], True
    # Keep the readable parts of a project visible, but never interpret a
    # missing source as evidence that it is safe to resume a task.
    unavailable = []
    try:
        git = workspaces.checked_views(selected)
    except _READ_ERRORS:
        git = {}
        unavailable.append("工作树记录")
    try:
        board = team.list_items(selected, selected)
    except _READ_ERRORS:
        board = []
        unavailable.append("团队任务池")
    pending = {}
    requests = [] if historical else inbox.list_items(root, include_claimant=True)
    for request in requests:
        if request["state"] in ("queued", "received", "blocked"):
            tid = request["threadId"]
            pending[tid] = pending.get(tid, 0) + 1
    # Compute before applying per-turn display labels (e.g. accepted).
    followups, checks, problem = [], {}, ""
    receipts, last_receipt, receipt_history = {}, None, []
    if not historical and unavailable:
        problem = "无法读取" + "、".join(unavailable) + "，暂时无法核对待恢复任务。"
    elif not historical:
        try:
            followups = recovery.current(root, threads, requests, board, git)
            checks = _recovery_checks(root, threads, followups)
        except _READ_ERRORS:
            problem = "无法核对待恢复任务，请在主对话中检查巡检记录。"
    if not historical:
        try:
            if problem:
                # A dispatch failure cannot authorize a new check. Previously
                # recorded notices are still readable without a group digest.
                receipt_history = wake.recovery_history(root)
            else:
                receipts, last_receipt, receipt_history = wake.recovery_views(root, checks, include_history=True)
        except _READ_ERRORS:
            checks = {}
            problem += "无法读取核查回执，请在主对话中核对。"
    for task in threads:
        task["pending"] = pending.get(task["id"], 0)
        note = notes.get(task["id"], {})
        for key in ("title", "brief", "owner"):
            if note.get(key):
                task[key] = note[key]
        if historical:
            task["canReply"] = False
        # A follow-up invalidates the decision and summary from the previous turn.
        if (note.get("updated") == task["updated"]
                and note.get("turn", task["lastTurnId"]) == task["lastTurnId"]):
            task["summary"] = note.get("summary", "")
            if task["status"] == "done" and note.get("state") in {"review", "waiting", "accepted"}:
                task["status"] = note["state"]
    if historical:
        live = {t["id"] for t in threads}
        for tid, note in notes.items():
            if tid in live or not isinstance(note, dict):
                continue
            try:
                if str(UUID(tid)) != tid:
                    continue
            except ValueError:
                continue
            threads.append({"id": tid, "parent": selected, "path": "", "savedOnly": True,
                            "title": note.get("title") or "历史子任务", "status": "unknown",
                            "brief": note.get("brief", ""), "summary": note.get("summary", ""),
                            "updated": note.get("updated", 0), "canReply": False,
                            "lastTurnId": None, "messages": []})
    for task in threads:
        if task["id"] in git:
            task["git"] = git[task["id"]]
    return {"root": selected, "active": root, "historical": historical, "version": version,
            "offline": offline, "projects": records.catalog(root) if include_catalog else [],
            "name": context.get("name", ""),
            "previous": context.get("previous", ""), "suggestions": context.get("suggestions", []),
            "threads": threads, "team": board, "synced": int(time.time()),
            "progress": status_note,
            "changeToken": None if historical else _change_token(root, version, status_note),
            "recovery": followups, "recoveryChecks": checks, "recoveryProblem": problem,
            "recoveryReceipts": receipts, "lastRecoveryReceipt": last_receipt,
            "recoveryHistory": receipt_history,
            "probe": None if historical else wake.probe(root),
            "idleWake": not historical, "probeTrace": not historical,
            "focus": context.get("focus", ""), "notes": context.get("notes", []),
            "files": context.get("files", [])}


class Panel:
    """One coordinator's views, shared by the browser and native MCP adapters."""

    def __init__(self, root):
        self.root = root
        self.lock = threading.RLock()
        self.cache = {}
        self.active_ids = set()
        self.current = {}
        self.chats = {}

    def cleanup(self, closing=False):
        with self.lock:
            for tid, chat in list(self.chats.items()):
                if closing or (not chat.busy and time.monotonic() - chat.last > 1800):
                    self.chats.pop(tid).close()

    def chat_view(self, tid):
        items = inbox.list_items(self.root, tid)
        if any(item["state"] == "queued" for item in items):
            notifications = wake.views(self.root, tid)
            for item in items:
                if item["id"] in notifications:
                    item["notification"] = notifications[item["id"]]
        return {**(self.chats.get(tid) or Chat()).view(), "requests": items}

    def dispatch(self, path, payload=None, *, writing=False, bound=False):
        """Only panel operations are accepted. Neither transport supplies a file path."""
        try:
            route, _, query = path.partition("?")
            kind, _, tid = route.partition("/")
            if kind in ("probe", "wake", "idle", "recheck", "receipt") and not bound:
                return 403, {"error": "仅支持已绑定主对话的原生侧栏。"}
            if kind == "recheck" and not writing:
                if path == route:
                    return 200, _recheck(self.root, tid)
                if query.startswith("notice="):
                    return 200, _recheck(self.root, tid, inbox._identifier(query[7:]))
                raise LookupError
            if path == "idle" and not writing:
                return 200, idle_status(self.root)
            if kind == "idle" and path == route and not writing:
                parts = tid.split("/")
                if len(parts) != 3:
                    raise LookupError
                child, request_id, attempt = map(inbox._identifier, parts)
                inbox._scope(self.root, child)
                status = idle_status(self.root)
                # A different panel can withdraw or claim during the native read.
                if status["state"] == "idle" and not wake.is_sending(self.root, child, request_id, attempt):
                    return 200, {"state": "hold"}
                return 200, status
            if path == "changes" and not writing:
                return 200, {"root": self.root, "changeToken": change_token(self.root)}
            if kind in ("request", "cancel", "thread", "chat", "wake", "receipt"):
                if str(UUID(tid)) != tid or tid == self.root:
                    raise ValueError
                if kind == "receipt" and (path != route or not writing):
                    raise LookupError
            elif route not in ("record", "data", "probe"):
                return 404, {"error": "未找到面板操作。"}
            with self.lock:
                if writing:
                    if query or not isinstance(payload, dict):
                        raise ValueError
                    return self.write(kind, tid, payload)
                # Python 3.10 treats an empty query as an invalid field in strict mode.
                args = parse_qs(query, strict_parsing=True, max_num_fields=2) if query else {}
                project = args.get("project", [self.root])[0]
                cursor = args.get("cursor", [None])[0]
                return self.read(kind, tid, project, cursor)
        except (inbox.Conflict, records.Conflict, ChatError) as exc:
            return 409, {"error": str(exc)}
        except (ValueError, RecursionError):
            return 400, {"error": "请检查资料、轮次和输入长度。"}
        except LookupError:
            return 404, {"error": "没有找到该项目或子任务。"}
        except Exception:
            return 503, {"error": "无法确认操作结果，请刷新后核对。"}

    def write(self, kind, tid, payload):
        idle_turn = None
        if "idleTurn" in payload and kind in ("probe", "wake", "receipt"):
            payload = payload.copy()
            idle_turn = inbox._identifier(payload.pop("idleTurn"))
            if kind != "probe" and payload.get("state") != "sending":
                raise ValueError
        def check_idle():
            if idle_turn and idle_status(self.root) != {"state": "idle", "turn": idle_turn}:
                raise inbox.Conflict("主对话轮次已变化，请重新核对。")

        if kind == "receipt":
            notice = inbox._identifier(payload.get("id"))
            state = payload.get("state")
            if state == "sending" and set(payload) == {"id", "digest", "state"}:
                digest = payload["digest"]
                if not isinstance(digest, str) or len(digest) != 64:
                    raise ValueError
                path = f"{tid}/{digest}" + (f"/{idle_turn}" if idle_turn else "")
                if _recheck(self.root, path)["state"] == "hold":
                    raise inbox.Conflict("核查对象或轮次已变化，请刷新后核对。")
                result = wake.begin_recovery(self.root, tid, notice, digest, idle_turn)
                result["message"] = recovery_message(self.root, tid, notice)
            elif set(payload) == {"id", "state"}:
                result = wake.finish_recovery(self.root, tid, notice, state)
            else:
                raise ValueError
            self.cache = {}
            return 200, result
        if kind == "probe":
            fields = set(payload)
            if fields == {"id", "wait"} and not idle_turn:
                if payload["wait"] == "start":
                    test = wake.wait_probe(self.root, payload["id"])
                elif payload["wait"] in ("cancelled", "unavailable"):
                    test = wake.end_wait(self.root, payload["id"], payload["wait"])
                else:
                    raise ValueError
            elif fields == {"id", "delivery"} and not idle_turn:
                if payload["delivery"] not in ("accepted", "unknown"):
                    raise ValueError
                test = wake.delivery(self.root, payload["id"], payload["delivery"])
            elif fields == {"id", "state"} and payload["state"] == "cancelled" and not idle_turn:
                test = wake.cancel_probe(self.root, payload["id"])
            else:
                waiting = fields == {"id", "wait"} and payload["wait"] == "ready" and bool(idle_turn)
                if fields != {"id"} and not waiting:
                    raise ValueError
                check_idle()
                test = wake.start_probe(self.root, payload["id"], idle_turn=idle_turn, waiting=waiting)
                self.cache = {}
                return 201, test
            self.cache = {}
            return 200, test
        if kind == "wake":
            if set(payload) != {"requestId", "attempt", "state"}:
                raise ValueError
            key = self.root, tid, payload["requestId"], payload["attempt"]
            if payload["state"] == "sending":
                task = next((t for t in read_threads(self.root) if t["id"] == tid), None)
                if not task:
                    raise LookupError
                item = next((i for i in inbox.list_items(self.root, tid)
                             if i["id"] == payload["requestId"]), None)
                if not item or item["turnId"] != task["lastTurnId"] or task["status"] == "paused":
                    raise inbox.Conflict("原任务已变化或暂停，请先在主对话核查。")
                check_idle()
                return 200, wake.begin(*key)
            return 200, wake.finish(*key, payload["state"])
        if kind == "record":
            version = records.change(self.root, payload, read_threads)
            self.cache = {}
            return 200, {"version": version}
        if kind == "cancel":
            inbox.cancel(self.root, tid, payload.get("requestId"))
            self.cache = {}
            return 200, self.chat_view(tid)
        if kind not in ("request", "chat"):
            return 405, {"error": "该操作只支持读取。"}
        turn, text, request_id = validate(payload)
        task = next((t for t in read_threads(self.root) if t["id"] == tid), None)
        if not task:
            raise LookupError
        if task["lastTurnId"] != turn:
            return 409, {"error": "原任务状态已变化。请刷新后重试。"}
        self.active_ids.add(tid)
        if kind == "request":
            inbox.submit(self.root, tid, turn, text, request_id)
            self.cache = {}
        else:
            chat = self.chats.setdefault(tid, Chat())
            chat.submit(self.root, tid, turn, text, request_id)
        return 202, self.chat_view(tid)

    def read(self, kind, tid, project, cursor):
        if project != self.root and (kind == "chat" or not records.read(project)[1]):
            raise LookupError
        if kind == "chat":
            if tid not in self.active_ids:
                raise LookupError
            return 200, self.chat_view(tid)
        if kind == "thread":
            key = (project, tid, cursor)
            if self.current.get("key") != key or time.monotonic()-self.current["at"] >= 3:
                conversation = read_conversation(project, tid, cursor)
                self.current = {"key": key, "at": time.monotonic(), "result": conversation}
            return 200, self.current["result"]
        if kind != "data":
            return 405, {"error": "该操作需要提交数据。"}
        if (self.cache.get("root") != project or time.time()-self.cache.get("synced", 0) >= 3
                or (project == self.root and self.cache.get("changeToken") != change_token(self.root))):
            self.cache = snapshot(self.root, project, include_catalog=True)
            if project == self.root:
                self.active_ids = {t["id"] for t in self.cache["threads"]}
        return 200, self.cache


def serve(root, state):
    route = "/" + secrets.token_urlsafe(24) + "/"
    panel = Panel(root)
    last_request = time.monotonic()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def json_response(self, status, data):
            self.respond(json.dumps(data, ensure_ascii=False).encode("utf-8"), "application/json", status)

        def request_path(self):
            if self.headers.get("Host") == host and self.path.startswith(route):
                return self.path[len(route):]

        def do_POST(self):
            nonlocal last_request
            path = self.request_path()
            if not path:
                return self.send_error(404)
            if (self.headers.get("Origin") != "http://" + host
                    or self.headers.get_content_type() != "application/json"
                    or self.headers.get("Sec-Fetch-Site", "same-origin") != "same-origin"):
                return self.json_response(403, {"error": "请通过当前项目概览发送。"})
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 0 < size <= (1048576 if path == "record" else 65536):
                    raise ValueError
                payload = json.loads(self.rfile.read(size))
            except (ValueError, RecursionError):
                return self.json_response(400, {"error": "请检查资料格式和长度。"})
            last_request = time.monotonic()
            self.json_response(*panel.dispatch(path, payload, writing=True))

        def do_GET(self):
            nonlocal last_request
            path = self.request_path()
            if path is None:
                return self.send_error(404)
            last_request = time.monotonic()
            if not path:
                return self.respond(PAGE.read_bytes(), "text/html")
            if path == "ping":
                return self.json_response(200, {})
            self.json_response(*panel.dispatch(path))

        def respond(self, body, content_type, status=200):
            self.send_response(status)
            self.send_header("Content-Type", content_type+"; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy",
                             "default-src 'none'; connect-src 'self'; style-src 'unsafe-inline'; "
                             "script-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
            self.end_headers()
            self.wfile.write(body)

    class Server(ThreadingHTTPServer):
        def handle_error(self, request, address):
            pass  # Browser closed while refreshing.

    with Server(("127.0.0.1", 0), Handler) as server:
        server.timeout = 2
        host = f"127.0.0.1:{server.server_port}"
        record = json.dumps([server.server_port, route])
        state.write_text(record, encoding="ascii")
        try:
            while time.monotonic()-last_request < 1800:
                server.handle_request()
                panel.cleanup()
        finally:
            panel.cleanup(closing=True)
            if state.exists() and state.read_text(encoding="ascii") == record:
                state.unlink()


def running_url(state):
    try:
        port, route = json.loads(state.read_text(encoding="ascii"))
        conn = HTTPConnection("127.0.0.1", int(port), timeout=1)
        try:
            conn.request("GET", route+"ping")
            if conn.getresponse().status == 200:
                return f"http://127.0.0.1:{port}{route}"
        finally:
            conn.close()
    except (OSError, ValueError, TypeError):
        pass


def launch(state):
    url = running_url(state)
    if url:
        return url
    child = subprocess.Popen(
        [sys.executable, "-B", str(Path(__file__).resolve()), "--serve"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        cwd=PROJECT, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        start_new_session=os.name != "nt",
    )
    for _ in range(50):
        time.sleep(.1)
        url = running_url(state)
        if url:
            return url
        if child.poll() is not None:
            break
    raise RuntimeError("无法启动本机概览")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--list", action="store_true", help="列出当前主对话的子任务，不启动面板")
    parser.add_argument("--projects", action="store_true", help="列出本工作区的其他主对话记录")
    parser.add_argument("--project", type=UUID, help="与 --list 配合只读查看指定历史记录")
    parser.add_argument("--thread", type=UUID, help="在右侧直接打开指定子对话")
    parser.add_argument("--register", type=UUID, help="登记当前主对话的新子任务，不启动面板")
    parser.add_argument("--title", help="新任务的简短中文名称")
    parser.add_argument("--brief", help="新任务的简述")
    parser.add_argument("--handover", type=UUID, help="预览从指定历史主对话接续的资料")
    parser.add_argument("--include", action="append", choices=(*records.CONTEXT_FIELDS, "none"),
                        help="仅带入选定的历史资料组，可重复。默认全部，none 仅保留来源和选定结论")
    parser.add_argument("--conclusion", type=UUID, action="append", default=[],
                        help="随资料带入指定历史子任务保存的验收结论，可重复")
    parser.add_argument("--confirm", metavar="TOKEN", help="确认与该预览编号相符的接续操作")
    args = parser.parse_args(argv)
    try:
        root = str(UUID(os.environ["CODEX_THREAD_ID"]))
    except (ValueError, KeyError):
        parser.error("请在项目总管主对话中运行。")
    if args.register:
        if (args.projects or args.list or args.project or args.serve or args.thread or args.handover
                or args.include or args.conclusion or args.confirm is not None or not args.title):
            parser.error("--register 需配合 --title 使用，只可附加 --brief。")
        try:
            result = records.register(root, str(args.register), args.title, args.brief or "", read_threads)
        except records.Conflict as exc:
            parser.error(str(exc))
        except LookupError:
            parser.error("当前主对话的原生子任务清单中没有该编号，请核对后重试。")
        except (OSError, RecursionError, ValueError, sqlite3.Error, RuntimeError):
            parser.error("登记失败，请检查原生任务、资料格式、名称（1 至 64 字）和简述（至多 300 字）。")
        print(json.dumps(result, ensure_ascii=False))
        return
    if args.title is not None or args.brief is not None:
        parser.error("--title 和 --brief 仅用于 --register。")
    if args.handover:
        if args.projects or args.list or args.project or args.serve or args.thread:
            parser.error("--handover 不能与查看或启动面板的选项混用。")
        if args.include and "none" in args.include and len(set(args.include)) > 1:
            parser.error("--include none 不能与其他资料组混用。")
        try:
            result = records.handover(root, str(args.handover), map(str, args.conclusion), args.confirm,
                                      include=args.include)
        except records.Conflict as exc:
            parser.error(str(exc))
        except (OSError, RecursionError, ValueError, sqlite3.Error):
            parser.error("无法接续。请核对项目来源、验收结论和资料格式，避免循环引用或超出长度限制。")
        print(json.dumps(result, ensure_ascii=False))
        return
    if args.include or args.conclusion or args.confirm is not None:
        parser.error("--include、--conclusion 和 --confirm 仅用于 --handover。")
    if args.projects:
        print(json.dumps(records.catalog(root), ensure_ascii=False))
        sys.exit()
    if args.project and not args.list:
        parser.error("--project 仅用于 --list")
    if args.list:
        try:
            data = snapshot(root, str(args.project) if args.project else root)
        except LookupError:
            parser.error("没有这条项目记录")
        for task in data["threads"]:
            del task["messages"]
        data.pop("projects")
        print(json.dumps(data, ensure_ascii=False))
        sys.exit()
    version = max(p.stat().st_mtime_ns for p in [Path(__file__), Path(records.__file__), Path(inbox.__file__),
                  Path(wake.__file__), Path(recovery.__file__), Path(progress.__file__),
                  Path(team.__file__), Path(workspaces.__file__), Path(__file__).with_name("patrol.py"),
                  Path(__file__).with_name("chat.py"), Path(__file__).with_name("threads.py")])
    state = Path(tempfile.gettempdir()) / f"codex-overview-{root}-{version}.json"
    if args.serve:
        serve(root, state)
    elif args.thread:
        if str(args.thread) not in {task["id"] for task in read_threads(root)}:
            parser.error("该子对话不在当前项目的主对话下")
        print(launch(state) + "#thread/" + str(args.thread))
    else:
        print(launch(state))


if __name__ == "__main__":
    main()
