"""Thread-scoped MCP App for the Codex desktop side panel. No web listener."""

import json
import os
import sys
import threading
from uuid import UUID

import overview
import records

URI = "ui://project-coordinator/panel-v1.html"
BRIDGE = overview.PAGE.with_name("bridge.js")
MIME = "text/html;profile=mcp-app"
INFO = {"name": "project-coordinator", "title": "项目总管", "version": "1.0.0"}
RESOURCE = {"uri": URI, "name": "项目总管", "mimeType": MIME}
CAPS = {"tools": {}, "resources": {}}


def tool(name, title, description, *, entry=False, write=False):
    props = {} if entry else {"path": {"type": "string"}, "root": {"type": "string"}}
    required = [] if entry else ["path"]
    if write:
        props["body"] = {"type": "object"}
        required.append("body")
    meta = ({"ui": {"resourceUri": URI}, "openai/ui": {"entrypoints": [{"type": "thread"}]}}
            if entry else {"ui": {"visibility": ["app"]}})
    return {"name": name, "title": title, "description": description, "_meta": meta,
            "inputSchema": {"type": "object", "properties": props, "required": required,
                            "additionalProperties": False},
            "annotations": {"readOnlyHint": not write, "destructiveHint": False,
                            "openWorldHint": write, "idempotentHint": not write}}


TOOLS = [
    tool("coordinator_panel", "项目总管", "打开本工作区的任务概览、项目资料及右栏追问。", entry=True),
    tool("coordinator_read", "读取面板", "只读同步面板中的任务、公开回复和回执。"),
    tool("coordinator_update", "提交面板操作", "按用户操作提交追问、要求、撤回、验收或项目资料。", write=True),
]


def component():
    html = overview.PAGE.read_text(encoding="utf-8")
    bridge = BRIDGE.read_text(encoding="utf-8")
    if "<!-- coordinator-bridge -->" not in html:
        raise ValueError("没有面板通信入口")
    return html.replace("<!-- coordinator-bridge -->", "<script>\n"+bridge+"\n</script>", 1)


def thread_id(value):
    if not isinstance(value, str):
        return None
    try:
        return value if str(UUID(value)) == value else None
    except ValueError:
        return None


class Sidebar:
    def __init__(self):
        # MCP hosts may start stdio servers without a thread environment. Do
        # not infer an active project from modification times or opaque session IDs.
        self.root = thread_id(os.environ.get("CODEX_THREAD_ID"))
        self.panels = {}
        self.lock = threading.Lock()

    def cleanup(self, closing=False):
        with self.lock:
            panels = list(self.panels.values())
        for panel in panels:
            panel.cleanup(closing)

    def call(self, name, args, host):
        # Codex supplies the active thread in MCP request metadata. An
        # iframe's arguments cannot override this host-supplied identity.
        bound = host or self.root
        if name == "coordinator_panel" and not args:
            return {"content": [{"type": "text", "text": "项目总管"}],
                    "_meta": {"root": bound}}
        if name not in ("coordinator_read", "coordinator_update") or not isinstance(args, dict):
            raise ValueError
        path = args.get("path")
        write = name == "coordinator_update"
        if (not isinstance(path, str) or len(path) > 4096
                or ("body" in args) != write or set(args) - {"body", "path", "root"}):
            raise ValueError
        root = args.get("root") or bound
        if not root:
            status, data = 409, {"chooseProject": records.catalog(None)}
        elif bound and root != bound:
            status, data = 403, {"error": "请切回本主对话的项目。"}
        elif not bound and not records.read(root)[1]:
            status, data = 404, {"error": "所选记录不存在，请重新打开项目总管。"}
        else:
            with self.lock:
                if root not in self.panels:
                    self.panels[root] = overview.Panel(root)
                panel = self.panels[root]
            panel.cleanup()
            status, data = panel.dispatch(path, args.get("body"), writing=write, bound=bound == root)
        # Widget-only metadata keeps local records out of the model transcript.
        return {"content": [], "_meta": {"panel": {"status": status, "body": data}}}

    def handle(self, method, params):
        if method == "initialize":
            version = params.get("protocolVersion")
            if version not in ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"):
                version = "2025-11-25"
            return {"protocolVersion": version, "serverInfo": INFO, "capabilities": CAPS}
        if method == "ping":
            return {}
        if method == "tools/list":
            return {"tools": TOOLS}
        if method == "resources/list":
            return {"resources": [RESOURCE]}
        if method == "resources/templates/list":
            return {"resourceTemplates": []}
        if method == "resources/read":
            if params.get("uri") != URI:
                raise ValueError
            # "fullscreen" is the MCP mode for all OpenAI entrypoints. The
            # thread entrypoint above selects the conversation's side panel.
            return {"contents": [{**RESOURCE, "text": component(),
                                  "_meta": {"openai/ui": {"availableDisplayModes": ["fullscreen"]},
                                            "ui": {"prefersBorder": False,
                                                   "csp": {"connectDomains": [], "resourceDomains": []}}}}]}
        if method == "tools/call":
            meta = params.get("_meta") or {}
            host = thread_id(meta.get("threadId")) if isinstance(meta, dict) else None
            return self.call(params.get("name"), params.get("arguments", {}), host)
        raise NotImplementedError


def main():
    sidebar = Sidebar()
    stopped = threading.Event()

    def expire():
        while not stopped.wait(30):
            sidebar.cleanup()

    threading.Thread(target=expire, daemon=True).start()
    try:
        for line in sys.stdin.buffer:
            reply = {"jsonrpc": "2.0", "id": None}
            try:
                req = json.loads(line)
                if not isinstance(req, dict) or req.get("jsonrpc") != "2.0":
                    raise ValueError
                if "id" not in req:
                    continue
                reply["id"] = req["id"]
                params = req.get("params", {})
                if not isinstance(params, dict):
                    raise ValueError
                reply["result"] = sidebar.handle(req.get("method"), params)
            except NotImplementedError:
                reply["error"] = {"code": -32601, "message": "Method not found"}
            except (ValueError, TypeError):
                reply["error"] = {"code": -32602, "message": "Invalid parameters"}
            except Exception:
                reply["error"] = {"code": -32603, "message": "项目总管暂时无法读取数据。"}
            sys.stdout.buffer.write(json.dumps(reply, ensure_ascii=False).encode("utf-8")+b"\n")
            sys.stdout.buffer.flush()
    finally:
        stopped.set()
        sidebar.cleanup(closing=True)


if __name__ == "__main__":
    main()
