"""Local project notes. Each native coordinator owns one independent record."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from uuid import UUID

from threads import PROJECT

DIRECTORY = PROJECT / ".coordinator"
CONTEXT_FIELDS = ("name", "focus", "notes", "suggestions", "files")


class Conflict(Exception):
    pass


def record_path(root):
    if not isinstance(root, str) or str(UUID(root)) != root:
        raise ValueError
    path = DIRECTORY / f"{root}.json"
    if path.is_symlink():
        raise ValueError
    return path


def read(root):
    path = record_path(root)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return {}, ""
    data = json.loads(raw.decode("utf-8-sig"))
    if not isinstance(data, dict) or not isinstance(data.get("threads", {}), dict):
        raise ValueError
    return data, sha256(raw).hexdigest()


def catalog(root):
    projects = []
    for path in DIRECTORY.glob("*.json"):
        if path.stem == root:
            continue
        try:
            data, revision = read(path.stem)
            if revision:
                title = data.get("name") or data.get("focus") or "未命名项目"
                projects.append({"id": path.stem, "name": str(title)[:64],
                                 "modified": int(path.stat().st_mtime)})
        except (ValueError, OSError, RecursionError):
            continue
    return sorted(projects, key=lambda p: p["modified"], reverse=True)


def _text(value, limit):
    if not isinstance(value, str) or len(value) > limit or "\0" in value:
        raise ValueError
    return value.strip()


def _lines(values):
    if not isinstance(values, list) or len(values) > 100:
        raise ValueError
    return [line for v in values if (line := _text(v, 2000))]


def _check_previous(root, previous, source_version=None):
    """Follow just the selected chain, including when restoring an old ancestor."""
    seen = {root}
    current = previous
    while current != "":
        if not isinstance(current, str) or current in seen:
            raise ValueError("项目来源不能循环引用。")
        seen.add(current)
        record, version = read(current)
        if current == previous and source_version is not None and version != source_version:
            raise Conflict("历史资料已更新，请重新预览。")
        if not version:
            raise ValueError("未找到项目来源记录。")
        current = record.get("previous", "")


def _files(items):
    if not isinstance(items, list) or len(items) > 100:
        raise ValueError
    files = []
    for item in items:
        if not isinstance(item, dict) or set(item) != {"name", "path"}:
            raise ValueError
        path = _text(item["path"], 2048)
        if not path:
            raise ValueError
        files.append({"name": _text(item["name"], 256) or Path(path).name, "path": path})
    return files


def update_context(data, fields, root):
    if set(fields) != {*CONTEXT_FIELDS, "previous"}:
        raise ValueError
    previous = fields["previous"]
    if previous != data.get("previous", ""):
        _check_previous(root, previous)
    data.update(name=_text(fields["name"], 100), focus=_text(fields["focus"], 3000),
                notes=_lines(fields["notes"]), suggestions=_lines(fields["suggestions"]),
                files=_files(fields["files"]), previous=previous)


def handover(root, source, conclusions=(), confirm=None, *, include=None):
    """Preview or confirm a merger of local context. Never adopt a historical task."""
    base, version = read(root)
    old, source_version = read(source)
    if not source_version or root == source:
        raise ValueError("请指定其他主对话的已有记录。")
    groups = list(dict.fromkeys(CONTEXT_FIELDS if include is None else include))
    if groups != ["none"] and not set(groups).issubset(CONTEXT_FIELDS):
        raise ValueError("none 不能与其他资料组混用。")
    incoming = {key: old[key] for key in CONTEXT_FIELDS if key in groups and key in old}
    children = list(dict.fromkeys(conclusions))

    def merged(key):
        lines = _lines(base.get(key, []))
        for line in _lines(incoming.get(key, [])):
            if line not in lines:
                lines.append(line)
        return lines

    notes = merged("notes")
    for child in children:
        if not isinstance(child, str) or str(UUID(child)) != child:
            raise ValueError
        task = old.get("threads", {}).get(child)
        if not isinstance(task, dict) or task.get("state") != "accepted" or not task.get("summary"):
            raise ValueError("只能选取指定历史项目中已保存的验收结论。")
        summary = " ".join(_text(task["summary"], 2000).splitlines())
        if not summary:
            raise ValueError("历史验收结论为空。")
        note = f"历史验收摘要（仅旧记录，需复核）主对话 {source}，子任务 {child} · {summary}"
        if note not in notes:
            notes.append(note)
    files = _files(base.get("files", []))
    paths = {item["path"] for item in files}
    for item in _files(incoming.get("files", [])):
        if item["path"] not in paths:
            files.append(item)
            paths.add(item["path"])
    goals = _text(base.get("focus", ""), 3000).splitlines()
    for line in _text(incoming.get("focus", ""), 3000).splitlines():
        if line.strip() and line not in goals:
            goals.append(line)
    fields = {}
    update_context(fields, dict(name=base.get("name") or incoming.get("name", ""),
                               focus="\n".join(goals), previous=source, notes=notes,
                               suggestions=merged("suggestions"), files=files), root)
    # Different selections may produce identical fields if content is already present.
    preview = dict(root=root, version=version, source=source, sourceVersion=source_version,
                   include=groups, conclusions=children, fields=fields)
    token = sha256(json.dumps(preview, sort_keys=True).encode()).hexdigest()
    if confirm is None:
        return dict(preview, token=token, applied=False)
    if confirm != token:
        raise Conflict("资料或所选结论已变化，请重新预览。")
    result = change(root, dict(preview, action="handover"), None)
    return dict(root=root, source=source, applied=True, version=result)


def register(root, child, title, brief, get_threads):
    """Add missing display fields for a verified native task, preserving existing edits."""
    title, brief = _text(title, 64), _text(brief, 300)
    if not title or child == root or str(UUID(child)) != child:
        raise ValueError
    if not any(t["id"] == child for t in get_threads(root)):
        raise LookupError
    data, version = read(root)
    note = data.setdefault("threads", {}).setdefault(child, {})
    if not isinstance(note, dict):
        raise ValueError
    fields = {k: v for k, v in (("title", title), ("brief", brief)) if v and k not in note}
    if fields:
        note.update(fields)
        version = _save(root, data, version)
    return {"root": root, "id": child, "version": version, "changed": bool(fields)}


def change(root, body, get_threads):
    """Recheck participating records immediately before replacing the target."""
    data, version = read(root)
    if not isinstance(body, dict) or body.get("root") != root:
        raise ValueError
    if body.get("version") != version:
        raise Conflict("项目资料已更新，请刷新后再试。")
    source_version = None
    previous = ""
    if body.get("action") in ("context", "handover") and isinstance(body.get("fields"), dict):
        previous = body["fields"].get("previous")
        if body["action"] == "handover":
            source_version = body.get("sourceVersion")
            if not previous or not isinstance(source_version, str) or not source_version:
                raise ValueError
        elif previous == data.get("previous", ""):
            previous = ""
        update_context(data, body["fields"], root)
    elif body.get("action") in ("resolve", "reopen"):
        task = next((t for t in get_threads(root) if t["id"] == body.get("id")), None)
        if (not task or task["status"] != "done" or not task["lastTurnId"]
                or task["lastTurnId"] != body.get("turn") or task["updated"] != body.get("updated")):
            raise Conflict("原任务有变化，请刷新后核对最新回复。")
        note = data.setdefault("threads", {}).setdefault(task["id"], {})
        if note.get("updated") != task["updated"] or note.get("turn", task["lastTurnId"]) != task["lastTurnId"]:
            note.pop("summary", None)
        note.update(updated=task["updated"], turn=task["lastTurnId"],
                    state="accepted" if body["action"] == "resolve" else "review")
    else:
        raise ValueError
    return _save(root, data, version, previous, source_version)


def _save(root, data, version, previous="", source_version=None):
    DIRECTORY.mkdir(exist_ok=True)
    raw = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    fp = tempfile.NamedTemporaryFile(dir=DIRECTORY, suffix=".tmp", delete=False)
    tmp = Path(fp.name)
    try:
        with fp:
            fp.write(raw)
        # The sidebar, CLI and web panel can run in different processes. Serialize
        # only the final checks and replacement, including opposing A -> B / B -> A.
        with closing(sqlite3.connect(DIRECTORY / "records.sqlite3")) as lock:
            lock.execute("BEGIN IMMEDIATE")
            if read(root)[1] != version:
                raise Conflict("项目资料已更新，请刷新后再试。")
            _check_previous(root, previous, source_version)
            os.replace(tmp, record_path(root))
    finally:
        tmp.unlink(missing_ok=True)
    return sha256(raw).hexdigest()
