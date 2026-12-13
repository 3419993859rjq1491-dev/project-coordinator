"""Local project notes. Each native coordinator owns one independent record."""

from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from uuid import UUID

from threads import PROJECT

DIRECTORY = PROJECT / ".coordinator"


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


def update_context(data, fields, root):
    if set(fields) != {"name", "focus", "notes", "files", "suggestions", "previous"}:
        raise ValueError
    items = fields["files"]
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
    previous = fields["previous"]
    if previous != data.get("previous", "") and previous != "":
        if previous == root or not read(previous)[1]:
            raise ValueError
    data.update(name=_text(fields["name"], 100), focus=_text(fields["focus"], 3000),
                notes=_lines(fields["notes"]), suggestions=_lines(fields["suggestions"]),
                files=files, previous=previous)


def change(root, body, get_threads):
    """Caller serializes writes. Recheck the revision after reading native status."""
    data, version = read(root)
    if not isinstance(body, dict) or body.get("root") != root:
        raise ValueError
    if body.get("version") != version:
        raise Conflict("项目资料已更新，请刷新后再试。")
    if body.get("action") == "context" and isinstance(body.get("fields"), dict):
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
    DIRECTORY.mkdir(exist_ok=True)
    raw = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    fp = tempfile.NamedTemporaryFile(dir=DIRECTORY, suffix=".tmp", delete=False)
    tmp = Path(fp.name)
    try:
        with fp:
            fp.write(raw)
        if read(root)[1] != version:
            raise Conflict("项目资料已更新，请刷新后再试。")
        os.replace(tmp, record_path(root))
    finally:
        tmp.unlink(missing_ok=True)
    return sha256(raw).hexdigest()
