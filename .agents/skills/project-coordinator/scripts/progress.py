"""One public, replaceable progress note per coordinator, separate from editable notes."""

import argparse
import json
import os
from pathlib import Path
import tempfile
import time

import records


STATES = ("working", "waiting", "done")


def _path(root):
    return records.DIRECTORY / "progress" / records.record_path(root).name


def _note(message, state, updated):
    if (state not in STATES or not isinstance(message, str)
            or not 1 <= len(message.strip()) <= 160 or type(updated) is not int):
        raise ValueError("请使用 1 至 160 字的简短进度。")
    return dict(message=message.strip(), state=state, updated=updated)


def publish(root, message, state):
    path = _path(root)
    note = _note(message, state, int(time.time()))
    path.parent.mkdir(parents=True, exist_ok=True)
    fp = tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False)
    try:
        with fp:
            json.dump(note, fp, ensure_ascii=False)
        os.replace(fp.name, path)
    finally:
        Path(fp.name).unlink(missing_ok=True)
    return note


def latest(root):
    try:
        path = _path(root)
        if path.is_symlink():
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
        note = _note(data["message"], data["state"], data["updated"])
        if note["state"] == "working" and time.time() - note["updated"] >= 300:
            note["state"] = "previous"
        return note
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="更新当前主对话的公开进度，不写入聊天。")
    parser.add_argument("state", choices=STATES)
    parser.add_argument("message")
    args = parser.parse_args()
    try:
        print(json.dumps(publish(os.environ.get("CODEX_THREAD_ID"), args.message, args.state),
                         ensure_ascii=False))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
