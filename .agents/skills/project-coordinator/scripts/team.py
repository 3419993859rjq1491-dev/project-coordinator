"""Local shared tasks. Only the coordinator can assign roles, never commands."""

import argparse
from contextlib import closing, contextmanager
import json
import os
import re
import sqlite3
from uuid import UUID

import records
from threads import read_threads


class Conflict(Exception):
    """A task is missing or no longer available to this actor."""


def _id(value):
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("请使用完整的小写对话 ID。")
    return value


def _text(value, limit=8000):
    if not isinstance(value, str) or not 0 < len(value.strip()) <= limit or "\0" in value:
        raise ValueError(f"请填写 1 至 {limit} 个字符。")
    return value.strip()


def _path():
    path = records.DIRECTORY / "team.sqlite3"
    if path.is_symlink():
        raise ValueError("任务池路径无效。")
    return path


@contextmanager
def _write(create=False):
    path = _path()
    if create:
        path.parent.mkdir(exist_ok=True)
    elif not path.exists():
        raise Conflict("未找到可操作的任务。")
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        # Both role and state checks are inside the same lock as the write.
        db.execute("BEGIN IMMEDIATE")
        if create:
            db.execute("""CREATE TABLE IF NOT EXISTS tasks (
                root TEXT NOT NULL, key TEXT NOT NULL, title TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'queued', owner TEXT,
                members TEXT NOT NULL, reviewer TEXT NOT NULL, "after" TEXT,
                result TEXT NOT NULL DEFAULT '', feedback TEXT NOT NULL DEFAULT '',
                round INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (root, key))""")
        yield db


def _decode(row):
    task = dict(row)
    del task["root"]
    task["members"] = json.loads(task["members"])
    return task


def _get(db, root, key):
    row = db.execute("SELECT * FROM tasks WHERE root=? AND key=?", (root, key)).fetchone()
    if not row:
        raise Conflict("未找到可操作的任务。")
    return _decode(row)


def list_items(root, actor):
    _id(root)
    _id(actor)
    path = _path()
    tasks = []
    if path.exists():
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='tasks'").fetchone():
                tasks = [_decode(r) for r in db.execute(
                    "SELECT * FROM tasks WHERE root=? ORDER BY rowid", (root,))]
    if actor != root and not any(actor == t["reviewer"] or actor in t["members"] for t in tasks):
        raise Conflict("只有本项目已指定的成员可以查看共享任务。")
    return tasks


def views(root):
    """The optional team board must not block the rest of the project panel."""
    try:
        return list_items(root, root)
    except (OSError, ValueError, sqlite3.Error, KeyError, TypeError, RecursionError):
        return []


def add(root, actor, key, title, members, reviewer, after=None):
    if _id(root) != actor:
        raise Conflict("只有所属主对话可以添加任务。")
    if not re.fullmatch(r"\w[\w.-]{0,63}", key):
        raise ValueError("请使用 1 至 64 位任务短名，可包含字母、数字、下划线、点和短横线。")
    title = _text(title, 256)
    members = list(dict.fromkeys(_id(mid) for mid in members))
    if not members or _id(reviewer) in members:
        raise ValueError("须指定执行成员和独立的验收者。")
    children = {t["id"] for t in read_threads(root)}
    if root in members or root == reviewer or not set(members + [reviewer]) <= children:
        raise ValueError("请使用本主对话下的真实子任务 ID。")
    with _write(create=True) as db:
        if after is not None:
            _get(db, root, after)
        try:
            db.execute('INSERT INTO tasks(root,key,title,members,reviewer,"after") VALUES(?,?,?,?,?,?)',
                       (root, key, title, json.dumps(members), reviewer, after))
        except sqlite3.IntegrityError as exc:
            raise Conflict("该任务短名已存在，请核对任务池。") from exc
        return _get(db, root, key)


def transition(root, actor, key, action, note=None):
    _id(root)
    _id(actor)
    with _write() as db:
        task = _get(db, root, key)
        state = task["state"]
        if action == "claim" and state == "queued" and actor in task["members"]:
            if task["after"] and _get(db, root, task["after"])["state"] != "accepted":
                raise Conflict("前置任务尚未通过验收。")
            db.execute("UPDATE tasks SET owner=?, state='working' WHERE root=? AND key=?",
                       (actor, root, key))
        elif action == "submit" and state in ("working", "changes") and actor == task["owner"]:
            db.execute("UPDATE tasks SET result=?, round=round+1, state='review' WHERE root=? AND key=?",
                       (_text(note), root, key))
        elif action in ("changes", "accept") and state == "review" and actor == task["reviewer"]:
            db.execute("UPDATE tasks SET feedback=?, state=? WHERE root=? AND key=?",
                       (_text(note), "accepted" if action == "accept" else "changes", root, key))
        else:
            raise Conflict("角色或任务状态不符，请核对任务池。")
        return _get(db, root, key)


def main(argv=None):
    parser = argparse.ArgumentParser(description="本地团队任务池。任务登记本身不会启动代理。")
    parser.add_argument("--root", help="子代理须指明所属主对话 ID")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("list", help="查看共享任务")
    create = commands.add_parser("add", help="登记任务和独立验收者")
    create.add_argument("key")
    create.add_argument("--title", required=True)
    create.add_argument("--member", action="append", required=True)
    create.add_argument("--reviewer", required=True)
    create.add_argument("--after", help="须先通过验收的任务短名")
    commands.add_parser("claim", help="领取任务").add_argument("key")
    submit = commands.add_parser("submit", help="提交执行结果或返工结果")
    review = commands.add_parser("review", help="独立验收或退回原执行者")
    for command in (submit, review):
        command.add_argument("key")
        command.add_argument("--note", required=True)
    verdict = review.add_mutually_exclusive_group(required=True)
    verdict.add_argument("--changes", dest="verdict", action="store_const", const="changes")
    verdict.add_argument("--accept", dest="verdict", action="store_const", const="accept")
    args = parser.parse_args(argv)
    try:
        actor = _id(os.environ.get("CODEX_THREAD_ID"))
        root = actor if args.root is None else _id(args.root)
        if args.action == "list":
            result = list_items(root, actor)
        elif args.action == "add":
            result = add(root, actor, args.key, args.title, args.member, args.reviewer, args.after)
        else:
            result = transition(root, actor, args.key, getattr(args, "verdict", args.action),
                                getattr(args, "note", None))
    except (Conflict, OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
