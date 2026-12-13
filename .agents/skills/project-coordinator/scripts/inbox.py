"""Local handoff records only. No delivery, scheduling or authority to execute."""

import argparse
from contextlib import closing, contextmanager
import json
import os
import sqlite3
import time
from uuid import UUID

import records


class Conflict(Exception):
    """The request has already been claimed, withdrawn or changed."""


_COLUMNS = "id, threadId, turnId, text, state, created, updated, reply"
_KEY = "root=? AND threadId=? AND id=?"


def _identifier(value):
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("请使用完整的小写对话、轮次或请求 ID。")
    return value


def _scope(root, child):
    if _identifier(root) == _identifier(child):
        raise ValueError("主对话和子任务必须不同。")


def _message(text):
    if not isinstance(text, str) or not 0 < len(text.strip()) <= 8000 or "\0" in text:
        raise ValueError("内容应为 1 至 8000 个字符。")
    return text.strip()


def _path():
    path = records.DIRECTORY / "inbox.sqlite3"
    if path.is_symlink():
        raise ValueError("收件箱路径无效。")
    return path


@contextmanager
def _write(create=False):
    path = _path()
    if create:
        path.parent.mkdir(exist_ok=True)
    elif not path.exists():
        raise Conflict("未找到这条要求。")
    # Serialize the state check and the write across panel and CLI processes.
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN IMMEDIATE")
        if create:
            db.execute("""CREATE TABLE IF NOT EXISTS requests (
                root TEXT NOT NULL, threadId TEXT NOT NULL, id TEXT NOT NULL,
                turnId TEXT NOT NULL, text TEXT NOT NULL, state TEXT NOT NULL,
                created INTEGER NOT NULL, updated INTEGER NOT NULL,
                reply TEXT NOT NULL DEFAULT '', claimant TEXT,
                PRIMARY KEY (root, threadId, id))""")
        yield db


def _get(db, key):
    row = db.execute(f"SELECT {_COLUMNS} FROM requests WHERE {_KEY}", key).fetchone()
    return dict(row) if row else None


def submit(root, child, turn, text, request_id):
    """The panel verifies native ancestry and current turn before submission."""
    _scope(root, child)
    key = root, child, _identifier(request_id)
    _identifier(turn)
    text = _message(text)
    with _write(create=True) as db:
        old = _get(db, key)
        if old:
            if (old["turnId"], old["text"]) != (turn, text):
                raise Conflict("该请求 ID 已用于其他内容，请核对后重试。")
            return old
        now = int(time.time())
        db.execute("""INSERT INTO requests
            (root,threadId,id,turnId,text,state,created,updated)
            VALUES (?,?,?,?,?,'queued',?,?)""", (*key, turn, text, now, now))
        return _get(db, key)


def list_items(root, child=None, *, include_claimant=False):
    _identifier(root)
    args = (root,)
    if child is not None:
        _scope(root, child)
        args += (child,)
    path = _path()
    if not path.exists():
        return []
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        # The very first submit may still be creating the table.
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='requests'").fetchone():
            return []
        where = "root=?" if child is None else "root=? AND threadId=?"
        fields = _COLUMNS + (", claimant" if include_claimant else "")
        return [dict(row) for row in db.execute(
            f"SELECT {fields} FROM requests WHERE {where} ORDER BY rowid", args)]


def _transition(root, child, request_id, actor, state, reply=""):
    _scope(root, child)
    key = root, child, _identifier(request_id)
    if actor not in (root, child):
        raise ValueError("只能处理本对话的要求。")
    with _write() as db:
        if state in ("received", "cancelled"):
            condition = "state='queued'"
            params = key
        else:
            condition = "state IN ('received','blocked') AND claimant=?"
            params = (*key, actor)
        result = db.execute(f"""UPDATE requests
            SET state=?, updated=?, reply=?, claimant=? WHERE {_KEY} AND {condition}""",
            (state, int(time.time()), reply, actor, *params))
        if result.rowcount != 1:
            raise Conflict("未找到要求、状态已变化或由其他对话领取，请先核对收件箱。")
        return _get(db, key)


def cancel(root, child, request_id):
    return _transition(root, child, request_id, root, "cancelled")


def claim(root, child, request_id, *, actor=None):
    return _transition(root, child, request_id, root if actor is None else actor, "received")


def finish(root, child, request_id, state, reply, *, actor=None):
    if state not in ("done", "blocked"):
        raise ValueError("结果只支持 done 或 blocked。")
    return _transition(root, child, request_id, root if actor is None else actor,
                       state, _message(reply))


def main(argv=None):
    parser = argparse.ArgumentParser(description="查询和更新本地收件箱。领取不会自动派工或授予执行权限。")
    parser.add_argument("--root", help="子代理须指明所属主对话 ID")
    parser.add_argument("--child", help="子任务 ID，子代理须使用自己的 ID")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("list", help="列出未结要求").add_argument("--all", action="store_true")
    for action in ("claim", "done", "blocked"):
        command = commands.add_parser(action)
        command.add_argument("request_id")
        if action != "claim":
            command.add_argument("--reply", required=True)
    args = parser.parse_args(argv)
    try:
        actor = _identifier(os.environ.get("CODEX_THREAD_ID"))
        root = actor if args.root is None else _identifier(args.root)
        if actor != root and actor != args.child:
            parser.error("子代理只能查看和处理自己的要求，请指定 --root 和 --child。")
        if args.action == "list":
            result = list_items(root, args.child)
            if not args.all:
                result = [i for i in result if i["state"] not in ("done", "cancelled")]
        elif not args.child:
            parser.error("领取和提交结果时必须指定 --child。")
        elif args.action == "claim":
            result = claim(root, args.child, args.request_id, actor=actor)
        else:
            result = finish(root, args.child, args.request_id, args.action, args.reply, actor=actor)
    except (Conflict, ValueError, sqlite3.Error, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
