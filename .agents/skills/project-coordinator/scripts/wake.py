"""Persist notification attempts and wake-up checks. No message delivery here."""

import argparse
from contextlib import closing
import json
import os
import sqlite3
import time

import inbox


_WAIT = {"sending": 45, "sent": 90}
_PROBE_TTL = 600


def _exists(db, table):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()


def _read(query, *args):
    path = inbox._path()
    if not path.exists():
        return None
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return query(db, *args)


def _notice(row, now):
    state = row["state"]
    if state in _WAIT and now - row["updated"] >= _WAIT[state]:
        state = "stale"
    return {"state": state, "updated": row["updated"]}


def _key(root, child, request_id, attempt):
    inbox._scope(root, child)
    inbox._identifier(attempt)
    return root, child, inbox._identifier(request_id)


def _latest(db, key):
    if _exists(db, "wake_attempts"):
        return db.execute("""SELECT attempt, state, updated FROM wake_attempts
            WHERE root=? AND threadId=? AND id=? ORDER BY rowid DESC LIMIT 1""", key).fetchone()


def begin(root, child, request_id, attempt):
    """Reserve one send. A manual retry needs a fresh ID even after a timeout."""
    key = _key(root, child, request_id, attempt)
    with inbox._write(create=True) as db:
        item = inbox._get(db, key)
        if not item or item["state"] != "queued":
            raise inbox.Conflict("只有待接收的要求可以通知。")
        db.execute("""CREATE TABLE IF NOT EXISTS wake_attempts (
            root TEXT NOT NULL, threadId TEXT NOT NULL, id TEXT NOT NULL,
            attempt TEXT NOT NULL, state TEXT NOT NULL, updated INTEGER NOT NULL,
            PRIMARY KEY(root, threadId, id, attempt))""")
        now = int(time.time())
        latest = _latest(db, key)
        if latest and _notice(latest, now)["state"] in _WAIT:
            raise inbox.Conflict("通知仍在等待确认或领取，请稍后核对。")
        try:
            db.execute("""INSERT INTO wake_attempts(root,threadId,id,attempt,state,updated)
                VALUES(?,?,?,?,'sending',?)""", (*key, attempt, now))
        except sqlite3.IntegrityError as exc:
            raise inbox.Conflict("本次通知已登记，请勿重复发送。") from exc
        return {"state": "sending", "updated": now}


def finish(root, child, request_id, attempt, state):
    """The worker may have claimed the request before the host acknowledged it."""
    key = _key(root, child, request_id, attempt)
    if state not in ("sent", "failed"):
        raise ValueError("通知回执只支持 sent 或 failed。")
    with inbox._write() as db:
        latest = _latest(db, key)
        if not latest or latest["attempt"] != attempt or latest["state"] != "sending":
            raise inbox.Conflict("通知已结束或已被新尝试替代。")
        now = int(time.time())
        db.execute("""UPDATE wake_attempts SET state=?, updated=?
            WHERE root=? AND threadId=? AND id=? AND attempt=?""", (state, now, *key, attempt))
        return {"state": state, "updated": now}


def _queued(db, root, child):
    if not _exists(db, "wake_attempts"):
        return {}
    # Only the newest attempt per request is relevant, including same-second retries.
    rows = db.execute("""SELECT a.id, a.state, a.updated
        FROM requests r JOIN wake_attempts a ON a.rowid=(
            SELECT rowid FROM wake_attempts
            WHERE root=r.root AND threadId=r.threadId AND id=r.id ORDER BY rowid DESC LIMIT 1)
        WHERE r.root=? AND r.threadId=? AND r.state='queued'""", (root, child))
    now = int(time.time())
    return {r["id"]: _notice(r, now) for r in rows}


def views(root, child):
    inbox._scope(root, child)
    return _read(_queued, root, child) or {}


def start_probe(root, probe_id):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    with inbox._write(create=True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS wake_probes (
            root TEXT NOT NULL, id TEXT NOT NULL, created INTEGER NOT NULL,
            confirmed INTEGER, PRIMARY KEY(root, id))""")
        now = int(time.time())
        try:
            db.execute("INSERT INTO wake_probes(root,id,created) VALUES(?,?,?)",
                       (root, probe_id, now))
        except sqlite3.IntegrityError as exc:
            raise inbox.Conflict("此测试编号已使用。") from exc
        return {"id": probe_id, "created": now, "confirmed": None, "state": "pending"}


def _probe(db, root, now):
    if not _exists(db, "wake_probes"):
        return None
    row = db.execute("""SELECT id, created, confirmed FROM wake_probes
        WHERE root=? ORDER BY rowid DESC LIMIT 1""", (root,)).fetchone()
    if not row:
        return None
    if row["confirmed"] is not None:
        return dict(row, state="confirmed")
    expired = now - row["created"] >= _PROBE_TTL
    return dict(row, state="expired" if expired else "pending")


def probe(root):
    return _read(_probe, inbox._identifier(root), int(time.time()))


def confirm(root, probe_id):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    with inbox._write() as db:
        now = int(time.time())
        current = _probe(db, root, now)
        if not current or current["id"] != probe_id or current["state"] == "expired":
            raise inbox.Conflict("当前主对话没有这项有效的唤醒测试。")
        if current["state"] == "pending":
            db.execute("UPDATE wake_probes SET confirmed=? WHERE root=? AND id=?",
                       (now, root, probe_id))
            current.update(state="confirmed", confirmed=now)
        return current


def main(argv=None):
    parser = argparse.ArgumentParser(description="仅查验当前主对话的唤醒测试。")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("status", help="查看最近一次测试")
    commands.add_parser("confirm", help="确认收到测试通知").add_argument("probe_id")
    args = parser.parse_args(argv)
    try:
        root = os.environ.get("CODEX_THREAD_ID")
        result = confirm(root, args.probe_id) if args.action == "confirm" else probe(root)
    except (inbox.Conflict, ValueError, OSError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
