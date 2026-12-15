"""Persist notification attempts and wake-up checks. No message delivery here."""

import argparse
from contextlib import closing
import json
import os
import sqlite3
import time

import inbox
import threads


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


def is_sending(root, child, request_id, attempt):
    """Recheck the request and its newest attempt in one read-only snapshot."""
    try:
        key = _key(root, child, request_id, attempt)
    except ValueError:
        return False

    def check(db):
        if not _exists(db, "requests") or not _exists(db, "wake_attempts"):
            return False
        # Apply the attempt filter only after selecting the most recent row.
        row = db.execute("""SELECT a.attempt, a.state, a.updated
            FROM requests r JOIN wake_attempts a USING (root, threadId, id)
            WHERE r.root=? AND r.threadId=? AND r.id=? AND r.state='queued'
            ORDER BY a.rowid DESC LIMIT 1""", key).fetchone()
        return (row is not None and row["attempt"] == attempt
                and _notice(row, int(time.time()))["state"] == "sending")

    return bool(_read(check))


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


def start_probe(root, probe_id, *, idle_turn=None):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    if idle_turn is not None:
        inbox._identifier(idle_turn)
    with inbox._write(create=True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS wake_probes (
            root TEXT NOT NULL, id TEXT NOT NULL, created INTEGER NOT NULL,
            confirmed INTEGER, PRIMARY KEY(root, id))""")
        now = int(time.time())
        # All panels and both test buttons share one confirmation slot per root.
        current = _probe(db, root, now)
        if current and current["state"] == "pending":
            raise inbox.Conflict("已有测试正在等待确认。")
        if idle_turn is not None:
            db.execute("""CREATE TABLE IF NOT EXISTS idle_probes (
                root TEXT NOT NULL, id TEXT NOT NULL, prior TEXT NOT NULL,
                observed INTEGER, cancelled INTEGER, PRIMARY KEY(root, id))""")
        try:
            db.execute("INSERT INTO wake_probes(root,id,created) VALUES(?,?,?)",
                       (root, probe_id, now))
        except sqlite3.IntegrityError as exc:
            raise inbox.Conflict("此测试编号已使用。") from exc
        if idle_turn is not None:
            db.execute("INSERT INTO idle_probes(root,id,prior) VALUES(?,?,?)",
                       (root, probe_id, idle_turn))
        return _probe(db, root, now)


def _probe(db, root, now):
    if not _exists(db, "wake_probes"):
        return None
    row = db.execute("""SELECT id, created, confirmed FROM wake_probes
        WHERE root=? ORDER BY rowid DESC LIMIT 1""", (root,)).fetchone()
    if not row:
        return None
    row = dict(row)
    if _exists(db, "idle_probes"):
        evidence = db.execute("SELECT * FROM idle_probes WHERE root=? AND id=?",
                              (root, row["id"])).fetchone()
        if evidence:
            row.update(idleTurn=evidence["prior"], newTurn=bool(evidence["observed"]))
            if "cancelled" in evidence.keys() and evidence["cancelled"] is not None:
                return dict(row, state="cancelled")
    if row["confirmed"] is not None:
        return dict(row, state="confirmed")
    expired = now - row["created"] >= _PROBE_TTL
    return dict(row, state="expired" if expired else "pending")


def probe(root):
    return _read(_probe, inbox._identifier(root), int(time.time()))


def cancel_probe(root, probe_id):
    """Release an unsent idle probe. Retain its ID to reject late replies and reuse."""
    inbox._identifier(root)
    inbox._identifier(probe_id)
    with inbox._write() as db:
        now = int(time.time())
        current = _probe(db, root, now)
        if (not current or current["id"] != probe_id or current["state"] != "pending"
                or not current.get("idleTurn")):
            raise inbox.Conflict("没有可取消的空闲唤醒测试。")
        # Migrate only on a valid cancellation, never on a read-only status check.
        if not any(r["name"] == "cancelled" for r in db.execute("PRAGMA table_info(idle_probes)")):
            db.execute("ALTER TABLE idle_probes ADD COLUMN cancelled INTEGER")
        db.execute("UPDATE idle_probes SET cancelled=? WHERE root=? AND id=?", (now, root, probe_id))
        return _probe(db, root, now)


def confirm(root, probe_id):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    # Never hold the inbox write lock while waiting for a native read.
    pending = probe(root)
    observed = False
    if (pending and pending["id"] == probe_id and pending["state"] == "pending"
            and pending.get("idleTurn")):
        try:
            observed = threads.probe_started_turn(root, pending["idleTurn"], probe_id)
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
            pass  # Delivery can still be confirmed, idle startup cannot.
    with inbox._write() as db:
        now = int(time.time())
        current = _probe(db, root, now)
        if (not current or current["id"] != probe_id
                or current["state"] not in ("pending", "confirmed")):
            raise inbox.Conflict("当前主对话没有这项有效的唤醒测试。")
        if current["state"] == "pending":
            db.execute("UPDATE wake_probes SET confirmed=? WHERE root=? AND id=?",
                       (now, root, probe_id))
            if current.get("idleTurn"):
                db.execute("UPDATE idle_probes SET observed=? WHERE root=? AND id=?",
                           (int(observed), root, probe_id))
            return _probe(db, root, now)
        return current


def main(argv=None):
    parser = argparse.ArgumentParser(description="查验当前主对话的空闲状态与唤醒测试。")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("status", help="查看最近一次测试")
    commands.add_parser("idle", help="只读核对最新原生轮次，不发送测试")
    commands.add_parser("confirm", help="确认收到测试通知").add_argument("probe_id")
    args = parser.parse_args(argv)
    try:
        root = inbox._identifier(os.environ.get("CODEX_THREAD_ID"))
        if args.action == "idle":
            result = threads.idle_status(root)
        else:
            result = confirm(root, args.probe_id) if args.action == "confirm" else probe(root)
    except (inbox.Conflict, ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
