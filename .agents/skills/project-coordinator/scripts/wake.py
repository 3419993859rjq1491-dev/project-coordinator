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
_RECEIPT_TTL = 600
_HISTORY_LIMIT = 20


def _exists(db, table):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()


def _read(query, *args):
    path = inbox._path()
    if not path.exists():
        return None
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")  # Keep the probe and its idle evidence in one snapshot.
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


def _turn_evidence(prior, row):
    """Allow only canonical IDs and displayable times, including same-second starts."""
    if row is None:
        return None
    try:
        turn = inbox._identifier(row["turnId"])
        ended, started = row["previousCompletedAt"], row["startedAt"]
    except (IndexError, KeyError, TypeError, ValueError):
        # Older receipts lack these columns. Never reconstruct their details.
        return None
    if (turn == prior or type(ended) is not int or type(started) is not int
            or not 0 < ended <= started <= 8_640_000_000_000):  # JS Date limit, in seconds
        return None
    return {"turnId": turn, "previousCompletedAt": ended, "startedAt": started}


def _receipt(row, now):
    data = {k: row[k] for k in ("threadId", "id", "digest", "created", "state", "confirmed")}
    if row["idleTurn"]:
        data.update(idleTurn=row["idleTurn"], newTurn=bool(row["observed"]))
        if row["issue"]:
            data["turnIssue"] = row["issue"]
        elif data["state"] == "confirmed" and data["newTurn"]:
            proof = _turn_evidence(data["idleTurn"], row)
            if proof:
                data["turnEvidence"] = proof
    if data["state"] not in ("confirmed", "cancelled") and now - data["created"] >= _RECEIPT_TTL:
        data["state"] = "expired"
    return data


def _receipts(db, root, child=None, digest=None, *, limit=_HISTORY_LIMIT, now=None):
    if not _exists(db, "recovery_notices"):
        return []
    query = "SELECT * FROM recovery_notices WHERE root=?"
    args = (root,)
    if child is not None:
        query += " AND threadId=?"
        args += (child,)
    if digest is not None:
        query += " AND digest=?"
        args += (digest,)
    rows = db.execute(query + " ORDER BY rowid DESC LIMIT ?", [*args, limit])
    if now is None:
        now = int(time.time())
    return [_receipt(row, now) for row in rows]


def _last_receipt(db, root, child=None, digest=None, *, now=None):
    rows = _receipts(db, root, child, digest, limit=1, now=now)
    return rows[0] if rows else None


def _history(rows):
    # Only current receipts participate in group matching and delivery.
    return [{k: value for k, value in row.items() if k != "digest"} for row in rows]


def recovery_status(root, child=None):
    if child is not None:
        inbox._scope(root, child)
    return _read(_last_receipt, inbox._identifier(root), child)


def recovery_history(root, child=None):
    if child is not None:
        inbox._scope(root, child)
    return _history(_read(_receipts, inbox._identifier(root), child) or [])


def recovery_views(root, checks, *, include_history=False):
    """Use one read snapshot and expiry cutoff for every view of a receipt."""
    def read(db):
        now = int(time.time())
        rows = _receipts(db, root, limit=_HISTORY_LIMIT if include_history else 1, now=now)
        if not rows:
            return {}, None, []
        # An extra item may open and close while the original group is pending.
        # Recover the last attempt for that exact set, not just the recipient.
        active = {}
        for child, digest in checks.items():
            current = _last_receipt(db, root, child, digest, now=now)
            if current:
                active[child] = current
        return active, rows[0], _history(rows) if include_history else []
    inbox._identifier(root)
    views = _read(read) or ({}, None, [])
    return views if include_history else views[:2]


def begin_recovery(root, child, notice_id, digest, idle_turn=None):
    """Serialize competing panels. Store correlation data only, never the message."""
    inbox._scope(root, child)
    inbox._identifier(notice_id)
    if idle_turn is not None:
        inbox._identifier(idle_turn)
    if (not isinstance(digest, str) or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)):
        raise ValueError("核查记录标识无效。")
    with inbox._write(create=True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS recovery_notices (
            root TEXT NOT NULL, threadId TEXT NOT NULL, id TEXT NOT NULL, digest TEXT NOT NULL,
            created INTEGER NOT NULL, state TEXT NOT NULL, idleTurn TEXT, confirmed INTEGER,
            observed INTEGER, issue TEXT, PRIMARY KEY(root, id))""")
        db.execute("""CREATE INDEX IF NOT EXISTS recovery_by_group
            ON recovery_notices(root, threadId, digest)""")
        current = _last_receipt(db, root, child, digest)
        if current and current["state"] not in ("expired", "cancelled"):
            raise inbox.Conflict("这组任务已登记核查，请刷新查看回执。")
        try:
            db.execute("""INSERT INTO recovery_notices(root,threadId,id,digest,created,state,idleTurn)
                VALUES(?,?,?,?,?,'sending',?)""", (root, child, notice_id, digest, int(time.time()), idle_turn))
        except sqlite3.IntegrityError as exc:
            raise inbox.Conflict("核查编号已使用。") from exc
        return _last_receipt(db, root, child)


def _require_receipt(current, notice_id):
    if (not current or current["id"] != notice_id or current["state"] in ("expired", "cancelled")):
        raise inbox.Conflict("未找到对应的有效核查通知。")


def finish_recovery(root, child, notice_id, state):
    """Only the sender reports delivery. It cannot assert coordinator confirmation."""
    inbox._scope(root, child)
    inbox._identifier(notice_id)
    if state not in ("accepted", "unknown", "cancelled"):
        raise ValueError("无效的核查发送结果。")
    with inbox._write() as db:
        current = _last_receipt(db, root, child)
        _require_receipt(current, notice_id)
        if current["state"] == "confirmed" or current["state"] == state:
            return current
        if current["state"] != "sending":
            raise inbox.Conflict("已登记发送结果，无法再次修改。")
        db.execute("UPDATE recovery_notices SET state=? WHERE root=? AND id=?", (state, root, notice_id))
        return _last_receipt(db, root, child)


def confirm_recovery(root, child, notice_id):
    """Acknowledge a received notification, without claiming or resuming any work."""
    inbox._identifier(notice_id)
    pending = recovery_status(root, child)
    _require_receipt(pending, notice_id)
    if pending["state"] == "confirmed":
        return pending
    proof, issue = None, None
    # A native read may be slow. Revalidate the same attempt under the write lock.
    if pending.get("idleTurn"):
        try:
            matched = threads.recovery_turn_evidence(root, pending["idleTurn"], child, notice_id)
            proof = _turn_evidence(pending["idleTurn"], matched)
            if not proof:
                issue = "no_match"
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
            issue = "read_error"
    with inbox._write() as db:
        current = _last_receipt(db, root, child)
        _require_receipt(current, notice_id)
        if current["state"] != "confirmed":
            if proof:
                _column(db, "recovery_notices", "turnId", "TEXT")
                _column(db, "recovery_notices", "previousCompletedAt", "INTEGER")
                _column(db, "recovery_notices", "startedAt", "INTEGER")
                db.execute("""UPDATE recovery_notices SET turnId=?, previousCompletedAt=?, startedAt=?
                    WHERE root=? AND id=?""", (proof["turnId"], proof["previousCompletedAt"],
                                               proof["startedAt"], root, notice_id))
            db.execute("""UPDATE recovery_notices SET state='confirmed', confirmed=?, observed=?, issue=?
                WHERE root=? AND id=?""", (int(time.time()), int(proof is not None), issue, root, notice_id))
        return _last_receipt(db, root, child)


def _column(db, table, name, kind):
    """Only migrate legacy tables on writes, with fixed names from this module."""
    if not any(r["name"] == name for r in db.execute(f"PRAGMA table_info({table})")):
        db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")


def _reserve_probe(db, root, probe_id, now):
    db.execute("""CREATE TABLE IF NOT EXISTS wake_probes (
        root TEXT NOT NULL, id TEXT NOT NULL, created INTEGER NOT NULL,
        confirmed INTEGER, wait_state TEXT, PRIMARY KEY(root, id))""")
    current = _probe(db, root, now)
    if current and current["state"] in ("waiting", "pending"):
        raise inbox.Conflict("已有测试正在等待空闲或确认。")
    try:
        db.execute("INSERT INTO wake_probes(root,id,created) VALUES(?,?,?)",
                   (root, probe_id, now))
    except sqlite3.IntegrityError as exc:
        raise inbox.Conflict("此测试编号已使用。") from exc


def wait_probe(root, probe_id):
    """Record the panel's one-time wait. Readers never arm or resume it."""
    inbox._identifier(root)
    inbox._identifier(probe_id)
    with inbox._write(create=True) as db:
        now = int(time.time())
        _reserve_probe(db, root, probe_id, now)
        _column(db, "wake_probes", "wait_state", "TEXT")
        db.execute("UPDATE wake_probes SET wait_state='waiting' WHERE root=? AND id=?",
                   (root, probe_id))
        return _probe(db, root, now)


def _require_wait(db, root, probe_id, now):
    current = _probe(db, root, now)
    if not current or current["id"] != probe_id or current["state"] != "waiting":
        raise inbox.Conflict("没有对应的有效空闲等待。")


def end_wait(root, probe_id, state):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    if state not in ("cancelled", "unavailable"):
        raise ValueError("空闲等待只能取消或标记为不可用。")
    with inbox._write() as db:
        now = int(time.time())
        _require_wait(db, root, probe_id, now)
        db.execute("UPDATE wake_probes SET wait_state=? WHERE root=? AND id=?",
                   (state, root, probe_id))
        return _probe(db, root, now)


def start_probe(root, probe_id, *, idle_turn=None, waiting=False):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    if type(waiting) is not bool or (waiting and idle_turn is None):
        raise ValueError("从等待状态发送测试需要核对空闲轮次。")
    if idle_turn is not None:
        inbox._identifier(idle_turn)
    with inbox._write(create=not waiting) as db:
        now = int(time.time())
        if waiting:
            _require_wait(db, root, probe_id, now)
            # Start a fresh confirmation window without releasing the reserved ID.
            db.execute("UPDATE wake_probes SET created=?, wait_state=NULL WHERE root=? AND id=?",
                       (now, root, probe_id))
        else:
            _reserve_probe(db, root, probe_id, now)
        if idle_turn is not None:
            db.execute("""CREATE TABLE IF NOT EXISTS idle_probes (
                root TEXT NOT NULL, id TEXT NOT NULL, prior TEXT NOT NULL,
                observed INTEGER, cancelled INTEGER, delivery TEXT, turn_issue TEXT,
                PRIMARY KEY(root, id))""")
            db.execute("INSERT INTO idle_probes(root,id,prior) VALUES(?,?,?)",
                       (root, probe_id, idle_turn))
        return _probe(db, root, now)


def _probe(db, root, now):
    if not _exists(db, "wake_probes"):
        return None
    record = db.execute("""SELECT * FROM wake_probes
        WHERE root=? ORDER BY rowid DESC LIMIT 1""", (root,)).fetchone()
    if not record:
        return None
    row = {key: record[key] for key in ("id", "created", "confirmed")}
    expired = now - row["created"] >= _PROBE_TTL
    if "wait_state" in record.keys() and record["wait_state"]:
        state = record["wait_state"]
        return dict(row, state="wait_expired" if state == "waiting" and expired else state)
    if _exists(db, "idle_probes"):
        evidence = db.execute("SELECT * FROM idle_probes WHERE root=? AND id=?",
                              (root, row["id"])).fetchone()
        if evidence:
            row.update(idleTurn=evidence["prior"], newTurn=bool(evidence["observed"]))
            if "delivery" in evidence.keys() and evidence["delivery"]:
                row["delivery"] = evidence["delivery"]
            if "cancelled" in evidence.keys() and evidence["cancelled"] is not None:
                return dict(row, state="cancelled")
            if (row["confirmed"] is not None and not row["newTurn"]
                    and "turn_issue" in evidence.keys()
                    and evidence["turn_issue"] in ("read_error", "no_match")):
                row["turnIssue"] = evidence["turn_issue"]
    if row["confirmed"] is not None:
        return dict(row, state="confirmed")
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
                or not current.get("idleTurn") or current.get("delivery")):
            raise inbox.Conflict("没有可取消的空闲唤醒测试。")
        _column(db, "idle_probes", "cancelled", "INTEGER")
        db.execute("UPDATE idle_probes SET cancelled=? WHERE root=? AND id=?", (now, root, probe_id))
        return _probe(db, root, now)


def delivery(root, probe_id, outcome):
    """Save a host acknowledgement, never manufacture a coordinator receipt."""
    inbox._identifier(root)
    inbox._identifier(probe_id)
    if outcome not in ("accepted", "unknown"):
        raise ValueError("请核对宿主发送结果。")
    with inbox._write() as db:
        now = int(time.time())
        current = _probe(db, root, now)
        if (not current or current["id"] != probe_id or not current.get("idleTurn")
                or current["state"] not in ("pending", "confirmed")):
            raise inbox.Conflict("没有对应的有效空闲测试。")
        if current["state"] == "confirmed" or current.get("delivery") == outcome:
            return current
        if current.get("delivery"):
            raise inbox.Conflict("本次测试的发送结果已登记。")
        _column(db, "idle_probes", "delivery", "TEXT")
        db.execute("UPDATE idle_probes SET delivery=? WHERE root=? AND id=?", (outcome, root, probe_id))
        return _probe(db, root, now)


def confirm(root, probe_id):
    inbox._identifier(root)
    inbox._identifier(probe_id)
    # Never hold the inbox write lock while waiting for a native read.
    pending = probe(root)
    if (not pending or pending["id"] != probe_id
            or pending["state"] not in ("pending", "confirmed")):
        raise inbox.Conflict("当前主对话没有这项有效的唤醒测试。")
    observed = False
    issue = None
    if pending["state"] == "pending" and pending.get("idleTurn"):
        try:
            observed = threads.probe_started_turn(root, pending["idleTurn"], probe_id)
            if not observed:
                issue = "no_match"
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError):
            # Persist only a fixed category, never native messages or exception text.
            issue = "read_error"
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
                _column(db, "idle_probes", "turn_issue", "TEXT")
                db.execute("UPDATE idle_probes SET observed=?, turn_issue=? WHERE root=? AND id=?",
                           (int(observed), issue, root, probe_id))
            return _probe(db, root, now)
        return current


def main(argv=None):
    parser = argparse.ArgumentParser(description="查验当前主对话的空闲状态、唤醒测试和核查回执。")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("status", help="查看最近一次测试")
    commands.add_parser("idle", help="只读核对最新原生轮次，不发送测试")
    commands.add_parser("confirm", help="确认收到测试通知").add_argument("probe_id")
    commands.add_parser("recovery-status", help="只读查看最近一条核查回执").add_argument("child", nargs="?")
    commands.add_parser("recovery-history", help="只读查看最近 20 条核查回执").add_argument("child", nargs="?")
    receipt = commands.add_parser("confirm-recovery", help="确认收到指定子任务的核查通知，不派工")
    receipt.add_argument("child")
    receipt.add_argument("notice_id")
    args = parser.parse_args(argv)
    try:
        root = inbox._identifier(os.environ.get("CODEX_THREAD_ID"))
        if args.action == "idle":
            result = threads.idle_status(root)
        elif args.action == "recovery-status":
            result = recovery_status(root, args.child)
        elif args.action == "recovery-history":
            result = recovery_history(root, args.child)
        elif args.action == "confirm-recovery":
            result = confirm_recovery(root, args.child, args.notice_id)
        else:
            result = confirm(root, args.probe_id) if args.action == "confirm" else probe(root)
    except (inbox.Conflict, ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
