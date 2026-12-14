"""Read-only patrol by default. Explicit reservations never deliver or claim work."""

import argparse
from collections import deque
from contextlib import closing
from hashlib import sha256
import json
import os
import sqlite3
from uuid import uuid4

import inbox
import records
import recovery
import team
from threads import read_threads
import wake
import workspaces


def _match(choices):
    """Maximum matching of new suggestions. Existing commitments are excluded."""
    assigned, occupied = {}, {}
    for start in sorted(choices, key=lambda key: len(choices[key])):
        # Find the shortest path to a free member so earlier choices only
        # move if that allows one more job to be handled.
        queue, parent = deque([start]), {}
        while queue:
            key = queue.popleft()
            for member in choices[key]:
                if member in parent:
                    continue
                parent[member] = key
                if member in occupied:
                    queue.append(occupied[member])
                    continue
                while member is not None:
                    key = parent[member]
                    occupied[member] = key
                    previous = assigned.get(key)
                    assigned[key] = member
                    member = previous
                queue.clear()
                break
    return assigned


def _slot(source, key, tid):
    # Team candidates share a single task. Inbox IDs are scoped to a child.
    return source, key, tid if source == "inbox" else ""


def plan(root, threads, requests, tasks, git, notices, *, paused=False, pause=(), reservations=()):
    """Return suggestions only. Recheck native turns and claim rights before acting."""
    rows = []
    index = {}
    for row in threads:
        tid = row.get("id")
        if tid and tid != root and row.get("root", root) == root:
            if paused or tid in pause:
                row = dict(row, status="paused")
            rows.append(row)
            index[tid] = row if tid not in index else None
    if not set(pause) <= index.keys():
        raise ValueError("Unknown pause target")
    requests = [r for r in requests if r.get("root", root) == root
                and r["state"] not in ("done", "cancelled")]
    tasks = [t for t in tasks if t.get("root", root) == root]
    if (any(r["state"] not in ("queued", "received", "blocked") for r in requests)
            or any(t["state"] not in ("queued", "working", "changes", "review", "accepted")
                   for t in tasks)):
        raise ValueError("Unknown task state")
    by_key = {t["key"]: t for t in tasks}
    # A changed native turn alone does not prove progress. Keep both the task
    # and its recipient unavailable until a transition or explicit release.
    stages = {("team", t["key"], ""): (t["state"], t["round"]) for t in tasks}
    stages.update({("inbox", r["id"], r["threadId"]): (r["state"], 0) for r in requests})
    prior = {_slot(a["source"], a["key"], a["member"]): a for a in reservations if a["root"] == root}
    active = {k: a for k, a in prior.items()
              if not a["released"] and stages.get(k) == (a["state"], a["round"])}
    reserved = {a["member"] for a in active.values()}
    items, seen = [], set()

    def thread(tid):
        return recovery._descendant(index, root, tid)

    def availability(tid):
        row = thread(tid)
        if not row or row.get("status") == "paused":
            return "hold", "成员已暂停或无法确认所属对话。"
        if recovery._bad_snapshot(git, tid):
            return "hold", "工作树快照异常，先核对分支和路径。"
        if row.get("status") == "running":
            return "wait", "成员正在工作，避免重复派工。"
        turn = row.get("lastTurnId")
        if (row.get("status") not in ("done", "blocked") or row.get("canReply") is not True
                or not isinstance(turn, str) or not turn.strip()):
            return "hold", "无法确认成员最新轮次已结束。"
        if row["status"] == "blocked":
            return "review", "原轮次失败，先核对是否仍有未结工作。"
        if tid in reserved:
            return "wait", "本轮先处理该成员的未结事项。"
        return "claim", "核对授权范围后由候选成员领取。"

    def emit(source, key, tid, state, action, reason, **extra):
        row = thread(tid)
        slot = _slot(source, key, tid)
        attempt = active.get(slot)
        if attempt:
            extra["reservation"] = attempt["reservation"]
            if not row or row.get("status") == "paused" or recovery._bad_snapshot(git, tid):
                action, reason = "hold", "已登记派工，先核对成员状态与工作树。"
            elif action != "hold" and row.get("status") != "running":
                if row.get("canReply") is not True or not row.get("lastTurnId"):
                    action, reason = "hold", "已登记派工，无法确认最新轮次已结束。"
                elif extra.get("notice") not in ("sending", "sent"):
                    action = "review"
                    reason = ("已登记派工，请核对是否送达，勿重复派发。"
                              if row["lastTurnId"] == attempt["turn"] else
                              "成员换轮后任务仍无进展，先核对交付与阻塞原因。")
        if paused or tid in pause:
            action, reason = "hold", "按用户要求保持暂停。"
        if action in ("resume", "claim") and tid in reserved:
            action, reason = "wait", "本轮先处理该成员的未结事项。"
        if tid:
            seen.add(tid)
            reserved.add(tid)
        item = dict(source=source, key=key, threadId=tid, state=state, action=action,
                    reason=reason, turnId=row.get("lastTurnId") if row else None, **extra)
        if source == "team":
            item["round"] = by_key[key]["round"]
        if action in ("resume", "claim"):
            # Recheck the exact suggestion, including the pause set and round,
            # on reserve. Releasing an attempt also invalidates its old token.
            stamp = [root, sorted(set(pause)), item, stages[slot], row["status"],
                     prior.get(slot, {}).get("reservation")]
            item["token"] = sha256(json.dumps(stamp, sort_keys=True).encode()).hexdigest()
        items.append(item)

    pending = [t for t in tasks if t["state"] in ("working", "changes", "review")]
    # Resume an existing commitment before suggesting any fresh claim.
    suggestions = {(s["source"], s["key"], s["threadId"]): s
                   for s in recovery.plan(root, rows, requests, tasks, git)}
    for source, records in (("team", pending), ("inbox", requests)):
        for r in records:
            state = r["state"]
            if state == "queued":
                continue
            if source == "team":
                key = r["key"]
                tid = r["reviewer"] if state == "review" else r["owner"]
            else:
                key, tid = r["id"], r["threadId"]
            advice = suggestions.get((source, key, tid))
            if advice:
                action, reason = advice["action"], advice["reason"]
            else:
                action, reason = "wait", "成员正在工作，等待结果。"
            if source == "team" and state == "changes" and r["round"] >= 2 and action != "hold":
                action, reason = "review", "已连续退回两轮，由总管核查后再决定。"
            if source == "team" and state == "review" and (thread(r["owner"]) or {}).get("status") == "paused":
                action, reason = "hold", "原执行者已暂停，先核对暂停范围。"
            emit(source, key, tid, state, action, reason)

    for r in requests:
        if r["state"] != "queued":
            continue
        tid, key = r["threadId"], r["id"]
        notice = notices.get(tid, {}).get(key, {}).get("state")
        action, reason = availability(tid)
        if action == "claim":
            if not r.get("turnId") or r["turnId"] != thread(tid)["lastTurnId"]:
                action, reason = "review", "原轮次已变化，先核对委托范围。"
            elif notice in ("sending", "sent"):
                action, reason = "wait", "通知在途或刚发送，等待领取。"
            elif notice in ("failed", "stale"):
                reason = "通知失败或超时，核对后由原成员查收。"
            else:
                reason = "要求尚未领取，核对后由原成员查收。"
        emit("inbox", key, tid, "queued", action, reason, notice=notice)

    choices, deferred = {}, {}
    for t in tasks:
        if t["state"] != "queued":
            continue
        after, members, reviewer = t.get("after"), t["members"], t["reviewer"]
        attempt = active.get(("team", t["key"], ""))
        if attempt:
            emit("team", t["key"], attempt["member"], "queued", "wait", "已登记派工，等待领取。")
            continue
        if after and after not in by_key:
            action, reason = "review", "未找到本项目的前置任务。"
        elif after and by_key[after]["state"] != "accepted":
            action, reason = "wait", "等待前置任务验收。"
        elif (not isinstance(members, list) or not members or reviewer in members
              or root in members or not thread(reviewer) or t.get("owner")):
            action, reason = "review", "先核对候选成员和独立验收者。"
        else:
            options = {member: availability(member)[0] for member in members}
            choices[t["key"]] = [m for m in members if options[m] == "claim"]
            if choices[t["key"]] or "wait" in options.values():
                action, reason = "wait", "候选成员均无空闲名额。"
            else:
                action, reason = "hold", "候选成员已暂停、状态未知或工作树异常。"
        deferred[t["key"]] = action, reason

    assigned = _match(choices)
    for key, fallback in deferred.items():
        tid = assigned.get(key)
        emit("team", key, tid, "queued", *(availability(tid) if tid else fallback))

    for tid in sorted((index.keys() | git.keys()) - seen):
        row = thread(tid) or {}
        action, reason = availability(tid)
        if action != "claim":
            emit("thread", tid, tid, row.get("status", "unknown"), action, reason)
    return {"complete": not items and not paused, "items": items}


class ReservationConflict(RuntimeError):
    """The requested action is no longer current. Read a fresh plan."""


def _attempts(db, root):
    db.row_factory = sqlite3.Row
    return [dict(row) for row in db.execute("SELECT * FROM reservations WHERE root=?", (root,))]


def _snapshot(root, pause, paused, attempts, threads=None):
    requests = inbox.list_items(root, include_claimant=True)
    if threads is None:
        threads = read_threads(root)
    notices = {tid: wake.views(root, tid)
               for tid in {r["threadId"] for r in requests if r["state"] == "queued"}}
    tasks = team.list_items(root, root)
    git = {r["child"]: r for r in workspaces.entries(root) if r["child"]}
    return plan(root, threads, requests, tasks, git, notices,
                paused=paused, pause=pause, reservations=attempts)


def inspect(root, *, pause=(), paused=False, reserve=None, release=None):
    path = records.DIRECTORY / "patrol.sqlite3"
    if path.is_symlink():
        raise ValueError("巡检登记路径无效。")
    if release is not None:
        inbox._identifier(release)
        if not path.exists():
            raise ReservationConflict()
        with closing(sqlite3.connect(path)) as db, db:
            changed = db.execute("""UPDATE reservations SET released=1
                WHERE root=? AND reservation=? AND released=0""", (root, release))
            if changed.rowcount != 1:
                raise ReservationConflict()
        return {"released": release}

    if reserve is None:
        attempts = []
        if path.exists():
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                attempts = _attempts(db, root)
        return _snapshot(root, pause, paused, attempts)

    # Serialize the decision and ledger update, not the native API call. The
    # recipient still has to claim in the authoritative inbox/team database.
    threads = read_threads(root)
    path.parent.mkdir(exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS reservations (
            root TEXT NOT NULL, source TEXT NOT NULL, key TEXT NOT NULL, scope TEXT NOT NULL,
            member TEXT NOT NULL, turn TEXT NOT NULL, state TEXT NOT NULL, round INTEGER NOT NULL,
            reservation TEXT UNIQUE NOT NULL, released INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (root, source, key, scope))""")
        db.execute("BEGIN IMMEDIATE")
        result = _snapshot(root, pause, paused, _attempts(db, root), threads)
        matches = [i for i in result["items"] if i.get("token") == reserve]
        if len(matches) != 1:
            raise ReservationConflict()
        item = matches[0]
        slot = _slot(item["source"], item["key"], item["threadId"])
        handle = str(uuid4())
        db.execute("""INSERT OR REPLACE INTO reservations
            (root,source,key,scope,member,turn,state,round,reservation)
            VALUES(?,?,?,?,?,?,?,?,?)""",
                   (root, *slot, item["threadId"], item["turnId"], item["state"],
                    item.get("round", 0), handle))
        return {"reserved": dict(item, reservation=handle)}


def main(argv=None):
    parser = argparse.ArgumentParser(description="默认只读巡检。显式登记仅防重复，不发送消息或领取任务。")
    parser.add_argument("--paused", action="store_true", help="整个主对话保持暂停")
    parser.add_argument("--pause", action="append", default=[], metavar="ID", help="暂停指定成员，可重复")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--reserve", metavar="TOKEN", help="重新巡检并登记一项仍有效的派工建议")
    actions.add_argument("--release", metavar="ID", help="核实未送达或允许重试后解除指定登记")
    args = parser.parse_args(argv)
    try:
        root = inbox._identifier(os.environ.get("CODEX_THREAD_ID"))
        result = inspect(root, pause=args.pause, paused=args.paused,
                         reserve=args.reserve, release=args.release)
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, sqlite3.Error) as exc:
        # Avoid echoing request bodies, file paths or diagnostics to the caller.
        print(json.dumps({"complete": False, "items": [], "error": type(exc).__name__}))
        raise SystemExit(1) from None
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
