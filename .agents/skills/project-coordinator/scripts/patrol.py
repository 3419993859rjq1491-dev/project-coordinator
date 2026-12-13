"""One read-only pass over this coordinator. No delivery or task transitions."""

import argparse
from collections import deque
import json
import os
import sqlite3

import inbox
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


def plan(root, threads, requests, tasks, git, notices, *, paused=False, pause=()):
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
    items, reserved, seen = [], set(), set()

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
        if paused or tid in pause:
            action, reason = "hold", "按用户要求保持暂停。"
        if action in ("resume", "claim") and tid in reserved:
            action, reason = "wait", "本轮先处理该成员的未结事项。"
        if tid:
            seen.add(tid)
            reserved.add(tid)
        items.append(dict(source=source, key=key, threadId=tid, state=state, action=action,
                          reason=reason, turnId=row.get("lastTurnId") if row else None, **extra))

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


def main(argv=None):
    parser = argparse.ArgumentParser(description="只读巡检本主对话一次，输出建议，不派工。")
    parser.add_argument("--paused", action="store_true", help="整个主对话保持暂停")
    parser.add_argument("--pause", action="append", default=[], metavar="ID", help="暂停指定成员，可重复")
    args = parser.parse_args(argv)
    try:
        root = inbox._identifier(os.environ.get("CODEX_THREAD_ID"))
        requests = inbox.list_items(root, include_claimant=True)
        notices = {tid: wake.views(root, tid)
                   for tid in {r["threadId"] for r in requests if r["state"] == "queued"}}
        tasks = team.list_items(root, root)
        git = {r["child"]: r for r in workspaces.entries(root) if r["child"]}
        result = plan(root, read_threads(root), requests, tasks, git, notices,
                      paused=args.paused, pause=args.pause)
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, sqlite3.Error) as exc:
        # Avoid echoing request bodies, file paths or diagnostics to the caller.
        print(json.dumps({"complete": False, "items": [], "error": type(exc).__name__}))
        raise SystemExit(1) from None
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
