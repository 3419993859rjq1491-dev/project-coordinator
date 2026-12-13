"""Read-only recovery suggestions. No scheduling, Git commands or state changes."""

import argparse
import json
import os
import sqlite3
from uuid import UUID

import inbox
import team
from threads import read_threads
import workspaces


def _descendant(index, root, child):
    # A task may belong to a grandchild. Never use a saved or orphaned row as
    # evidence that the intended recipient can still be reached in this project.
    seen = set()
    current = child
    while current != root:
        row = index.get(current)
        if not row or current in seen or row.get("savedOnly"):
            return None
        seen.add(current)
        current = row.get("parent")
    return index.get(child) if seen else None


def _bad_snapshot(git, tid):
    if tid not in git:
        return False
    snapshot = git[tid]
    return not isinstance(snapshot, dict) or snapshot.get("status") not in workspaces.USABLE


def plan(root, threads, requests, tasks, git):
    """Project unresolved records onto the latest native turn, never its age."""
    index = {}
    for row in threads:
        tid = row.get("id")
        if tid and row.get("root", root) == root:
            # A conflicting snapshot cannot establish which turn has ended.
            index[tid] = row if tid not in index else None
    items = []

    def suggest(child, source, key, reason, review=None, owner=None):
        row = _descendant(index, root, child)
        turn = row.get("lastTurnId") if row else None
        if not isinstance(turn, str) or not turn.strip():
            turn = None
        status = row.get("status") if row else None
        if status == "paused":
            action, reason = "hold", "任务已暂停，等待明确恢复指令。"
        elif review:
            action, reason = "review", review
        elif not row:
            action, reason = "hold", "无法在当前项目确认原子对话。"
        elif status == "running":
            return
        elif status not in ("done", "blocked") or row.get("canReply") is not True or not turn:
            action, reason = "hold", "无法确认最新轮次已结束，暂不续办。"
        elif owner and not _descendant(index, root, owner):
            action, reason = "hold", "无法在当前项目确认原执行者，请核对交付来源。"
        elif any(_bad_snapshot(git, tid) for tid in (child, owner) if tid):
            action, reason = "hold", "工作树快照异常，请先核对分支与路径。"
        else:
            action = "resume"
        items.append(dict(threadId=child, source=source, key=key, action=action,
                          reason=reason, turnId=turn or None))

    accepted_owners = {t.get("owner") for t in tasks
                       if t.get("root", root) == root and t.get("state") == "accepted"}
    for request in requests:
        state = request.get("state")
        if request.get("root", root) != root or state not in ("received", "blocked"):
            continue
        child = request.get("threadId")
        claimant = request.get("claimant")
        review = None
        if state == "blocked":
            review = "追加要求已标记需跟进，请核对阻塞原因。"
        elif claimant == root:
            review = "主对话已领取，请由总管核实并回执。"
        elif not child or claimant != child:
            review = "领取人与原子任务不符，请核对领取权。"
        reason = ("该成员已有通过验收的任务，请先核实本要求，已完成则只补回执。"
                  if child in accepted_owners else "原领取者已结束本轮，请核实进度后继续并回执。")
        suggest(child, "inbox", request["id"], reason, review)

    for task in tasks:
        state = task.get("state")
        if task.get("root", root) != root or state not in ("working", "changes", "review"):
            continue
        owner, reviewer = task.get("owner"), task.get("reviewer")
        members = task.get("members")
        review = None
        if (not owner or not reviewer or root in (owner, reviewer)
                or not isinstance(members, list) or owner not in members or reviewer in members):
            review = "任务分工异常，请核对原执行者和独立验收者。"
        child = reviewer if state == "review" else owner
        reason = {"working": "原执行者已结束本轮，请核实未交付工作。",
                  "changes": "任务已退回，请原执行者核对意见后返工。",
                  "review": "任务待验收，请原验收者核对最新提交。"}[state]
        suggest(child, "team", task["key"], reason, review, owner)
    return items


def main(argv=None):
    parser = argparse.ArgumentParser(description="只读检查本主对话的未结任务，不会唤醒代理。")
    parser.parse_args(argv)
    root = os.environ.get("CODEX_THREAD_ID")
    try:
        if not root or str(UUID(root)) != root:
            raise ValueError("请在项目总管主对话中运行。")
        # The CLI must report unreadable databases, unlike optional panel views.
        requests = inbox.list_items(root, include_claimant=True)
        tasks = team.list_items(root, root)
        git = {r["child"]: r for r in workspaces.entries(root) if r["child"]}
        result = plan(root, read_threads(root), requests, tasks, git)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
        parser.error(f"无法确认恢复状态。{exc}")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
