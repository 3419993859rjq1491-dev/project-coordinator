"""Read-only recovery suggestions. No scheduling, Git commands or state changes."""

import argparse
import json
import os
import sqlite3
from uuid import UUID

import inbox
import patrol
import team
from threads import read_threads
import workspaces


def plan(root, threads, requests, tasks, git):
    """Only existing commitments. No new claims, dispatch handles, or live workers."""
    # Partial snapshots from older callers can omit the review round.
    tasks = [task if "round" in task else dict(task, round=0) for task in tasks]
    return patrol.decisions(root, threads, requests, tasks, git, {}, recovery_only=True)


def current(root, threads, requests, tasks, git):
    """Use authoritative task rounds and read the latest dispatch ledger."""
    return patrol.decisions(root, threads, requests, tasks, git, {}, recovery_only=True,
                            reservations=patrol.reservations(root))


def main(argv=None):
    parser = argparse.ArgumentParser(description="只读检查本主对话的未结任务，不会唤醒代理。")
    parser.parse_args(argv)
    root = os.environ.get("CODEX_THREAD_ID")
    try:
        if not root or str(UUID(root)) != root:
            raise ValueError("请在项目总管主对话中运行。")
        # A worker can close an item while the native thread scan is in flight.
        threads = read_threads(root)
        # The CLI must report unreadable databases, unlike optional panel views.
        requests = inbox.list_items(root, include_claimant=True)
        tasks = team.list_items(root, root)
        git = {r["child"]: r for r in workspaces.entries(root) if r["child"]}
        result = current(root, threads, requests, tasks, git)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
        parser.error(f"无法确认恢复状态。{exc}")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
