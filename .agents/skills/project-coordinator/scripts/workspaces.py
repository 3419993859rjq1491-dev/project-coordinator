"""Manage independent Git tasks from the coordinator CLI. The panel only calls views()."""

import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from uuid import UUID

import git_workspace
import records
from threads import read_threads

MANAGED = Path.home() / ".codex" / "worktrees"
USABLE = {"ready", "dirty"}


def _id(value):
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("请在项目总管主对话中使用完整的对话 ID。")
    return value


def _path():
    path = records.DIRECTORY / "worktrees.sqlite3"
    if path.is_symlink():
        raise ValueError("工作树登记文件路径无效。")
    return path


@contextmanager
def _write():
    path = _path()
    path.parent.mkdir(exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS worktrees (
            root TEXT NOT NULL, task TEXT NOT NULL, child TEXT,
            repo TEXT NOT NULL, branch TEXT NOT NULL, base TEXT NOT NULL, path TEXT NOT NULL,
            established INTEGER NOT NULL DEFAULT 0, checked INTEGER, status TEXT,
            changed INTEGER, ahead INTEGER, behind INTEGER,
            PRIMARY KEY(root, task), UNIQUE(root, child))""")
        yield db


def entries(root):
    """Return only coordinator-owned snapshots. Never resolve their paths in the panel."""
    _id(root)
    path = _path()
    if not path.exists():
        return []
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='worktrees'").fetchone():
            return []
        return [dict(row) for row in db.execute(
            "SELECT task,child,repo,branch,base,path,established,checked,status,changed,ahead,behind "
            "FROM worktrees WHERE root=? ORDER BY task", (root,))]


def checked_views(root):
    """Strip internal fields while allowing recovery callers to detect read errors."""
    return {row["child"]: {k: v for k, v in row.items() if k not in ("task", "child", "established")}
            for row in entries(root) if row["child"] and row["checked"]}


def views(root):
    try:
        return checked_views(root)
    except (OSError, sqlite3.Error, ValueError):
        # Git metadata is optional. Preserve access to conversations and the inbox.
        return {}


def _target(root, task, repo):
    _id(root)
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,47}", task):
        raise ValueError("请用 1 到 48 位小写英文、数字、下划线或短横线作任务名，首位为字母或数字。")
    if not Path(repo).is_absolute():
        raise ValueError("请传入目标仓库的绝对路径。")
    source = Path(repo).resolve()
    if not source.name:
        raise ValueError("不能用磁盘根目录作为仓库名。")
    key = sha256(f"{root}/{task}".encode()).hexdigest()[:12]
    dest = MANAGED / f"{task}-{key}" / source.name
    if (dest.resolve() != dest or dest.is_symlink() or dest.parent.is_symlink()
            or source in dest.parents or source == dest):
        raise ValueError("工作树目标路径有重定向或位于源仓库内，请核对路径。")
    return str(source), str(dest)


def _get(db, root, task):
    row = db.execute("SELECT * FROM worktrees WHERE root=? AND task=?", (root, task)).fetchone()
    return dict(row) if row else None


def _check(db, row, child=None, *, created=False):
    result = git_workspace.inspect(row["repo"], row["branch"], row["base"], row["path"])
    row.update(result, checked=int(time.time()))
    if created or row["status"] in USABLE:
        row["established"] = 1
    if child and row["status"] in USABLE:
        row["child"] = child
    db.execute("""UPDATE worktrees SET child=:child, established=:established, checked=:checked, status=:status,
        changed=:changed, ahead=:ahead, behind=:behind WHERE root=:root AND task=:task""", row)
    return row


def prepare(root, task, repo, branch=None, base=None, *, preview=False):
    """Reserve a stable location before add. Retrying never replaces a checked tree."""
    repo, path = _target(root, task, repo)
    if preview:
        if any(row["task"] == task for row in entries(root)):
            raise ValueError("任务已登记，请使用 check 核对，或为新的独立任务取另一个名字。")
        if os.path.lexists(path):
            raise ValueError("工作树路径已被占用，请核实已有任务。")
        plan = git_workspace.plan(repo, branch or "codex/" + task, base or "HEAD", path=path)
        return {**plan, "path": path, "task": task}
    with _write() as db:
        row = _get(db, root, task)
        if row:
            if (row["repo"] != repo or row["path"] != path
                    or branch is not None and row["branch"] != branch
                    or base is not None and row["base"] != base):
                raise ValueError("该任务已有仓库、分支和起点。请用 list 核对，返工沿用原任务。")
            if row["established"] or os.path.lexists(path):
                return {**_check(db, row), "created": False}
            # An interrupted reservation with no checkout can retry at its original SHA.
            branch, base = row["branch"], row["base"]
        if os.path.lexists(path):
            raise ValueError("工作树路径已被占用，请核实已有任务。")
        plan = git_workspace.plan(repo, branch or "codex/" + task, base or "HEAD", path=path)
        if not row:
            db.execute("INSERT INTO worktrees(root,task,repo,branch,base,path) VALUES(?,?,?,?,?,?)",
                       (root, task, repo, plan["branch"], plan["base"], path))
    # Keep the reservation if checkout is interrupted or verification fails.
    git_workspace.create(repo, plan["branch"], plan["base"], path)
    with _write() as db:
        row = _check(db, _get(db, root, task), created=True)
        return {**row, "created": True, "sourceDirty": plan["dirty"]}


def refresh(root, task, repo, child=None):
    """Bind only a verified descendant. A failed check still updates its old badge."""
    repo, path = _target(root, task, repo)
    if child is not None:
        if _id(child) == root or not any(t["id"] == child for t in read_threads(root)):
            raise ValueError("未找到本主对话下的这个子任务。")
    with _write() as db:
        row = _get(db, root, task)
        if not row or row["repo"] != repo or row["path"] != path:
            raise ValueError("任务与指定仓库或工作树位置不符，请先用 list 核对。")
        if child:
            other = db.execute("SELECT task FROM worktrees WHERE root=? AND child=?",
                               (root, child)).fetchone()
            if row["child"] not in (None, child) or (other and other["task"] != task):
                raise ValueError("该工作树或子对话已有其他分工。改派前先核对原任务并解除关联。")
        return _check(db, row, child)


def unbind(root, task, child):
    """Reassign without modifying Git, the task reservation, or its worktree."""
    with _write() as db:
        result = db.execute("UPDATE worktrees SET child=NULL WHERE root=? AND task=? AND child=?",
                            (_id(root), task, _id(child)))
        if not result.rowcount:
            raise ValueError("找不到匹配的任务和子对话关联。")
    return {"task": task, "unbound": child}


def main(argv=None):
    parser = argparse.ArgumentParser(description="按当前主对话登记独立开发任务的 Git 工作树。")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("list", help="查看已登记的任务和上次核对结果")
    for action, help_text in (("plan", "预检新任务，不修改仓库或登记"),
                              ("prepare", "为新任务创建工作树，已有任务只核对"),
                              ("bind", "核对子对话并关联工作树"),
                              ("check", "核对指定任务并保存状态"),
                              ("unbind", "仅解除任务与子对话的关联")):
        cmd = commands.add_parser(action, help=help_text)
        cmd.add_argument("--task", required=True)
        if action != "unbind":
            cmd.add_argument("--repo", required=True)
        if action in ("plan", "prepare"):
            cmd.add_argument("--branch")
            cmd.add_argument("--base", help="基线，返工时省略或传原完整提交号")
        if action in ("bind", "unbind"):
            cmd.add_argument("--child", required=True)
    args = parser.parse_args(argv)
    try:
        root = _id(os.environ.get("CODEX_THREAD_ID"))
        if args.action == "list":
            result = entries(root)
        elif args.action in ("plan", "prepare"):
            result = prepare(root, args.task, args.repo, args.branch, args.base,
                             preview=args.action == "plan")
        elif args.action == "unbind":
            result = unbind(root, args.task, args.child)
        else:
            result = refresh(root, args.task, args.repo, getattr(args, "child", None))
    except (OSError, RuntimeError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False))
    if args.action in ("prepare", "bind", "check") and result["status"] not in USABLE:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
