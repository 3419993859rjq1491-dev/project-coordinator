"""Plan, create and verify isolated checkouts for the project coordinator."""

import os
from pathlib import Path
import re
import subprocess


_SHA = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


def _git(repo, *args, timeout=20):
    # A shell opened by a Git tool can still point Git at a different index.
    env = os.environ.copy()
    for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
                "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE"):
        env.pop(key, None)
    env.update(GIT_TERMINAL_PROMPT="0", GIT_NO_LAZY_FETCH="1")
    try:
        result = subprocess.run(
            ["git", "--no-optional-locks", "-C", str(repo), *args], env=env,
            stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"无法运行 Git {args[0]}，请检查 Git 安装、仓库路径和响应时间。") from exc
    if result.returncode:
        error = result.stderr.decode("utf-8", "replace").strip()
        raise RuntimeError(f"Git {args[0]} 执行失败。{error[:500]}")
    return result.stdout.decode("utf-8", "surrogateescape").rstrip("\r\n")


def _repository(repo):
    if not repo or not Path(repo).is_dir():
        raise ValueError("指定的仓库目录不存在。")
    root = Path(repo).resolve()
    paths = _git(root, "rev-parse", "--show-toplevel", "--path-format=absolute",
                 "--git-common-dir").splitlines()
    if len(paths) != 2 or Path(paths[0]).resolve() != root:
        raise ValueError("请指定 Git 仓库的顶层工作目录。")
    return root, Path(paths[1]).resolve()


def _trees(repo):
    data = _git(repo, "worktree", "list", "--porcelain", "-z")
    for entry in data.split("\0\0"):
        if not entry:
            continue
        fields = {}
        for field in entry.split("\0"):
            key, _, value = field.partition(" ")
            fields[key] = value
        if not fields.get("worktree"):
            raise RuntimeError("无法解析 Git 工作树清单。")
        yield fields["worktree"], fields.get("branch")


def _check_available(repo, branch, path=None):
    if (not isinstance(branch, str) or not branch or branch.startswith("-")
            or branch == "@" or _git(repo, "check-ref-format", "--branch", branch) != branch):
        raise ValueError("请使用合法的分支名。")
    refs = _git(repo, "for-each-ref", "--format=%(refname)", "refs/heads").splitlines()
    for location, ref in _trees(repo):
        if path is not None and Path(location) == path:
            raise ValueError("该路径已登记为工作树。")
        if ref:
            refs.append(ref)
    target = os.path.normcase("refs/heads/" + branch + "/")
    for ref in refs:
        existing = os.path.normcase(ref + "/")
        if existing.startswith(target) or target.startswith(existing):
            raise ValueError("分支已存在、已被工作树占用或与现有分支名冲突。")


def _commit(repo, base):
    if not isinstance(base, str) or not base or base.startswith("-"):
        raise ValueError("请指定有效的起点提交。")
    try:
        return _git(repo, "rev-parse", "--verify", "--end-of-options", base + "^{commit}")
    except RuntimeError as exc:
        raise RuntimeError(f"无法确认起点，请检查仓库是否已有提交、基线是否有效。{exc}") from exc


def _changed(repo):
    # In porcelain v2 a rename/copy has a second NUL-delimited source path.
    rows = iter(_git(repo, "status", "--porcelain=v2", "-z", "--untracked-files=all").split("\0"))
    count = 0
    for row in rows:
        if row:
            count += 1
            if row.startswith("2 "):
                next(rows, None)
    return count


def plan(repo, branch, base="HEAD", *, path=None):
    """Read the source checkout and pin its selected baseline."""
    root, _ = _repository(repo)
    _check_available(root, branch, Path(path) if path else None)
    return {"repo": str(root), "branch": branch, "base": _commit(root, base),
            "dirty": bool(_changed(root))}


def create(repo, branch, base, path):
    """Create exactly the planned checkout. Never switch or reuse an existing one."""
    if not Path(path).is_absolute() or os.path.lexists(path):
        raise ValueError("工作树需要尚未占用的绝对路径。")
    root, _ = _repository(repo)
    if not isinstance(base, str) or not _SHA.fullmatch(base) or _commit(root, base) != base:
        raise ValueError("请使用已核实的完整起点提交编号。")
    _check_available(root, branch, Path(path))
    _git(root, "worktree", "add", "-b", branch, "--", str(path), base, timeout=180)


def inspect(repo, branch, base, path):
    """Read-only status. A changed identity must never qualify for task reuse."""
    result = {"status": "unknown", "changed": None, "ahead": None, "behind": None}
    try:
        target = Path(path)
        if not target.is_dir() or not Path(repo).is_dir():
            return dict(result, status="missing")
        if (not target.is_absolute() or not _SHA.fullmatch(base)
                or not (target / ".git").is_file()):
            return dict(result, status="mismatch")
        root, common = _repository(repo)
        ref = "refs/heads/" + branch
        if not any(Path(p) == target and b == ref for p, b in _trees(root)):
            return dict(result, status="mismatch")
        checkout, linked = _repository(target)
        if (checkout != target or linked != common
                or _git(checkout, "rev-parse", "--symbolic-full-name", "HEAD") != ref):
            return dict(result, status="mismatch")
        counts = _git(checkout, "rev-list", "--left-right", "--count", base + "...HEAD")
        behind, ahead = map(int, counts.split())
        changed = _changed(checkout)
        status = "mismatch" if behind else ("dirty" if changed else "ready")
        return dict(status=status, changed=changed, ahead=ahead, behind=behind)
    except (OSError, RuntimeError, TypeError, ValueError):
        return result
