"""Configure the project coordinator in this checkout only. Python 3.10+."""

import argparse
import json
import os
from pathlib import Path
import shutil
import stat
import sys

try:
    import tomllib
except ImportError:  # Python 3.10
    tomllib = None


ROOT = Path(__file__).resolve().parent
SKILL = Path(".agents/skills/project-coordinator")
SCRIPTS = ("sidebar", "overview", "threads", "chat", "records", "inbox", "team",
           "wake", "recovery", "progress", "patrol", "workspaces", "git_workspace")
REQUIRED = ("SKILL.md", "assets/overview.html", "assets/bridge.js",
            *(f"scripts/{name}.py" for name in SCRIPTS))
SERVER = "project_coordinator"
CODEX = "codex.exe" if os.name == "nt" else "codex"


def settings():
    # Keep a virtual environment's Python path, even when it is a symlink.
    return {
        "command": os.path.abspath(sys.executable),
        "cwd": str(ROOT),
        "args": ["-B", "-X", "utf8", "-u", (SKILL / "scripts/sidebar.py").as_posix()],
        "startup_timeout_sec": 10,
        "tool_timeout_sec": 35,
    }


def snippet(values):
    # Strings, string arrays and integers in this block share JSON's escaping
    # rules with TOML basic strings, except that TOML also requires escaping DEL.
    lines = [f"[mcp_servers.{SERVER}]"]
    for key, value in values.items():
        encoded = json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")
        lines.append(f"{key} = {encoded}")
    return "\n".join(lines) + "\n"


def matches(text, values):
    if tomllib is None:
        return text.strip() == snippet(values).strip()
    try:
        return tomllib.loads(text)["mcp_servers"][SERVER] == values
    except (ValueError, KeyError, TypeError, RecursionError):
        return False


def check_location(path, *, directory):
    """Refuse links, Windows junctions and unexpected file types."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if (not expected(info.st_mode)
            or os.name == "nt" and info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ValueError(f"请核对路径类型或重定向，已停止操作：{path}")


def configure(values, check):
    folder = ROOT / ".codex"
    path = folder / "config.toml"
    if not check:
        folder.mkdir(exist_ok=True)
    check_location(folder, directory=True)
    check_location(path, directory=False)
    if path.exists():
        try:
            text = path.read_text(encoding="utf-8-sig")
        except UnicodeDecodeError:
            raise ValueError(f"已有配置不是有效的 UTF-8，已保留 {path}。"
                             "请用 python install.py --print 查看配置片段并手工合并。") from None
        if not matches(text, values):
            raise ValueError(f"无法确认已有配置与当前环境一致，已保留 {path}。"
                             "请用 python install.py --print 查看配置片段并手工合并。")
        print(f"项目配置已匹配，未改动 {path}")
    elif check:
        raise ValueError(f"尚未创建 {path}。请运行 python install.py。")
    else:
        # Exclusive creation also protects a file created after the check.
        with path.open("x", encoding="utf-8", newline="\n") as stream:
            stream.write(snippet(values))
        print(f"已创建 {path}。请用 Codex 桌面端打开或重新加载此工作区。")


def main(argv=None):
    parser = argparse.ArgumentParser(description="为当前项目配置本机 Codex 项目总管侧栏。")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="只读检查环境与配置")
    mode.add_argument("--print", dest="show", action="store_true", help="仅输出 TOML 配置片段")
    args = parser.parse_args(argv)
    try:
        if sys.version_info < (3, 10) or not sys.executable:
            raise ValueError("需要可独立运行的 Python 3.10 或更新版本。")
        values = settings()
        if args.show:
            print(snippet(values), end="")
            return 0
        missing = [name for name in REQUIRED if not (ROOT / SKILL / name).is_file()]
        if missing:
            raise ValueError(f"项目文件不完整，请检查 {SKILL} 下的文件：" + "、".join(missing))
        cli = shutil.which(CODEX)
        print(f"Python {sys.version.split()[0]}  {values['command']}")
        if cli:
            print(f"Codex CLI  {cli}")
        else:
            print(f"PATH 中未找到 {CODEX}，请先安装 Codex CLI 或调整 PATH。", file=sys.stderr)
        if not shutil.which("git"):
            print("未找到 Git，无法使用独立工作树。", file=sys.stderr)
        configure(values, args.check)
        return 1 if args.check and not cli else 0
    except (OSError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
