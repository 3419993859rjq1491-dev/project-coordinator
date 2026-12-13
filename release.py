"""Build a source folder and zip using a closed list of public files."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

import install


ROOT = Path(__file__).resolve().parent
TESTS = ("chat", "git_workspace", "inbox", "install", "panel_recovery", "patrol",
         "records", "recovery", "release", "team", "threads", "wake", "workspaces")
PUBLIC = (
    ".gitignore", ".gitattributes", ".github/workflows/tests.yml", "AGENTS.md",
    "README.md", "CHANGELOG.md", "install.py", "release.py", "package.json", "package-lock.json",
    *(f"{install.SKILL.as_posix()}/{name}" for name in (
        *install.REQUIRED, "agents/openai.yaml",
        *(f"tests/test_{name}.py" for name in TESTS),
        "tests/bridge.cjs", "tests/native-panel.cjs", "tests/panel.cjs",
    )),
)


def sources(root):
    files = {}
    for name in PUBLIC:
        path = root / name
        # Don't follow a redirected file or parent directory into another project.
        if path.resolve() != path or not path.is_file():
            raise ValueError(f"缺少发布文件或路径存在重定向 {name}")
        text = path.read_text(encoding="utf-8")
        locations = (root, Path.home())
        if (any(str(p) in text or p.as_posix() in text for p in locations if p.parent != p)
                or re.search(r"\b[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}\b",
                             text, re.I)
                or re.search(r"127\.0\.0\.1:\d+/[\w-]{24,}/", text)):
            raise ValueError(f"疑似包含本机路径、会话编号或面板地址，请检查 {name}")
        files[name] = text.encode("utf-8")
    version = json.loads(files["package.json"])["version"]
    lock = json.loads(files["package-lock.json"])
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-rc\.\d+)?", version) or lock["version"] != version:
        raise ValueError("请核对 package.json 和 package-lock.json 的版本号")
    return "project-coordinator-v" + version, files


def build(root, *, check=False):
    label, files = sources(root)
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / (label + ".zip")
        with ZipFile(archive, "w") as out:
            for name, content in sorted(files.items()):
                info = ZipInfo(f"{label}/{name}", date_time=(1980, 1, 1, 0, 0, 0))
                info.create_system = 3
                info.external_attr = 0o100644 << 16
                out.writestr(info, content, compress_type=ZIP_DEFLATED)
        with ZipFile(archive) as bundle:
            if (len(bundle.namelist()) != len(files) or
                    any(bundle.read(f"{label}/{k}") != v for k, v in files.items())):
                raise ValueError("压缩包与发布清单不符")
        payload = archive.read_bytes()
    digest = sha256(payload).hexdigest()
    if not check:
        dist = root / "dist"
        dist.mkdir(exist_ok=True)
        folder, zip_path = dist / label, dist / archive.name
        checksum = dist / (archive.name + ".sha256")
        if dist.resolve() != dist or any(os.path.lexists(p) for p in (folder, zip_path, checksum)):
            raise ValueError("发布位置已存在或重定向，请先核对并移走旧版本，或更新发布版本号")
        folder.mkdir()
        for name, content in files.items():
            path = folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as stream:
                stream.write(content)
        with zip_path.open("xb") as stream:
            stream.write(payload)
        with checksum.open("x", encoding="ascii", newline="\n") as stream:
            stream.write(f"{digest}  {archive.name}\n")
    return label, len(files), digest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="按发布清单生成源码目录、ZIP 和 SHA-256 校验文件。")
    parser.add_argument("--check", action="store_true", help="只校验，不生成 dist 文件")
    args = parser.parse_args()
    try:
        name, count, digest = build(ROOT, check=args.check)
    except (KeyError, OSError, ValueError) as exc:
        parser.error(str(exc))
    print(f"{'OK' if args.check else 'dist/'} {name} | {count} files | SHA-256 {digest}")
