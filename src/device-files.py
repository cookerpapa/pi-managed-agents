"""Runs only inside the disposable device mount. No credentials or network."""
import hashlib
import json
import os
import re
import stat
import sys
from itertools import islice

MAX = 256 << 20


def locate(path):
    parts = path.split("/")
    if any(not part or part.startswith(".") for part in parts):
        raise ValueError()
    parent = os.open(".", os.O_RDONLY | os.O_DIRECTORY)
    for part in parts[:-1]:
        child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        os.close(parent)
        parent = child
    return parent, parts[-1]


def source(path, limit):
    parent, name = locate(path)
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > limit:
        os.close(fd)
        raise ValueError()
    return os.fdopen(fd, "rb"), info.st_size


def discover():
    skills = []
    try:
        root = os.open("skills", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return skills
    for entry in islice(os.scandir(root), 128):
        name = entry.name
        if not re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", name):
            continue
        path = f"skills/{name}/SKILL.md"
        try:
            handle, _ = source(path, 32768)
            with handle:
                lines = handle.read(32769).decode().splitlines()
            if lines[:1] != ["---"]:
                continue
            # A small literal subset. Never evaluate YAML, scripts or plugin declarations.
            fields = dict(line.split(":", 1) for line in lines[1:lines.index("---", 1)] if ":" in line)
            desc = fields.get("description", "").strip().strip("'\"")
            if fields.get("name", "").strip().strip("'\"") == name and desc and desc.isprintable():
                skills.append(dict(name=name, description=desc[:160], path=path))
            if len(skills) == 12:
                break
        except (OSError, ValueError):
            continue
    return sorted(skills, key=lambda item: item["name"])


def copy(src, dst, left):
    digest = hashlib.sha256()
    while left:
        block = src.read(min(left, 256 << 10))
        if not block:
            raise EOFError()
        dst.write(block)
        digest.update(block)
        left -= len(block)
    return digest.hexdigest()


def main():
    action = sys.argv[1]
    if action == "discover":
        print(json.dumps(discover(), ensure_ascii=False))
    elif action == "upload":
        handle, size = source(sys.argv[2], MAX)
        with handle:
            print(size, file=sys.stderr, flush=True)
            copy(handle, sys.stdout.buffer, size)
    elif action == "download":
        folder, leaf = locate(sys.argv[2])
        size = int(sys.argv[3])
        if not 0 <= size <= MAX:
            raise ValueError()
        with os.fdopen(os.open(".", os.O_RDWR | os.O_TMPFILE, 0o600, dir_fd=folder), "wb") as dst:
            digest = copy(sys.stdin.buffer, dst, size)
            # The client sends this trailer only after validating the complete HTTP body.
            if sys.stdin.buffer.read(65) != digest.encode():
                raise ValueError()
            dst.flush()
            os.fsync(dst.fileno())
            os.link(f"/proc/self/fd/{dst.fileno()}", leaf, dst_dir_fd=folder, follow_symlinks=True)
            os.fsync(folder)


try:
    main()
except Exception:
    sys.exit(1)
