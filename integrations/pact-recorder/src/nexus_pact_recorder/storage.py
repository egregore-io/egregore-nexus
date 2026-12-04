# SPDX-License-Identifier: Apache-2.0
"""Private recording directories, crash-released ownership, and durable journals."""

from __future__ import annotations

import errno
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
from typing import Any

from .protocol import MAX_FRAME_BYTES, RecorderError, decode_json, encode_response, require

MAX_JOURNAL_BYTES = 3 * MAX_FRAME_BYTES


def sync_directory(path: Path) -> None:
    # Windows does not expose directory fsync through Python. Do not hide real I/O
    # failures on systems that support it.
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0))
    try:
        try:
            os.fsync(fd)
        except OSError as error:
            if error.errno not in (errno.EINVAL, errno.ENOTSUP):
                raise
    finally:
        os.close(fd)


def check_path(path: Path, *, directory: bool = False, private: bool = True) -> os.stat_result:
    info = path.lstat()
    require(not stat.S_ISLNK(info.st_mode), "unsafe_path")
    require(stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode), "unsafe_path")
    if not directory:
        require(info.st_nlink == 1, "unsafe_path")
    if private and os.name == "posix":
        require(info.st_uid == os.getuid() and not (info.st_mode & 0o077), "unsafe_path")
    return info


def check_ancestors(path: Path) -> None:
    for ancestor in reversed((path, *path.parents)):
        check_path(ancestor, directory=True, private=False)


def prepare_root(root: Path, *, create: bool) -> Path:
    root = Path(root)
    require(root.is_absolute() and ".." not in root.parts, "unsafe_path")
    for ancestor in reversed((root, *root.parents)):
        try:
            check_path(ancestor, directory=True, private=False)
        except FileNotFoundError:
            require(create, "missing_recording")
            ancestor.mkdir(mode=0o700)
            sync_directory(ancestor.parent)
    check_path(root, directory=True)
    return root


def read_json(path: Path, *, limit: int = MAX_JOURNAL_BYTES) -> Any:
    before = check_path(path)
    require(before.st_size <= limit, "corrupt_state")
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        opened = os.fstat(fd)
        require((opened.st_dev, opened.st_ino) == (before.st_dev, before.st_ino), "unsafe_path")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(limit + 1)
        return decode_json(raw, limit=limit)
    except RecorderError:
        raise RecorderError("corrupt_state") from None
    finally:
        os.close(fd)


def atomic_json(path: Path, value: Any) -> None:
    raw = encode_response(value, limit=MAX_JOURNAL_BYTES)
    check_path(path.parent, directory=True)
    if path.exists() or path.is_symlink():
        check_path(path)
    fd, temporary = tempfile.mkstemp(prefix=".write-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


class Ownership:
    """A portable OS-backed SQLite lock, never a timestamp lease.

    The uncommitted EXCLUSIVE transaction is held for the native writer's entire
    lifetime. Process death closes the descriptor and releases the kernel lock.
    It coordinates this integration only, not Lens or unrelated native writers.
    """

    def __init__(self, directory: Path):
        self.path = directory / "ownership.sqlite3"
        self.connection: sqlite3.Connection | None = None
        for suffix in ("", "-journal", "-wal", "-shm"):
            candidate = Path(str(self.path) + suffix)
            if candidate.exists() or candidate.is_symlink():
                check_path(candidate)
        try:
            # Create exclusively and privately before SQLite can create a file with
            # the process's potentially permissive umask.
            try:
                fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                check_path(self.path)
            else:
                os.close(fd)
                sync_directory(directory)
            self.connection = sqlite3.connect(self.path, timeout=0, isolation_level=None)
            self.connection.execute("BEGIN EXCLUSIVE")
            info = check_path(self.path)
            self.identity = (info.st_dev, info.st_ino)
        except sqlite3.Error:
            self.close()
            raise RecorderError("recording_locked", "Recording ownership is unavailable.") from None

    def check(self) -> None:
        require(self.connection is not None, "closed")
        info = check_path(self.path)
        require((info.st_dev, info.st_ino) == self.identity, "unsafe_path")

    def close(self) -> None:
        if self.connection is not None:
            connection, self.connection = self.connection, None
            connection.close()


class Journal:
    def __init__(self, directory: Path, binding: dict):
        self.directory = directory
        self.path = directory / "pending.json"
        self.binding = binding
        self.uncertain = False

    def read(self) -> dict | None:
        if not self.path.exists() and not self.path.is_symlink():
            return None
        value = read_json(self.path)
        require(type(value) is dict, "corrupt_state")
        return value

    def save(self, batch: dict, predecessor: dict | None) -> None:
        require(self.read() is None, "pending_conflict")
        try:
            atomic_json(self.path, {"version": 1, "binding": self.binding,
                                   "batch": batch, "predecessor": predecessor})
        except Exception:
            self.uncertain = True
            raise RecorderError("storage_failure", "Journal persistence is uncertain; reopen required.") from None

    def clear(self) -> None:
        pending = read_json(self.path)
        try:
            self.path.unlink()
            sync_directory(self.directory)
        except Exception:
            self.uncertain = True
            # Restore the exact journal after an uncertain directory sync. Even if
            # restoration also fails, this handle cannot accept another append.
            try:
                atomic_json(self.path, pending)
            except Exception:
                pass
            raise RecorderError("storage_failure", "Journal clearance is uncertain; reopen required.") from None
