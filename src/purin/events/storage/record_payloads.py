"""Recoverable large record payloads. SQLite rows reference only fully written files."""

import errno
import os
import re
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

from purin.events.core.types import EventError

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


def payload_path(directory: Path, relative: str) -> Path:
    parts = relative.split("/")
    if len(parts) != 3 or any(not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", p) for p in parts):
        raise EventError("Invalid record payload path")
    path = directory.joinpath(*parts)
    for component in (*path.parents, path):
        if component.is_symlink() or component.is_junction():
            raise EventError("Record storage cannot contain symbolic links")
    return path


def _try_lock(file: BinaryIO) -> bool:
    # Keep other processes' recovery passes away from an active import. The OS
    # releases this lock even when the importer dies before committing its rows.
    try:
        if sys.platform == "win32":
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EAGAIN):
            raise
        return False
    return True


class PayloadAttempt:
    def __init__(self, root: Path, prefix: str) -> None:
        self.root = root
        self.prefix = prefix
        self.lock: BinaryIO | None = None

    @property
    def marker(self) -> Path:
        namespace, token = self.prefix.split("/")
        return payload_path(self.root, f"{namespace}/pending/{token}")

    @contextmanager
    def _guard(self) -> Iterator[None]:
        # Opening and retiring marker files must be serialized across processes.
        # Windows disallows unlinking an open file; POSIX would unlink the name
        # while another importer still owned the old inode.
        namespace, _ = self.prefix.split("/")
        guard = payload_path(self.root, f"{namespace}/pending/guard")
        guard.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with guard.open("a+b") as file:
            file.seek(0)
            while not _try_lock(file):
                time.sleep(0.01)
            yield

    def stage(self, payloads: dict[str, bytes]) -> None:
        with self._guard():
            self.lock = self.marker.open("x+b")
            try:
                if not _try_lock(self.lock):
                    raise OSError("Record payload staging is busy")
            except BaseException:
                self.release()
                raise
        # The manifest and its lock precede every payload. A crash leaves a
        # recoverable token even if no metadata reached the application database.
        self.lock.write(b"1")
        self.lock.flush()
        os.fsync(self.lock.fileno())
        self._folder().mkdir(mode=0o700, exist_ok=False)
        for name, raw in payloads.items():
            target = payload_path(self.root, f"{self.prefix}/{name}")
            with target.open("xb") as file:
                file.write(raw)
                file.flush()
                os.fsync(file.fileno())

    def _folder(self) -> Path:
        return payload_path(self.root, self.prefix + "/probe").parent

    def recover(self) -> bool:
        with self._guard():
            try:
                file = self.marker.open("r+b")
            except FileNotFoundError:
                return False
            try:
                if _try_lock(file):
                    self.lock = file
                    return True
            finally:
                if self.lock is None:
                    file.close()
            return False

    def release(self) -> None:
        if self.lock is not None:
            self.lock.close()
            self.lock = None

    def finish(self, referenced: set[str]) -> None:
        if self.lock is None:
            return
        folder = self._folder()
        try:
            if folder.exists():
                for entry in folder.iterdir():
                    if re.fullmatch(r"[0-9a-f]{64}\.json", entry.name):
                        relative = f"{self.prefix}/{entry.name}"
                        if relative not in referenced:
                            payload_path(self.root, relative).unlink(missing_ok=True)
                if not referenced:
                    folder.rmdir()
        except BaseException:
            self.release()
            raise
        with self._guard():
            self.release()
            self.marker.unlink(missing_ok=True)

    @classmethod
    def pending(cls, root: Path, namespace: str) -> Iterator["PayloadAttempt"]:
        folder = payload_path(root, f"{namespace}/pending/probe").parent
        if folder.exists():
            for entry in folder.iterdir():
                if re.fullmatch(r"[0-9a-f]{32}", entry.name):
                    attempt = cls(root, f"{namespace}/{entry.name}")
                    if attempt.marker.is_file():
                        yield attempt
