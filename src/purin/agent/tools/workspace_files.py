"""Shared path validation for explicit workspace file deliveries."""

import os
import stat
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path, PureWindowsPath
from typing import BinaryIO


def relative_file(value: str) -> Path:
    portable = PureWindowsPath(value)
    if (
        portable.drive
        or portable.root
        or not portable.parts
        or ".." in portable.parts
        or any(
            PureWindowsPath(p).is_reserved()
            or p.endswith((" ", "."))
            or any(ord(c) < 32 or c in '<>:"|?*' for c in p)
            for p in portable.parts
        )
    ):
        raise ValueError("请选择工作目录内的普通文件")
    if len(portable.name.encode("utf-8")) > 255:
        raise ValueError("附件文件名过长")
    return Path(*portable.parts)


@contextmanager
def open_workspace_file(root: Path, relative: Path) -> Iterator[BinaryIO]:
    """Only yield a regular file reached through the caller's workspace."""
    path = root / relative
    # Open each POSIX component relative to an already-open directory to prevent link swaps.
    with ExitStack() as stack:
        if os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW"):
            directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | os.O_NOFOLLOW
            fd = os.open(root, directory_flags)
            stack.callback(os.close, fd)
            for part in relative.parts[:-1]:
                fd = os.open(part, directory_flags, dir_fd=fd)
                stack.callback(os.close, fd)
            file_flags = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0)
            fd = os.open(relative.name, file_flags, dir_fd=fd)
            stream = stack.enter_context(os.fdopen(fd, "rb"))
        else:
            if path.resolve(strict=True) != path or not path.is_file():
                raise ValueError("请选择工作目录内的普通文件")
            stream = stack.enter_context(path.open("rb"))
            if path.resolve(strict=True) != path or not os.path.samestat(
                path.stat(), os.fstat(stream.fileno())
            ):
                raise ValueError("附件路径已变化，请重试")
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("附件必须是普通文件")
        yield stream
