"""Stream a delivery outside SQLite's write transaction."""

import asyncio
import os
import shutil
import tempfile
from collections.abc import Callable
from hashlib import sha256
from pathlib import Path
from threading import Event
from typing import BinaryIO

from purin.agent.tools.workspace_files import open_workspace_file, relative_file
from purin.events.storage.repositories.material_files import DeliveryFile


def _copy(source: BinaryIO, dest: Path, stop: Event) -> str:
    info = os.fstat(source.fileno())
    if shutil.disk_usage(dest.parent).free < info.st_size + 256 * 1024 * 1024:
        raise ValueError("附件存储空间不足，请先释放磁盘空间")
    digest = sha256()
    with dest.open("xb") as out:
        while data := source.read(1024 * 1024):
            if stop.is_set():
                raise ValueError("已取消复制")
            if out.tell() + len(data) > info.st_size:
                raise ValueError("读取期间文件已变化")
            digest.update(data)
            out.write(data)
        if out.tell() != info.st_size or os.fstat(source.fileno()).st_mtime_ns != info.st_mtime_ns:
            raise ValueError("读取期间文件已变化")
    return digest.hexdigest()


async def copy_files[T](work: Callable[[Event], T]) -> T:
    # Do not remove staging directories under a running copy on cancellation.
    stop = Event()
    task = asyncio.create_task(asyncio.to_thread(work, stop))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        stop.set()
        await asyncio.gather(task, return_exceptions=True)
        raise


def snapshot(root: Path, paths: list[str], staging: Path, stop: Event) -> list[DeliveryFile]:
    result = []
    if root.resolve(strict=True) != root:
        raise ValueError("工作目录无效")
    for index, value in enumerate(paths):
        relative = relative_file(value)
        dest = staging / str(index)
        with open_workspace_file(root, relative) as stream:
            if os.fstat(stream.fileno()).st_nlink != 1:
                raise ValueError("附件不能是硬链接")
            digest = _copy(stream, dest, stop)
        result.append(DeliveryFile(relative.name, dest.stat().st_size, digest, dest))
    return result


def receive(root: Path, source: Path, name: str, digest: str, stop: Event) -> str:
    if root.resolve(strict=True) != root:
        raise ValueError("工作目录无效")
    directory = Path(tempfile.mkdtemp(prefix="material-", dir=root))
    target = directory / relative_file(name).name
    try:
        with source.open("rb") as stream:
            if _copy(stream, target, stop) != digest:
                raise ValueError("附件校验失败")
        return str(target.relative_to(root))
    except BaseException:
        shutil.rmtree(directory, ignore_errors=True)
        raise
