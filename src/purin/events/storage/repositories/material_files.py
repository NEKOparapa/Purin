"""File-backed, immutable deliveries. SQLite stores access and metadata, never large blobs."""

import os
import re
import tempfile
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

if TYPE_CHECKING:
    from purin.events.storage.sqlite import SQLiteStore


@dataclass(frozen=True, slots=True)
class DeliveryFile:
    name: str
    size: int
    sha256: str
    staged: Path


class MaterialFiles:
    def __init__(self, store: "SQLiteStore") -> None:
        self.store = store
        self.db = store._connection
        self._temp: tempfile.TemporaryDirectory[str] | None = None

    def close(self) -> None:
        if self._temp is not None:
            self._temp.cleanup()
            self._temp = None

    @property
    def root(self) -> Path:
        path = self.store._database_path
        if path is not None:
            return path.with_name(path.name + ".material-files")
        if self._temp is None:
            self._temp = tempfile.TemporaryDirectory(prefix="purin-materials-")
        return Path(self._temp.name)

    def path(self, digest: str) -> Path:
        if not re.fullmatch("[0-9a-f]{64}", digest):
            raise LookupError
        path = self.root / (digest + ".blob")
        if path.resolve() != path:
            raise LookupError
        return path

    def replace(self, key: str, items: list[DeliveryFile]) -> None:
        # Only the short rename and metadata swap run inside the caller's write transaction.
        self.db.execute("DELETE FROM material_files WHERE material_id=?", (key,))
        for i, item in enumerate(items):
            target = self.path(item.sha256)
            if not target.exists() or target.stat().st_size != item.size:
                os.replace(item.staged, target)
            self.db.execute(
                "INSERT INTO material_files(id,material_id,position,name,size,sha256) "
                "VALUES (?,?,?,?,?,?)",
                (uuid4().hex, key, i, item.name, item.size, item.sha256),
            )

    def metadata(self, key: str) -> list[dict[str, Any]]:
        return [
            dict(row)
            for row in self.db.execute(
                "SELECT id,name,size,sha256 FROM material_files "
                "WHERE material_id=? ORDER BY position",
                (key,),
            )
        ]

    def collect(self) -> None:
        # Keep a digest while *any* delivery references it. Serialize against replace().
        if self.db.in_transaction or (not self.store._database_path and self._temp is None):
            return
        if not self.root.is_dir() or self.root.resolve() != self.root:
            return
        with self.store._transaction():
            self.db.execute(
                "DELETE FROM material_files WHERE material_id IN "
                "(SELECT id FROM user_materials WHERE expires_at<=?)",
                (self.store.now_utc().timestamp(),),
            )
            for path in self.root.glob("*.blob"):
                if (
                    re.fullmatch("[0-9a-f]{64}", path.stem)
                    and not self.db.execute(
                        "SELECT 1 FROM material_files WHERE sha256=? LIMIT 1", (path.stem,)
                    ).fetchone()
                ):
                    # On Windows a download may still have it open. Retry on the next sweep.
                    with suppress(OSError):
                        path.unlink()
