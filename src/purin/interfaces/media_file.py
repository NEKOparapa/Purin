"""Immutable shared media files, named by content digest."""

import hashlib
import json
import os
import tempfile
from io import BytesIO
from pathlib import Path

from PIL import Image

MAX_IMAGE_BYTES = 4 * 1024 * 1024


def validate_jpeg(data: bytes) -> None:
    try:
        with Image.open(BytesIO(data), formats=["JPEG"]) as image:
            if image.width * image.height > 12_000_000:
                raise ValueError("Screenshot too large")
            image.load()
    except (OSError, Image.DecompressionBombError) as exc:
        raise ValueError("Invalid JPEG") from exc


def desktop_frame_directory(
    root: Path, user_id: str, device_id: str, correlation_id: str
) -> Path:
    # Each dwell owns its files. A rejected upload can be removed without deleting
    # a visually identical frame from another visit or user.
    scope = json.dumps([user_id, device_id, correlation_id]).encode()
    return root / "perceptions" / hashlib.sha256(scope).hexdigest()


def save_media(directory: Path, data: bytes, suffix: str) -> str:
    digest = hashlib.sha256(data).hexdigest()
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / (digest + suffix)

    def intact() -> bool:
        try:
            with target.open("rb") as source:
                return hashlib.file_digest(source, "sha256").hexdigest() == digest
        except FileNotFoundError:
            return False

    # On Windows an ASR reader may hold the destination open. Identical retries
    # need no replacement and must still return the original receipt.
    if intact():
        return digest
    # All writers use content-addressed, immutable names; atomic replacement also
    # repairs a damaged local copy when the device retries the original segment.
    descriptor, temporary = tempfile.mkstemp(prefix=".upload-", dir=directory)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
        try:
            os.replace(temporary, target)
        except PermissionError:
            if not intact():
                raise
    finally:
        Path(temporary).unlink(missing_ok=True)
    return digest
