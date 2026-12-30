"""Bounded, temporary portable MCP file ingress; no public download endpoint."""

import base64
import binascii
import hashlib
import secrets
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, BinaryIO

MAX_UPLOAD_BYTES = 512_000_000
MAX_CHUNK_BYTES = 1024 * 1024
MAX_STAGED_FILES = 16
STAGE_IDLE_SECONDS = 15 * 60


class StageError(ValueError):
    def __init__(self, code: str, **detail: Any):
        super().__init__(code)
        self.payload = {"error": code, **detail}


def decode_chunk(data_base64: str) -> bytes:
    """Bound allocation before decoding a portable MCP file chunk."""
    if len(data_base64) > 4 * ((MAX_CHUNK_BYTES + 2) // 3):
        raise StageError("chunk_too_large", max_chunk_bytes=MAX_CHUNK_BYTES)
    try:
        data = base64.b64decode(data_base64, validate=True)
    except (ValueError, binascii.Error):
        raise StageError("invalid_base64") from None
    if len(data) > MAX_CHUNK_BYTES:
        raise StageError("chunk_too_large", max_chunk_bytes=MAX_CHUNK_BYTES)
    return data


@dataclass
class StagedFile:
    stream: BinaryIO
    size: int = 0
    digest: Any = field(default_factory=hashlib.sha256)
    touched: float = field(default_factory=time.monotonic)


class StageStore:
    """Process-local ingress, with aggregate disk and entry limits.

    References are opaque random capabilities usable only through the
    authenticated MCP service. Files are anonymous temporary files, never
    named according to caller input. An active upload retains its quota until
    completion. Expiration is checked whenever a staging operation occurs.
    """

    def __init__(self, *, byte_limit: int = MAX_UPLOAD_BYTES,
                 max_files: int = MAX_STAGED_FILES,
                 idle_seconds: float = STAGE_IDLE_SECONDS):
        self.byte_limit = byte_limit
        self.max_files = max_files
        self.idle_seconds = idle_seconds
        self._entries: dict[str, StagedFile] = {}
        self._lock = threading.RLock()
        self._bytes = 0
        self._active = 0

    def _expire(self):
        now = time.monotonic()
        for ref, item in list(self._entries.items()):
            if now - item.touched >= self.idle_seconds:
                self._discard(ref)

    def _discard(self, ref: str):
        item = self._entries.pop(ref)
        self._bytes -= item.size
        item.stream.close()

    def append(self, data_base64: str, file_ref: str | None, offset: int) -> dict:
        if offset < 0:
            raise StageError("invalid_offset")
        data = decode_chunk(data_base64)
        with self._lock:
            self._expire()
            if file_ref is None:
                if offset != 0:
                    raise StageError("offset_mismatch", next_offset=0)
                if len(self._entries) + self._active >= self.max_files:
                    raise StageError("resource_limit", detail="too many staged files")
                if self._bytes + len(data) > self.byte_limit:
                    raise StageError("resource_limit", detail="staging byte quota exceeded")
                file_ref = secrets.token_urlsafe(24)
                try:
                    self._entries[file_ref] = StagedFile(tempfile.TemporaryFile(mode="w+b"))
                except OSError:
                    raise StageError("resource_limit", detail="temporary storage unavailable") from None
            item = self._entries.get(file_ref)
            if item is None:
                raise StageError("STAGED_FILE_NOT_FOUND")
            if offset != item.size:
                raise StageError("offset_mismatch", next_offset=item.size)
            if item.size + len(data) > MAX_UPLOAD_BYTES:
                raise StageError("file_too_large")
            if self._bytes + len(data) > self.byte_limit:
                raise StageError("resource_limit", detail="staging byte quota exceeded")
            try:
                item.stream.seek(item.size)
                if item.stream.write(data) != len(data):
                    raise OSError("short write")
                item.stream.flush()
            except OSError:
                # A failed write may have changed the backing file. Never
                # keep a reference whose digest no longer proves its contents.
                self._discard(file_ref)
                raise StageError("resource_limit", detail="temporary storage write failed") from None
            item.size += len(data)
            self._bytes += len(data)
            item.digest.update(data)
            item.touched = time.monotonic()
            return {
                "file_ref": file_ref, "next_offset": item.size,
                "sha256": item.digest.hexdigest(),
                "max_chunk_bytes": MAX_CHUNK_BYTES,
                "idle_seconds": self.idle_seconds,
            }

    @contextmanager
    def consume(self, ref: str, expected_size: int, expected_sha256: str):
        with self._lock:
            self._expire()
            item = self._entries.get(ref)
            if item is None:
                raise StageError("STAGED_FILE_NOT_FOUND")
            if item.size != expected_size or item.digest.hexdigest() != expected_sha256:
                raise StageError("CONTENT_MISMATCH")
            del self._entries[ref]
            self._active += 1
        try:
            item.stream.seek(0)
            yield item
        finally:
            with self._lock:
                self._active -= 1
                self._bytes -= item.size
            item.stream.close()

    def discard(self, ref: str) -> bool:
        with self._lock:
            self._expire()
            if ref not in self._entries:
                return False
            self._discard(ref)
            return True
