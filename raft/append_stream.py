"""One AppendEntries RPC with a JSON header and one record per entry."""

import asyncio
import json
import os
import struct
import weakref
from collections import OrderedDict
from collections.abc import AsyncIterator

import zstandard as zstd
from aiohttp import web

from .messages import AppendEntriesRequest, LogEntry, _dumps

NDJSON = "application/x-ndjson"
FRAMED = "application/x-raft-frames-v1"
CONTENT_TYPE = NDJSON if os.getenv("RAFT_ZSTD") == "0" else FRAMED
COMPRESS_FROM = 64 * 1024
# Signed network-order length. Negative means a single Zstd frame.
_LENGTH = struct.Struct("!i")
CHUNK = 256 * 1024
MAX_STREAM_BYTES = 128 * 1024**2
MAX_LINE_BYTES = 16 * 1024**2 + 4096


def is_bulk(req: AppendEntriesRequest, threshold: int) -> bool:
    # Оцениваем размер JSON до возможного сжатия при отправке.
    size = 0
    for entry in req.entries:
        size += len(_dumps(entry.to_wire()).encode()) + 1
        if size >= threshold:
            return True
    return False


CACHE_BYTES = 16 * 1024**2
CACHE_ENTRIES = 256
CACHE_FROM = 64 * 1024


def _plain(raw: bytes) -> bytes:
    if CONTENT_TYPE == NDJSON:
        return raw + b"\n"
    return _LENGTH.pack(len(raw)) + raw


def _compress(raw: bytes) -> bytes:
    packed = zstd.ZstdCompressor(level=1, write_checksum=True).compress(raw)
    if len(packed) >= len(raw):
        return _plain(raw)
    return _LENGTH.pack(-len(packed)) + packed


async def _build(raw: bytes) -> bytes:
    if CONTENT_TYPE == FRAMED and len(raw) >= COMPRESS_FROM:
        return await asyncio.to_thread(_compress, raw)
    return _plain(raw)


class FrameCache:
    """Bounded cache for retries and overlapping tails of different RPCs."""

    def __init__(self, budget: int = CACHE_BYTES):
        self.budget = budget
        self.used = 0
        self._items: OrderedDict[int, tuple[weakref.ReferenceType[LogEntry], bytes]] = OrderedDict()
        self._locks: weakref.WeakValueDictionary[int, asyncio.Lock] = weakref.WeakValueDictionary()

    async def frame(self, entry: LogEntry) -> bytes:
        # Raft replaces conflicting entries, never edits them in place.
        # A log index alone would be unsafe after a leadership change.
        key = id(entry)
        async with self._locks.setdefault(key, asyncio.Lock()):
            item = self._items.get(key)
            if item is not None:
                if item[0]() is entry:
                    self._items.move_to_end(key)
                    return item[1]
                # The old object died and Python reused its id.
                self.used -= len(self._items.pop(key)[1])
            raw = _dumps(entry.to_wire()).encode()
            frame = await _build(raw)
            if len(raw) >= CACHE_FROM and len(frame) <= self.budget:
                while self.used + len(frame) > self.budget or len(self._items) >= CACHE_ENTRIES:
                    _, (_, old) = self._items.popitem(last=False)
                    self.used -= len(old)
                self._items[key] = (weakref.ref(entry), frame)
                self.used += len(frame)
            return frame


async def encode(req: AppendEntriesRequest,
                 cache: FrameCache | None = None) -> AsyncIterator[bytes | memoryview]:
    header = dict(term=req.term, leader_id=req.leader_id,
                  prev_log_index=req.prev_log_index, prev_log_term=req.prev_log_term,
                  leader_commit=req.leader_commit, count=len(req.entries))
    yield _plain(_dumps(header).encode())
    for i, entry in enumerate(req.entries):
        # The request still shares its frames even if the bounded cache evicts them.
        async with req.frame_lock:
            if i == len(req.frames):
                if cache is None:
                    data = await _build(_dumps(entry.to_wire()).encode())
                else:
                    data = await cache.frame(entry)
                req.frames.append(data)
        frame = memoryview(req.frames[i])
        for offset in range(0, len(frame), CHUNK):
            yield frame[offset:offset + CHUNK]
        await asyncio.sleep(0)


async def _records(request: web.Request) -> AsyncIterator[dict]:
    buf = bytearray()
    total = 0
    async for chunk in request.content.iter_chunked(CHUNK):
        total += len(chunk)
        if total > MAX_STREAM_BYTES:
            raise web.HTTPRequestEntityTooLarge(MAX_STREAM_BYTES, total)
        start = 0
        while start < len(chunk):
            end = chunk.find(b"\n", start)
            stop = len(chunk) if end < 0 else end
            buf.extend(chunk[start:stop])
            if len(buf) > MAX_LINE_BYTES:
                raise web.HTTPRequestEntityTooLarge(MAX_LINE_BYTES, len(buf))
            if end < 0:
                break
            obj = json.loads(buf)
            buf.clear()
            if not isinstance(obj, dict):
                raise ValueError("expected an object")
            yield obj
            start = end + 1
            await asyncio.sleep(0)
    if buf:
        raise ValueError("unterminated record")


def _unpack(data: bytes, size: int) -> bytes:
    raw = zstd.ZstdDecompressor().decompress(
        data, max_output_size=size, allow_extra_data=False,
    )
    if len(raw) != size:
        raise ValueError("invalid decompressed size")
    return raw


async def _framed_records(request: web.Request) -> AsyncIterator[dict]:
    total = 0
    while True:
        try:
            prefix = await request.content.readexactly(_LENGTH.size)
        except asyncio.IncompleteReadError as exc:
            if not exc.partial:
                return
            raise
        length, = _LENGTH.unpack(prefix)
        if not length:
            raise ValueError("empty record")
        if abs(length) > MAX_LINE_BYTES:
            raise web.HTTPRequestEntityTooLarge(MAX_LINE_BYTES, abs(length))
        data = await request.content.readexactly(abs(length))
        size = zstd.frame_content_size(data) if length < 0 else length
        if size <= 0:
            raise ValueError("missing frame size")
        if size > MAX_LINE_BYTES:
            raise web.HTTPRequestEntityTooLarge(MAX_LINE_BYTES, size)
        # Bound both wire payload and decoded records before decompression.
        total += max(size, len(data)) + 1
        if total > MAX_STREAM_BYTES:
            raise web.HTTPRequestEntityTooLarge(MAX_STREAM_BYTES, total)
        if length < 0:
            data = await asyncio.to_thread(_unpack, data, size)
        obj = json.loads(data)
        if not isinstance(obj, dict):
            raise ValueError("expected an object")
        yield obj
        await asyncio.sleep(0)


async def decode(request: web.Request) -> AppendEntriesRequest:
    records = _framed_records(request) if request.content_type == FRAMED else _records(request)
    try:
        header = await anext(records, None)
        fields = {"term", "leader_id", "prev_log_index", "prev_log_term", "leader_commit", "count"}
        if (not header or header.keys() != fields
                or any(type(v) is not int or v < 0 for v in header.values())):
            raise ValueError("invalid header")
        count = header.pop("count")
        if not count:
            raise ValueError("empty stream")
        entries = []
        async for record in records:
            if len(entries) >= count:
                raise ValueError("too many entries")
            item = LogEntry(**record)
            if type(item.term) is not int or not isinstance(item.command, (str, dict)):
                raise ValueError("invalid entry")
            entries.append(item)
        if len(entries) != count:
            raise ValueError("incomplete stream")
        return AppendEntriesRequest(**header, entries=entries)
    except (ValueError, TypeError, RecursionError, asyncio.IncompleteReadError, zstd.ZstdError) as exc:
        raise web.HTTPBadRequest(text="invalid AppendEntries stream") from exc
    finally:
        await records.aclose()
