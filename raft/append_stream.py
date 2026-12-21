"""One AppendEntries RPC, framed as a header and one JSON line per entry."""

import asyncio
import json
from collections.abc import AsyncIterator

from aiohttp import web

from .messages import AppendEntriesRequest, LogEntry, _dumps

CONTENT_TYPE = "application/x-ndjson"
CHUNK = 256 * 1024
MAX_STREAM_BYTES = 128 * 1024**2
MAX_LINE_BYTES = 16 * 1024**2 + 4096


async def encode(req: AppendEntriesRequest) -> AsyncIterator[bytes]:
    header = dict(term=req.term, leader_id=req.leader_id,
                  prev_log_index=req.prev_log_index, prev_log_term=req.prev_log_term,
                  leader_commit=req.leader_commit, count=len(req.entries))
    yield (_dumps(header) + "\n").encode()
    for i, entry in enumerate(req.entries):
        if i == len(req.frames):
            req.frames.append((_dumps(entry.to_wire()) + "\n").encode())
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


async def decode(request: web.Request) -> AppendEntriesRequest:
    records = _records(request)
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
    except (ValueError, TypeError, RecursionError) as exc:
        raise web.HTTPBadRequest(text="invalid AppendEntries stream") from exc
    finally:
        await records.aclose()
