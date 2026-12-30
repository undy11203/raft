from typing import Callable

import aiohttp
from aiohttp.payload import JsonPayload

from . import append_stream
from .messages import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)

class HttpPeerClient:
    peers: dict[int, str]
    timeout: aiohttp.ClientTimeout
    session: aiohttp.ClientSession | None

    def __init__(self, peers: dict[int, str], timeout: float):
        self.peers = peers
        self.frame_cache = append_stream.FrameCache()
        self.timeout = aiohttp.ClientTimeout(total=timeout)
        self.entries_timeout = aiohttp.ClientTimeout(total=max(timeout, 5.0))
        self.session: aiohttp.ClientSession | None = None
        self.data_session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        self.session = aiohttp.ClientSession(timeout=self.timeout)
        self.data_session = aiohttp.ClientSession(timeout=self.entries_timeout)

    async def close(self) -> None:
        if self.session is not None:
            await self.session.close()
        if self.data_session is not None:
            await self.data_session.close()

    async def request_vote(self, peer_id: int, req: RequestVoteRequest) -> RequestVoteResponse | None:
        return await self.call(peer_id, "/raft/request-vote", req, RequestVoteResponse)

    async def append_entries(self, peer_id: int, req: AppendEntriesRequest) -> AppendEntriesResponse | None:
        return await self.call(peer_id, "/raft/append-entries", req, AppendEntriesResponse)

    async def call[T](
        self, peer_id: int, path: str,
        req: RequestVoteRequest | AppendEntriesRequest, response: Callable[..., T],
    ) -> T | None:
        assert self.session is not None
        url = f"http://{self.peers[peer_id]}{path}"
        try:
            session = self.session
            headers = {}
            if isinstance(req, AppendEntriesRequest) and req.entries:
                assert self.data_session is not None
                session = self.data_session
                headers["Content-Type"] = append_stream.CONTENT_TYPE
                body = append_stream.encode(req, self.frame_cache)
            elif isinstance(req, AppendEntriesRequest):
                body = req.body
            else:
                body = JsonPayload(vars(req))
            async with session.post(url, data=body, headers=headers) as resp:
                if resp.status != 200:
                    return None
                return response(**await resp.json())
        except (aiohttp.ClientError, TimeoutError, ValueError, TypeError):
            return None
