import asyncio
import json
import re
from dataclasses import dataclass
from enum import StrEnum
from functools import cached_property
from typing import Any

from aiohttp.payload import JsonPayload

# =====
# RPC
# =====

def _dumps(value: Any) -> str:
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if text.isascii():
        return text
    # Экранируем только одиночные суррогаты, которые нельзя передать в UTF-8.
    return re.sub(r"[\ud800-\udfff]", lambda m: json.dumps(m[0])[1:-1], text)


@dataclass
class LogEntry:
    term: int
    command: str | dict[str, Any]

    def to_wire(self) -> dict[str, Any]:
        return {"term": self.term, "command": self.command}


@dataclass
class RequestVoteRequest:
    term: int
    candidate_id: int
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteResponse:
    term: int
    vote_granted: bool


@dataclass
class AppendEntriesRequest:
    term: int
    leader_id: int
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry]
    leader_commit: int = 0

    def __post_init__(self):
        self.entries = [
            LogEntry(**entry) if isinstance(entry, dict) else entry
            for entry in self.entries
        ]

    @cached_property
    def frame_lock(self) -> asyncio.Lock:
        return asyncio.Lock()

    @cached_property
    def frames(self) -> list[bytes]:
        return []

    @cached_property
    def body(self) -> JsonPayload:
        data = dict(term=self.term, leader_id=self.leader_id,
                    prev_log_index=self.prev_log_index, prev_log_term=self.prev_log_term,
                    leader_commit=self.leader_commit,
                    entries=[entry.to_wire() for entry in self.entries])
        return JsonPayload(data, dumps=_dumps)


@dataclass
class AppendEntriesResponse:
    term: int
    success: bool
    conflict_index: int | None = None

# =====
# Rest
# =====

class StatusCommand(StrEnum):
    OK = 'ok'
    NOT_OK = 'not ok'

@dataclass
class Status:
    term: int
    leader_id: int | None
    role: str

@dataclass
class AddEntry:
    command: str | dict[str, Any]

@dataclass
class AddEntryResponse:
    status: StatusCommand
    index: int | None = None
    leader_id: int | None = None
    result: dict[str, Any] | None = None
