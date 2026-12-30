

from ast import Assert
import asyncio
from enum import StrEnum
import logging
import random
from typing import Any, Coroutine

from raft import append_stream
from raft.config import Config
from raft.messages import AddEntry, AddEntryResponse, AppendEntriesRequest, AppendEntriesResponse, LogEntry, RequestVoteRequest, RequestVoteResponse, Status, StatusCommand
from raft.peer_client import HttpPeerClient

log = logging.getLogger(__name__)

class Role(StrEnum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"

class Node:
    BULK_THRESHOLD = 256 * 1024
    BULK_HEAD_START = 1.0  # максимум ожидания первой реплики, с
    BULK_CLIENT_GRACE = 0.1  # даём клиенту начать чтение после commit, с
    BULK_READ_GRACE = 0.25  # общая пауза после commit, если клиент читает большой ответ
    LEASE_GRACE_NS = 250_000_000
    #step 1
    config: Config
    id: int
    peers: dict[int, str]
    peerClient: HttpPeerClient
    loop: asyncio.AbstractEventLoop
    current_term: int
    voted_for: int | None
    role: Role
    leader_id: int | None
    votes: set[int]
    election_timer: asyncio.TimerHandle | None
    heartbeat_timer: asyncio.TimerHandle | None
    tasks: set[asyncio.Task[None]]

    #step2
    log: list[LogEntry]
    commit_index: int
    last_applied: int
    next_index: dict[int, int]
    match_index: dict[int, int]
    pending_entries: dict[int, asyncio.Future[AddEntryResponse]]

    # step 3
    kv: dict[str, Any]

    # step 4
    leases: dict[str, dict[str, Any]]
    retired_owners: dict[str, set[str]]
    leader_ready: bool

    def __init__(self, config: Config, peerClient: HttpPeerClient) -> None:
        self.config = config
        self.id = config.node_id
        self.peers = config.peers
        self.peerClient = peerClient
        self.loop = asyncio.get_running_loop()

        self.current_term = 0
        self.voted_for: int | None = None

        # Изменчивое состояние
        self.role = Role.FOLLOWER
        self.leader_id: int | None = None
        self.votes: set[int] = set()

        self.election_timer: asyncio.TimerHandle | None = None
        self.heartbeat_timer: asyncio.TimerHandle | None = None
        self.tasks: set[asyncio.Task[None]] = set()

        self.log: list[LogEntry] = []
        self.commit_index = 0
        self.last_applied = 0

        self.next_index: dict[int, int] = {}
        self.match_index: dict[int, int] = {}
        self.entries_in_flight: dict[int, AppendEntriesRequest] = {}
        self.heartbeats_in_flight: dict[int, AppendEntriesRequest] = {}
        self.last_contact: dict[int, float] = {}
        self.leader_since = 0.0
        self.preferred_peer: int | None = None
        self.deferred_send: asyncio.Task[None] | None = None
        self.last_bulk_read = 0.0
        self.pending_entries: dict[int, asyncio.Future[AddEntryResponse]] = {}

        self.kv: dict[str, Any] = {}

        # Lease state тоже является частью state machine. now_ns приходит
        # в Raft-команде, поэтому apply не зависит от локальных часов узла.
        self.lease_clock_ns = 0
        self.lease_versions: dict[str, int] = {}
        self.leases: dict[str, dict[str, Any]] = {}
        self.retired_owners: dict[str, set[str]] = {}
        self.leader_ready = False

    def start(self) -> None:
        self.current_term = 0
        self.voted_for = None
        self.role = Role.FOLLOWER
        log.info("started as follower: term %d, voted_for %s, peers %s",
                 self.current_term, self.voted_for, sorted(self.peers))
        self.reset_election_timer()


    def stop(self) -> None:
        log.debug("stopping: term %d, %s", self.current_term, self.role)
        self.cancel_election_timer()
        self.cancel_heartbeat_timer()
        self.reject_pending_entries()
        for task in self.tasks:
            task.cancel()

    def handle_request_vote(self, req: RequestVoteRequest):
        log.debug("RequestVote from %d: term %d (my term %d, voted_for %s)",
                  req.candidate_id, req.term, self.current_term, self.voted_for)
        if (req.term < self.current_term):
            log.debug("term %d: reject vote for %d: stale term %d",
                      self.current_term, req.candidate_id, req.term)
            return RequestVoteResponse(term=self.current_term, vote_granted=False)
        
        if (req.term > self.current_term):
            self.become_follower(req.term)        

        last_index = len(self.log)
        log_is_current = (
            (req.last_log_term, req.last_log_index)
            >= (self.term_at(last_index), last_index)
        )
        can_vote = self.voted_for in (None, req.candidate_id) and log_is_current
        if can_vote:
            self.voted_for = req.candidate_id
            self.reset_election_timer()
            log.info("term %d: voted for %d", self.current_term, req.candidate_id)
            return RequestVoteResponse(term=self.current_term, vote_granted=True)
        log.debug("term %d: reject vote for %d: already voted for %s",
                  self.current_term, req.candidate_id, self.voted_for)
        return RequestVoteResponse(term=self.current_term, vote_granted=False)

    def handle_append_entries(self, req: AppendEntriesRequest):
        log.debug("AppendEntries from %d: term %d (my term %d)",
                  req.leader_id, req.term, self.current_term)
        if req.term < self.current_term:
            log.debug("term %d: reject AppendEntries from %d: stale term %d",
                      self.current_term, req.leader_id, req.term)
            return AppendEntriesResponse(term=self.current_term, success=False)

        self.become_follower(req.term)

        if self.leader_id != req.leader_id:
            log.info("term %d: leader is %d", self.current_term, req.leader_id)
        self.leader_id = req.leader_id

        self.reset_election_timer()

        if req.prev_log_index > len(self.log):
            return AppendEntriesResponse(
                term=self.current_term,
                success=False,
                conflict_index=len(self.log) + 1,
            )

        if self.term_at(req.prev_log_index) != req.prev_log_term:
            conflict_term = self.term_at(req.prev_log_index)
            conflict_index = req.prev_log_index
            while (
                conflict_index > 1
                and self.term_at(conflict_index - 1) == conflict_term
            ):
                conflict_index -= 1

            return AppendEntriesResponse(
                term=self.current_term,
                success=False,
                conflict_index=conflict_index,
            )

        for offset, entry in enumerate(req.entries):
            index = req.prev_log_index + offset + 1

            if index <= len(self.log):
                if self.term_at(index) == entry.term:
                    continue

                del self.log[index - 1:]

            self.log.append(entry)

        confirmed = min(req.leader_commit, req.prev_log_index + len(req.entries))
        if confirmed > self.commit_index:
            self.commit_index = confirmed
            self.apply_committed_entries()

        return AppendEntriesResponse(term=self.current_term, success=True)

    def term_at(self, i: int):
        if i == 0:
            return 0
        return self.log[i - 1].term

    async def handle_add_entry(self, req: AddEntry) -> AddEntryResponse:
        if self.role != Role.LEADER:
            return AddEntryResponse(
                StatusCommand.NOT_OK,
                leader_id=self.leader_id,
            )

        self.log.append(LogEntry(
            term=self.current_term,
            command=req.command,
        ))
        index = len(self.log)
        future = self.loop.create_future()
        self.pending_entries[index] = future

        try:
            self.check_commit()
            return await asyncio.wait_for(
                future,
                timeout=self.config.client_timeout,
            )
        finally:
            self.pending_entries.pop(index, None)

    def become_follower(self, term: int):
        self.leader_ready = False
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.leader_id = None 
        if self.role == Role.LEADER:
            self.cancel_heartbeat_timer()
            self.entries_in_flight.clear()
            self.heartbeats_in_flight.clear()
            self.reset_election_timer()
            self.reject_pending_entries()
        self.role = Role.FOLLOWER
        self.votes = set()

        log.debug("%s: %s", self.current_term, self.role)

    def become_candidate(self):
        self.leader_ready = False
        old_role = self.role
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        log.debug("term %d: %s -> candidate, requesting votes from %s",
                  self.current_term, old_role, sorted(self.peers))
        self.leader_id = None
        self.reset_election_timer()

        last_log_index = len(self.log)
        last_log_term = self.term_at(last_log_index)
        req = RequestVoteRequest(term=self.current_term, 
                                 candidate_id=self.id, 
                                 last_log_index=last_log_index, 
                                 last_log_term=last_log_term)
        for peer_id in self.peers:
            self.spawn(self.send_request_vote(peer_id, req))
        self.check_majority()

    def reset_election_timer(self):
        self.cancel_election_timer()
        timeout = random.uniform(self.config.election_timeout[0],
                                 self.config.election_timeout[1])
        log.debug("election timer reset: %.0f ms", timeout * 1000)
        self.election_timer = self.loop.call_later(timeout, self.on_election_timeout)

    def cancel_election_timer(self) -> None:
        if self.election_timer is not None:
            self.election_timer.cancel()
            self.election_timer = None

    def cancel_heartbeat_timer(self) -> None:
        if self.deferred_send is not None:
            if self.deferred_send is not asyncio.current_task():
                self.deferred_send.cancel()
            self.deferred_send = None
        self.preferred_peer = None
        if self.heartbeat_timer is not None:
            self.heartbeat_timer.cancel()
            self.heartbeat_timer = None

    def on_election_timeout(self) -> None:
        if self.role != Role.LEADER:
            log.debug("term %d: election timeout, no leader heard (%s)", self.current_term, self.role)
            self.become_candidate()

    def spawn(self, coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = self.loop.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.on_task_done)
        return task

    def on_task_done(self, task: asyncio.Task[None]) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.error("background task failed", exc_info=task.exception())

    async def send_request_vote(self, peer_id: int, req: RequestVoteRequest) -> None:
        resp = await self.peerClient.request_vote(peer_id, req)
        # log.info("request_vote: %d, %s", peer_id, req)
        if resp is not None:
            self.handle_request_vote_response(peer_id, req, resp)
        else:
            log.debug("RequestVote to %d: no response", peer_id)

    def handle_request_vote_response(self, peer_id: int, req: RequestVoteRequest,
                                     resp: RequestVoteResponse) -> None:
        log.debug("vote response from %d: term %d, granted %s",
                  peer_id, resp.term, resp.vote_granted)
        if resp.term > self.current_term:
            log.debug("term %d: higher term %d from %d in vote response",
                      self.current_term, resp.term, peer_id)
            self.become_follower(resp.term)
            return
        if self.role != Role.CANDIDATE or req.term != self.current_term:
            log.debug("ignore stale vote response from %d (req term %d, now term %d, %s)",
                      peer_id, req.term, self.current_term, self.role)
            return
        if resp.vote_granted:
            self.votes.add(peer_id)
            log.debug("term %d: vote from %d granted (%d/%d)",
                      self.current_term, peer_id, len(self.votes), len(self.peers) + 1)
            self.check_majority()
        else:
            log.debug("term %d: vote from %d denied", self.current_term, peer_id)

    def check_majority(self) -> None:
        cluster_size = len(self.peers)
        if self.role == Role.CANDIDATE and (len(self.votes) > cluster_size // 2):
            self.become_leader()

    def become_leader(self) -> None:
        self.leader_ready = False
        self.role = Role.LEADER
        self.leader_since = self.loop.time()
        self.last_contact.clear()
        self.leader_id = self.id
        self.cancel_election_timer()
        log.info("term %d: became leader with votes %s",
                 self.current_term, sorted(self.votes))
        last_index = len(self.log)
        for peer in self.peers:
            self.next_index[peer] = last_index + 1
            self.match_index[peer] = 0

        self.log.append(LogEntry(
            term=self.current_term,
            command={"op": "noop"},
        ))
        self.check_commit()
        self.send_heartbeats()

    def send_heartbeats(self) -> None:
        if self.role != Role.LEADER:
            return
        # Не сохраняем лидерство бесконечно в изолированной части сети.
        cutoff = self.loop.time() - self.config.election_timeout[0]
        fresh = sum(t > cutoff for t in self.last_contact.values())
        if self.leader_since <= cutoff and 2 * (1 + fresh) <= 1 + len(self.peers):
            log.warning("term %d: lost quorum", self.current_term)
            self.leader_id = None
            self.become_follower(self.current_term)
            return
        log.debug("-> heartbeat to %s, term %d", sorted(self.peers), self.current_term)
        self.heartbeat_timer = self.loop.call_later(self.config.heartbeat_interval,
                                                    self.send_heartbeats)
        self.dispatch_replication()

    def dispatch_replication(self) -> None:
        requests: dict[tuple[int, bool], AppendEntriesRequest] = {}
        # При разных хвостах отстающая реплика должна догонять независимо.
        if len(self.peers) == 2 and not self.entries_in_flight:
            a, b = self.peers
            start = self.next_index[a]
            if start == self.next_index[b] and start <= len(self.log):
                req = self.make_append_entries_request(a)
                if append_stream.is_bulk(req, self.BULK_THRESHOLD):
                    self.start_bulk(a, b, req)
                    return
                requests[start, False] = req
        for peer_id in self.peers:
            key = (self.next_index[peer_id], peer_id in self.entries_in_flight)
            if key not in requests:
                requests[key] = self.make_append_entries_request(peer_id)
            req = requests[key]
            if req.entries:
                self.entries_in_flight[peer_id] = req
            else:
                # Отдельный heartbeat может идти параллельно с большим хвостом.
                if peer_id in self.heartbeats_in_flight:
                    continue
                self.heartbeats_in_flight[peer_id] = req
            self.spawn(self.send_append_entries(peer_id, req))

    def start_bulk(self, a: int, b: int, req: AppendEntriesRequest) -> None:
        # Предпочитаем доступный узел, первым подтвердивший прошлую передачу.
        cutoff = self.loop.time() - self.config.election_timeout[0]
        first = self.preferred_peer
        if first not in (a, b) or self.last_contact.get(first, 0.0) < cutoff:
            first = max((a, b), key=lambda p: self.last_contact.get(p, 0.0))
        second = b if first == a else a
        # Резервируем оба канала данных. Пустые heartbeat идут независимо.
        self.entries_in_flight[first] = req
        self.entries_in_flight[second] = req
        task = self.spawn(self.send_append_entries(first, req))
        self.deferred_send = self.spawn(self.send_deferred(task, first, second, req))

    async def send_deferred(self, task: asyncio.Task[None], first: int, second: int,
                            req: AppendEntriesRequest) -> None:
        try:
            # wait не отменяет первую передачу при истечении времени.
            delay = min(self.BULK_HEAD_START, self.config.client_timeout / 2)
            done, _ = await asyncio.wait({task}, timeout=delay)
            if self.role != Role.LEADER or self.current_term != req.term:
                return
            last = req.prev_log_index + len(req.entries)
            if done and self.match_index[first] >= last:
                # Клиент уже разблокирован. Короткая пауза перед фоновой копией.
                task_done = self.loop.time()
                await asyncio.sleep(self.BULK_CLIENT_GRACE)
                # Ограничиваем паузу, даже если чтения идут непрерывно.
                if self.last_bulk_read >= task_done:
                    remaining = task_done + self.BULK_READ_GRACE - self.loop.time()
                    if remaining > 0:
                        await asyncio.sleep(remaining)
            if (self.role == Role.LEADER and self.current_term == req.term
                    and self.entries_in_flight.get(second) is req):
                await self.send_append_entries(second, req)
        finally:
            if self.entries_in_flight.get(second) is req:
                del self.entries_in_flight[second]
            if self.deferred_send is asyncio.current_task():
                self.deferred_send = None

    async def send_append_entries(self, peer_id: int, req: AppendEntriesRequest) -> None:
        sent_at = self.loop.time()
        try:
            resp = await self.peerClient.append_entries(peer_id, req)
        finally:
            if self.entries_in_flight.get(peer_id) is req:
                del self.entries_in_flight[peer_id]
            if self.heartbeats_in_flight.get(peer_id) is req:
                del self.heartbeats_in_flight[peer_id]
        if resp is None:
            log.debug("AppendEntries to %d: no response", peer_id)
            return
        if self.role == Role.LEADER and req.term == resp.term == self.current_term:
            # Поздний ответ старого RPC не делает контакт более свежим.
            self.last_contact[peer_id] = max(sent_at, self.last_contact.get(peer_id, 0.0))
        self.handle_append_entries_response(peer_id, req, resp)

    def handle_append_entries_response(
        self,
        peer_id: int,
        req: AppendEntriesRequest,
        resp: AppendEntriesResponse,
    ) -> None:
        if resp.term > self.current_term:
            self.become_follower(resp.term)
            return

        if self.role != Role.LEADER or req.term != self.current_term:
            return

        if resp.success:
            matched = req.prev_log_index + len(req.entries)
            if req.entries and matched > self.commit_index:
                self.preferred_peer = peer_id

            self.match_index[peer_id] = max(
                self.match_index[peer_id],
                matched,
            )
            self.next_index[peer_id] = (
                self.match_index[peer_id] + 1
            )

            self.check_commit()
            return

        if req.prev_log_index + 1 != self.next_index[peer_id]:
            return
        retry_from = resp.conflict_index if resp.conflict_index is not None else req.prev_log_index
        self.next_index[peer_id] = max(1, min(self.next_index[peer_id], retry_from))
        self.match_index[peer_id] = min(self.match_index[peer_id], self.next_index[peer_id] - 1)

    def check_commit(self) -> None:
        cluster_size = len(self.peers) + 1

        for index in range(
            len(self.log),
            self.commit_index,
            -1,
        ):
            if self.log[index - 1].term != self.current_term:
                return

            replicas = 1

            for matched in self.match_index.values():
                if matched >= index:
                    replicas += 1

            if replicas * 2 > cluster_size:
                self.commit_index = index
                self.apply_committed_entries()
                return

    def apply_committed_entries(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]

            # log.info(
            #     "apply index=%d term=%d",
            #     self.last_applied,
            #     entry.term
            # )
            result = self.apply_entry(entry.command)

            # NoOp — барьер: новый лидер применил все предшествующие записи
            # и только теперь может принимать команды аренды.
            if (
                self.role == Role.LEADER
                and entry.term == self.current_term
                and isinstance(entry.command, dict)
                and entry.command.get("op") == "noop"
            ):
                self.leader_ready = True

            future = self.pending_entries.pop(self.last_applied, None)
            if future is not None and not future.done():
                future.set_result(AddEntryResponse(
                    StatusCommand.OK,
                    index=self.last_applied,
                    result=result,
                ))

    def apply_entry(self, command: str | dict[str, Any]) -> dict[str, Any] | None:
        if not isinstance(command, dict):
            return None

        op = command.get("op")
        if op == "noop":
            return None
        if op == "set":
            self.kv[command["key"]] = command["value"]
            return None
        if op == "cas":
            return self.apply_cas(command)
        if op == "lock":
            return self.apply_lock(command)
        if op == "release":
            return self.apply_release(command)
        raise ValueError(f"unknown state machine command: {op!r}")

    def apply_cas(self, command: dict[str, Any]) -> dict[str, Any]:
        key = command["key"]
        if key not in self.kv:
            return {"outcome": "not_found"}
        if not self.json_equal(self.kv[key], command["expected"]):
            return {"outcome": "mismatch"}

        self.kv[key] = command["new"]
        return {"outcome": "ok"}

    @staticmethod
    def json_equal(left: Any, right: Any) -> bool:
        # В Python True == 1, а по контракту логические значения и числа различны.
        if isinstance(left, bool) or isinstance(right, bool):
            return type(left) is type(right) and left == right
        if left is None or right is None:
            return left is right
        if isinstance(left, (int, float)) and isinstance(right, (int, float)):
            return left == right
        if isinstance(left, str) and isinstance(right, str):
            return left == right
        if isinstance(left, list) and isinstance(right, list):
            return (
                len(left) == len(right)
                and all(Node.json_equal(a, b) for a, b in zip(left, right))
            )
        if isinstance(left, dict) and isinstance(right, dict):
            return (
                left.keys() == right.keys()
                and all(Node.json_equal(left[key], right[key]) for key in left)
            )
        return False

    def lease_time_ns(self, command: dict[str, Any]) -> int:
        # Старые записи содержат время в секундах. Часы реплик не читаем.
        now = (command["now_ns"] if "now_ns" in command
               else int(command["requested_at"] * 1_000_000_000))
        self.lease_clock_ns = max(self.lease_clock_ns, now)
        return self.lease_clock_ns

    def lease_version(self, key: str, owner: str) -> int:
        lease = self.leases.get(key)
        if lease is not None and lease["owner_id"] == owner:
            return lease["version"]
        return 0

    def end_lease(self, key: str) -> None:
        lease = self.leases.pop(key)
        self.retired_owners.setdefault(key, set()).add(lease["owner_id"])

    def apply_lock(self, command: dict[str, Any]) -> dict[str, Any]:
        key = command["key"]
        owner = command["owner_id"]
        now = self.lease_time_ns(command)
        lease = self.leases.get(key)

        if lease is not None and lease["owner_id"] == owner:
            if now >= lease["expires_at_ns"]:
                self.end_lease(key)
                return {"outcome": "owner_retired"}
        elif owner in self.retired_owners.get(key, ()):
            return {"outcome": "owner_retired"}
        elif lease is not None:
            # Запас на расхождение часов при смене лидера.
            if now < lease["expires_at_ns"] + self.LEASE_GRACE_NS:
                return {"outcome": "lease_held"}
            self.end_lease(key)

        ttl = (command["ttl_ns"] if "ttl_ns" in command
               else int(command["ttl"] * 1_000_000_000))
        version = self.lease_versions.get(key, 0) + 1
        self.lease_versions[key] = version
        self.leases[key] = {
            "owner_id": owner,
            "expires_at_ns": now + ttl,
            "version": version,
        }
        return {"outcome": "ok"}

    def apply_release(self, command: dict[str, Any]) -> dict[str, Any]:
        key = command["key"]
        owner = command["owner_id"]
        now = self.lease_time_ns(command)
        lease = self.leases.get(key)

        if lease is None or lease["owner_id"] != owner:
            self.retired_owners.setdefault(key, set()).add(owner)
            return {"outcome": "owner_retired"}
        if now >= lease["expires_at_ns"]:
            self.end_lease(key)
            return {"outcome": "owner_retired"}
        version = command.get("version", 0)
        if version and version != lease["version"]:
            return {"outcome": "lease_changed"}

        self.end_lease(key)
        return {"outcome": "ok"}

    def handle_get_query(self, key: str) -> dict[str, Any]:
        return {"key": key, "value": self.kv.get(key)}

    def handle_get_log(self) -> list[dict[str, Any]]:
        result = []
        for entry in self.log:
            command = entry.command
            if isinstance(command, dict) and command.get("op") == "set":
                result.append({
                    "key": command["key"],
                    "value": command["value"],
                })
        return result

    def reject_pending_entries(self) -> None:
        pending_entries = self.pending_entries
        self.pending_entries = {}

        for index, future in pending_entries.items():
            if not future.done():
                future.set_result(AddEntryResponse(
                    StatusCommand.NOT_OK,
                    index=index,
                    leader_id=self.leader_id,
                ))

    def status(self):
        return Status(term=self.current_term, leader_id=self.leader_id, role=self.role)

    def make_append_entries_request(
        self,
        peer_id: int,
    ) -> AppendEntriesRequest:
        next_i = self.next_index[peer_id]
        prev_log_index = next_i - 1
        entries = [] if peer_id in self.entries_in_flight else self.log[next_i - 1:]

        return AppendEntriesRequest(
            term=self.current_term,
            leader_id=self.id,
            prev_log_index=prev_log_index,
            prev_log_term=self.term_at(prev_log_index),
            entries=entries,
            leader_commit=min(self.commit_index, prev_log_index + len(entries)),
        )

    def handle_show_entry(self):
        entries = []

        for index, entry in enumerate(self.log, start=1):
            entries.append({
                "index": index,
                "term": entry.term,
                "command": entry.command,
                "is_committed": index <= self.commit_index,
                "is_applied": index <= self.last_applied,
            })

        return { 
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "entries": entries,
        }
