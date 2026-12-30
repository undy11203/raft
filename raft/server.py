
import json
import math
import time
from dataclasses import asdict
from typing import Any, Callable

from aiohttp import web

from raft import append_stream
from raft.messages import AddEntry, AddEntryResponse, AppendEntriesRequest, RequestVoteRequest, StatusCommand
from raft.node import Node, Role


def reject_json_constant(value: str) -> None:
    # NaN и ±Infinity не входят в JSON и не должны попадать в журнал.
    raise ValueError(value)


def accepts_gzip(request: web.Request) -> bool:
    # Явное gzip;q=0 имеет приоритет над "*".
    weights = {}
    for header in request.headers.getall("Accept-Encoding", []):
        for item in header.lower().split(","):
            name, *params = item.split(";")
            weight = 1.0
            for param in params:
                key, _, value = param.partition("=")
                if key.strip() == "q":
                    try:
                        weight = float(value)
                    except ValueError:
                        weight = 0.0
            weights[name.strip()] = weight if 0 < weight <= 1 else 0.0
    gzip = weights.get("gzip", weights.get("*", 0.0))
    return gzip > 0 and gzip >= weights.get("identity", 0.0)


def enable_json_compression(request: web.Request, response: web.StreamResponse) -> None:
    if (not isinstance(response, web.Response) or response.prepared
            or response.content_type != "application/json"
            or (response.content_length or 0) < 1024
            or "Content-Encoding" in response.headers):
        return
    response.headers.add("Vary", "Accept-Encoding")
    if accepts_gzip(request):
        response.enable_compression(force=web.ContentCoding.gzip)


@web.middleware
async def compress_json(request, handler):
    try:
        response = await handler(request)
    except web.HTTPException as error:
        enable_json_compression(request, error)
        raise
    enable_json_compression(request, response)
    return response


class HttpServer:
    node: Node
    host: str
    port: int
    runner: web.AppRunner

    def __init__(self, node: Node, host: str, port: int) -> None:
        self.node = node
        self.host = host
        self.port = port

        app = web.Application(client_max_size=64 * 1024**2, middlewares=[compress_json])
        app.add_routes([
            web.post("/raft/request-vote", self.request_vote),
            web.post("/raft/append-entries", self.append_entries),
            web.get("/status", self.status),
            web.post("/add-entry", self.add_entry),
            web.get("/show-log", self.show_entry),
            web.post("/query", self.post_query),
            web.get("/query", self.get_query),
            web.post("/cas", self.post_cas),
            web.post("/lock", self.post_lock),
            web.post("/release", self.post_release),
            web.get("/log", self.get_log),

        ])
        self.runner = web.AppRunner(app, access_log=None)

    async def start(self) -> None:
        await self.runner.setup()
        await web.TCPSite(self.runner, self.host, self.port).start()

    async def stop(self) -> None:
        await self.runner.cleanup()

    async def request_vote(self, request: web.Request) -> web.Response:
        req = await self.read_message(request, RequestVoteRequest)
        return web.json_response(vars(self.node.handle_request_vote(req)))

    async def append_entries(self, request: web.Request) -> web.Response:
        if request.content_type in (append_stream.NDJSON, append_stream.FRAMED):
            req = await append_stream.decode(request)
        else:
            req = await self.read_message(request, AppendEntriesRequest)
        # Recheck the term and prefix after all awaits, including concurrent heartbeats.
        return web.json_response(vars(self.node.handle_append_entries(req)))

    async def add_entry(self, request: web.Request) -> web.Response:
        req = await self.read_message(request, AddEntry)
        try:
            response = await self.node.handle_add_entry(req)
        except TimeoutError as e:
            raise web.HTTPGatewayTimeout(
                text="command replication timeout",
            ) from e
        return web.json_response(vars(response))

    async def post_query(self, request: web.Request) -> web.Response:
        data = await self.read_client_json(request)

        for field in ("key", "value"):
            if field not in data:
                raise self.client_validation_error(
                    ["body", field],
                    "Field required",
                    "missing",
                )

        key = data["key"]
        value = data["value"]
        if not isinstance(key, str):
            raise self.client_validation_error(
                ["body", "key"],
                "Key must be a string",
                "string_type",
                key,
            )

        req = AddEntry(command={
            "op": "set",
            "key": key,
            "value": value,
        })
        response = await self.apply_client_command(request, req.command)
        if isinstance(response, web.Response):
            return response
        return web.json_response({"leader_log_index": response.index})

    async def post_cas(self, request: web.Request) -> web.Response:
        data = await self.read_client_json(request)
        self.require_fields(data, ("key", "expected", "new"))

        key = data["key"]
        if not isinstance(key, str):
            raise self.client_validation_error(
                ["body", "key"],
                "Key must be a string",
                "string_type",
                key,
            )

        response = await self.apply_client_command(request, {
            "op": "cas",
            "key": key,
            "expected": data["expected"],
            "new": data["new"],
        })
        if isinstance(response, web.Response):
            return response

        outcome = response.result["outcome"]
        if outcome == "not_found":
            return self.client_error(404, "not_found")
        if outcome == "mismatch":
            return self.client_error(412, "mismatch")
        return web.json_response({"leader_log_index": response.index})

    async def post_lock(self, request: web.Request) -> web.Response:
        data = await self.read_client_json(request)
        self.require_fields(data, ("key", "owner_id", "ttl"))
        key = self.require_nonempty_string(data, "key")
        owner = self.require_nonempty_string(data, "owner_id")

        ttl = data["ttl"]
        if (
            isinstance(ttl, bool)
            or not isinstance(ttl, (int, float))
            or not math.isfinite(ttl)
            or not 0 < ttl <= 86400
        ):
            raise self.client_validation_error(
                ["body", "ttl"],
                "TTL must be a number in (0, 86400]",
                "value_error",
                ttl,
            )

        if self.node.role == Role.LEADER and not self.node.leader_ready:
            return self.client_error(503, "leader_not_ready")

        response = await self.apply_client_command(request, {
            "op": "lock",
            "key": key,
            "owner_id": owner,
            "ttl_ns": int(ttl * 1_000_000_000),
            "now_ns": time.time_ns(),
        })
        if isinstance(response, web.Response):
            return response

        outcome = response.result["outcome"]
        if outcome != "ok":
            return self.client_error(412, outcome)
        return web.json_response({"leader_log_index": response.index})

    async def post_release(self, request: web.Request) -> web.Response:
        data = await self.read_client_json(request)
        self.require_fields(data, ("key", "owner_id"))
        key = self.require_nonempty_string(data, "key")
        owner = self.require_nonempty_string(data, "owner_id")

        if self.node.role == Role.LEADER and not self.node.leader_ready:
            return self.client_error(503, "leader_not_ready")

        # Снимок версии до репликации защищает от удаления продлённой аренды.
        version = self.node.lease_version(key, owner)
        command = {
            "op": "release",
            "key": key,
            "owner_id": owner,
            "now_ns": time.time_ns(),
        }
        if version:
            command["version"] = version
        response = await self.apply_client_command(request, command)
        if isinstance(response, web.Response):
            return response

        outcome = response.result["outcome"]
        if outcome != "ok":
            return self.client_error(412, outcome)
        return web.json_response({"leader_log_index": response.index})

    async def apply_client_command(
        self,
        request: web.Request,
        command: dict[str, Any],
    ) -> AddEntryResponse | web.Response:
        try:
            response = await self.node.handle_add_entry(AddEntry(command=command))
        except TimeoutError:
            return self.client_error(503, "apply_timeout")

        if response.status == StatusCommand.OK:
            return response
        if response.index is not None:
            return self.client_error(409, "entry_lost")
        return self.not_leader_response(request, response.leader_id)

    def require_fields(self, data: dict[str, Any], fields: tuple[str, ...]) -> None:
        for field in fields:
            if field not in data:
                raise self.client_validation_error(
                    ["body", field],
                    "Field required",
                    "missing",
                )

    def require_nonempty_string(self, data: dict[str, Any], field: str) -> str:
        value = data[field]
        if not isinstance(value, str) or not value:
            raise self.client_validation_error(
                ["body", field],
                "Value must be a non-empty string",
                "string_type",
                value,
            )
        return value

    async def get_query(self, request: web.Request) -> web.Response:
        key = request.query.get("key")
        if not key:
            raise self.client_validation_error(
                ["query", "key"],
                "Key must be a non-empty string",
                "missing" if key is None else "string_too_short",
                key,
            )
        if self.node.role != Role.LEADER:
            return self.not_leader_response(request, self.node.leader_id)
        if key not in self.node.kv:
            return self.client_error(404, "not_found")

        response = web.json_response(self.node.handle_get_query(key))
        if (response.content_length or 0) >= self.node.BULK_THRESHOLD:
            self.node.last_bulk_read = self.node.loop.time()
        return response

    def not_leader_response(
        self,
        request: web.Request,
        leader_id: int | None,
    ) -> web.Response:
        if leader_id is None:
            return self.client_error(503, "leader_unknown")

        peers = self.node.config.client_peers
        if peers is None:  # Старый формат --peers без прокси.
            peers = self.node.peers
        address = peers.get(leader_id)
        if address is None:
            return self.client_error(503, "leader_unknown")

        location = f"http://{address}{request.rel_url}"
        return web.Response(status=307, headers={"Location": location})

    @staticmethod
    def client_error(status: int, error: str) -> web.Response:
        return web.json_response({"error": error}, status=status)

    async def get_log(self, request: web.Request) -> web.Response:
        return web.json_response(self.node.handle_get_log())

    async def read_client_json(self, request: web.Request) -> dict[str, Any]:
        try:
            data = await request.json(
                loads=lambda raw: json.loads(raw, parse_constant=reject_json_constant),
            )
        except ValueError as e:
            raise self.client_validation_error(
                ["body"],
                "Invalid JSON",
                "json_invalid",
            ) from e

        if not isinstance(data, dict):
            raise self.client_validation_error(
                ["body"],
                "Input should be an object",
                "dict_type",
                data,
            )
        return data

    @staticmethod
    def client_validation_error(
        loc: list[str],
        message: str,
        error_type: str,
        input_value: Any = None,
    ) -> web.HTTPUnprocessableEntity:
        body = {"detail": [{
            "loc": loc,
            "msg": message,
            "type": error_type,
            "input": input_value,
        }]}
        return web.HTTPUnprocessableEntity(
            text=json.dumps(body, ensure_ascii=False),
            content_type="application/json",
        )

    async def show_entry(self, request: web.Request) -> web.Response:
        return web.json_response(self.node.handle_show_entry())

    async def status(self, request: web.Request) -> web.Response:
        return web.json_response(vars(self.node.status()))

    async def read_message[T](self, request: web.Request, message: Callable[..., T]) -> T:
        try:
            return message(**await request.json())
        except (ValueError, TypeError) as e:
            raise web.HTTPBadRequest(text=f"bad request: {e}") from e

