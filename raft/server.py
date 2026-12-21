
import json
from typing import Any, Callable

from aiohttp import web

from raft import append_stream
from raft.messages import AddEntry, AppendEntriesRequest, RequestVoteRequest, StatusCommand
from raft.node import Node, Role


class HttpServer:
    node: Node
    host: str
    port: int
    runner: web.AppRunner

    def __init__(self, node: Node, host: str, port: int) -> None:
        self.node = node
        self.host = host
        self.port = port

        app = web.Application(client_max_size=16 * 1024**2)
        app.add_routes([
            web.post("/raft/request-vote", self.request_vote),
            web.post("/raft/append-entries", self.append_entries),
            web.get("/status", self.status),
            web.post("/add-entry", self.add_entry),
            web.get("/show-log", self.show_entry),
            web.post("/query", self.post_query),
            web.get("/query", self.get_query),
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
        if request.content_type == append_stream.CONTENT_TYPE:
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
        try:
            response = await self.node.handle_add_entry(req)
        except TimeoutError:
            return self.client_error(503, "apply_timeout")

        if response.status == StatusCommand.OK:
            return web.json_response({"leader_log_index": response.index})
        if response.index is not None:
            return self.client_error(409, "entry_lost")
        return self.not_leader_response(request, response.leader_id)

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

        return web.json_response(self.node.handle_get_query(key))

    def not_leader_response(
        self,
        request: web.Request,
        leader_id: int | None,
    ) -> web.Response:
        if leader_id is None:
            return self.client_error(503, "leader_unknown")

        address = self.node.peers.get(leader_id)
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
            data = await request.json()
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

