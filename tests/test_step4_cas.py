import asyncio
import socket
import time
import unittest
from pathlib import Path

from aiohttp import ClientSession

from raft.config import Config
from raft.node import Node, Role
from raft.server import HttpServer


HOST = "127.0.0.1"
PORTS = {1: 8001, 2: 8002, 3: 8003}
MEMBERS = {node_id: f"{HOST}:{port}" for node_id, port in PORTS.items()}


class UnavailablePeerClient:
    async def request_vote(self, *args):
        return None

    async def append_entries(self, *args):
        return None


async def wait_until(predicate, timeout=12):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


def lock_command(owner, ttl=5, key="resource", now=None):
    return {
        "op": "lock",
        "key": key,
        "owner_id": owner,
        "ttl": ttl,
        "requested_at": time.time() if now is None else now,
    }


def release_command(owner, key="resource", now=None):
    return {
        "op": "release",
        "key": key,
        "owner_id": owner,
        "requested_at": time.time() if now is None else now,
    }


def make_node(node_id=1, peers=None, client_timeout=0.1, peer_client=None):
    config = Config(
        node_id=node_id,
        host=HOST,
        port=PORTS[node_id],
        peers={} if peers is None else peers,
        data_dir=Path("data") / f"test-node{node_id}",
        election_timeout=(60, 60),
        heartbeat_interval=0.02,
        rpc_timeout=0.1,
        client_timeout=client_timeout,
    )
    return Node(config, peer_client or UnavailablePeerClient())


class ApiClient:
    def __init__(self, base_url):
        self.base_url = base_url
        self.session = ClientSession()

    def get(self, path, **kwargs):
        return self.session.get(self.base_url + path, **kwargs)

    def post(self, path, **kwargs):
        return self.session.post(self.base_url + path, **kwargs)

    async def close(self):
        await self.session.close()


class DirectPeerClient:
    def __init__(self, source, nodes, down):
        self.source = source
        self.nodes = nodes
        self.down = down

    async def request_vote(self, peer_id, request):
        if self.source in self.down or peer_id in self.down:
            return None
        return self.nodes[peer_id].handle_request_vote(request)

    async def append_entries(self, peer_id, request):
        if self.source in self.down or peer_id in self.down:
            return None
        return self.nodes[peer_id].handle_append_entries(request)


class StateMachineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.machine = make_node()

    async def asyncTearDown(self):
        self.machine.stop()

    async def test_cas_missing_and_null(self):
        command = {"op": "cas", "key": "x", "expected": None, "new": 100}
        self.assertNotIn("x", self.machine.kv)
        self.assertEqual(self.machine.apply_entry(command)["outcome"], "not_found")
        self.assertEqual(self.machine.kv, {})

        self.machine.apply_entry({"op": "set", "key": "x", "value": None})
        self.assertEqual(self.machine.handle_get_query("x"), {"key": "x", "value": None})
        self.assertEqual(self.machine.apply_entry(command)["outcome"], "ok")
        self.assertEqual(self.machine.apply_entry(command)["outcome"], "mismatch")

    async def test_cas_json_types(self):
        self.machine.apply_entry({
            "op": "set",
            "key": "x",
            "value": {"a": True, "b": [1, None]},
        })
        command = {"op": "cas", "key": "x", "new": False}
        for expected in ({"a": 1, "b": [1, None]}, {"a": True, "b": [None, 1]}):
            self.assertEqual(
                self.machine.apply_entry({**command, "expected": expected})["outcome"],
                "mismatch",
            )

        self.assertEqual(self.machine.apply_entry({
            **command,
            "expected": {"b": [1.0, None], "a": True},
        })["outcome"], "ok")
        self.assertIs(self.machine.kv["x"], False)

    async def test_lock_retirement_and_expiry(self):
        self.assertEqual(self.machine.apply_entry(lock_command("A", now=100))["outcome"], "ok")
        self.assertEqual(self.machine.apply_entry(lock_command("B", now=104))["outcome"], "lease_held")
        self.assertEqual(self.machine.apply_entry(lock_command("A", 10, now=104))["outcome"], "ok")
        self.assertEqual(self.machine.apply_entry(release_command("B", now=105))["outcome"], "owner_retired")
        self.assertEqual(self.machine.apply_entry(release_command("A", now=105))["outcome"], "ok")
        self.assertEqual(self.machine.apply_entry(lock_command("A", now=105))["outcome"], "owner_retired")
        self.assertEqual(self.machine.apply_entry(lock_command("B", 5, now=105))["outcome"], "owner_retired")
        self.assertEqual(self.machine.apply_entry(lock_command("D", 5, now=105))["outcome"], "ok")
        self.assertEqual(self.machine.apply_entry(release_command("D", now=111))["outcome"], "owner_retired")
        self.assertEqual(self.machine.apply_entry(lock_command("C", now=111))["outcome"], "ok")


    async def test_clock_and_grace_boundary(self):
        def acquire(owner, now):
            return self.machine.apply_entry({
                "op": "lock", "key": "x", "owner_id": owner,
                "now_ns": now, "ttl_ns": 1_000_000_000,
            })["outcome"]

        self.assertEqual(acquire("A", 500), "ok")
        self.assertEqual(acquire("A", 100), "ok")
        self.assertEqual(self.machine.leases["x"]["expires_at_ns"], 1_000_000_500)
        self.assertEqual(acquire("B", 1_250_000_499), "lease_held")
        self.assertEqual(acquire("B", 1_250_000_500), "ok")
        self.assertEqual(self.machine.lease_version("x", "B"), 3)
        self.assertEqual(acquire("A", 1_250_000_501), "owner_retired")


class Stage4Tests(unittest.IsolatedAsyncioTestCase):
    async def single_node(self, ready=True):
        peers = {} if ready else {2: MEMBERS[2], 3: MEMBERS[3]}
        node = make_node(peers=peers)
        self.addCleanup(node.stop)
        node.become_candidate()
        if not ready:
            node.votes.add(2)
            node.check_majority()
        return node

    async def clustered_leader(self):
        node = make_node(peers={2: MEMBERS[2], 3: MEMBERS[3]})
        self.addCleanup(node.stop)
        node.become_candidate()
        node.votes.add(2)
        node.check_majority()
        node.match_index[2] = len(node.log)
        node.check_commit()
        self.assertTrue(node.leader_ready)
        return node

    async def client(self, node):
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]

        server = HttpServer(node, HOST, port)
        await server.start()
        self.addAsyncCleanup(server.stop)
        client = ApiClient(f"http://{HOST}:{port}")
        self.addAsyncCleanup(client.close)
        return client

    async def post(self, client, path, payload, expected):
        async with client.post(path, json=payload, allow_redirects=False) as response:
            data = await response.json()
            self.assertEqual(response.status, expected, data)
            if expected == 200:
                self.assertEqual(set(data), {"leader_log_index"})
                self.assertIs(type(data["leader_log_index"]), int)
            elif expected == 422:
                self.assertTrue(data["detail"])
                self.assertTrue({"loc", "msg", "type"} <= set(data["detail"][0]))
            elif expected != 307:
                self.assertEqual(set(data), {"error"})
            return data

    async def test_http_query_cas(self):
        node = await self.single_node()
        client = await self.client(node)
        async with client.get("/query", params={"key": "x"}) as response:
            self.assertEqual(response.status, 404)
            self.assertEqual(await response.json(), {"error": "not_found"})

        self.assertEqual(await self.post(client, "/cas", {
            "key": "x", "expected": None, "new": 1,
        }, 404), {"error": "not_found"})
        result = await self.post(client, "/query", {"key": "x", "value": None}, 200)
        self.assertGreaterEqual(node.last_applied, result["leader_log_index"])
        async with client.get("/query", params={"key": "x"}) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(await response.json(), {"key": "x", "value": None})

        await self.post(client, "/cas", {"key": "x", "expected": None, "new": 100}, 200)
        self.assertEqual(await self.post(client, "/cas", {
            "key": "x", "expected": None, "new": 0,
        }, 412), {"error": "mismatch"})
        self.assertEqual(node.kv["x"], 100)

    async def test_concurrent_cas(self):
        node = await self.single_node()
        client = await self.client(node)
        await self.post(client, "/query", {"key": "x", "value": 100}, 200)

        async def cas(new):
            async with client.post("/cas", json={
                "key": "x", "expected": 100, "new": new,
            }) as response:
                return response.status, await response.json()

        results = await asyncio.gather(cas(200), cas(300))
        self.assertEqual(sorted(code for code, _ in results), [200, 412])
        self.assertIn(node.kv["x"], (200, 300))

    async def test_http_lock_release_and_namespace(self):
        node = await self.single_node()
        client = await self.client(node)
        await self.post(client, "/query", {"key": "resource", "value": 7}, 200)

        async def acquire(owner):
            async with client.post("/lock", json={
                "key": "resource", "owner_id": owner, "ttl": 10,
            }) as response:
                return owner, response.status, await response.json()

        results = await asyncio.gather(acquire("A"), acquire("B"))
        self.assertEqual(sorted(code for _, code, _ in results), [200, 412])
        winner = next(owner for owner, code, _ in results if code == 200)
        loser = next(owner for owner, code, _ in results if code == 412)
        self.assertEqual(
            next(body for _, code, body in results if code == 412),
            {"error": "lease_held"},
        )
        self.assertEqual(await self.post(client, "/release", {
            "key": "resource", "owner_id": loser,
        }, 412), {"error": "owner_retired"})

        release = {"key": "resource", "owner_id": winner}
        await self.post(client, "/release", release, 200)
        await self.post(client, "/release", release, 412)
        self.assertEqual(
            await self.post(client, "/lock", {**release, "ttl": 10}, 412),
            {"error": "owner_retired"},
        )
        await self.post(client, "/lock", {
            "key": "resource", "owner_id": "C", "ttl": 10,
        }, 200)
        self.assertEqual(node.kv["resource"], 7)
        async with client.post("/unlock", json=release) as response:
            self.assertEqual(response.status, 404)

    async def test_ttl_renew_and_expire(self):
        node = await self.single_node()
        client = await self.client(node)
        a = {"key": "resource", "owner_id": "A", "ttl": 0.3}
        b = {**a, "owner_id": "B", "ttl": 2}
        await self.post(client, "/lock", a, 200)
        old_deadline = node.leases["resource"]["expires_at_ns"]

        await self.post(client, "/lock", {**a, "ttl": 0.8}, 200)
        deadline = node.leases["resource"]["expires_at_ns"]
        self.assertGreater(deadline, old_deadline)
        await wait_until(lambda: time.time_ns() >= old_deadline)
        self.assertEqual(await self.post(client, "/lock", b, 412), {"error": "lease_held"})
        self.assertEqual(node.leases["resource"]["expires_at_ns"], deadline)

        await wait_until(lambda: time.time_ns() >= deadline)
        self.assertEqual(
            await self.post(client, "/lock", a, 412),
            {"error": "owner_retired"},
        )
        result = await self.post(client, "/lock", b, 200)
        command = node.log[result["leader_log_index"] - 1].command
        self.assertEqual(command["op"], "lock")
        self.assertEqual(command, {
            "op": "lock", "key": "resource", "owner_id": "B",
            "ttl_ns": 2_000_000_000, "now_ns": command["now_ns"],
        })
        self.assertIs(type(command["now_ns"]), int)
        self.assertEqual(node.leases["resource"]["owner_id"], "B")

    async def test_release_racing_with_renewal(self):
        node = await self.clustered_leader()
        client = await self.client(node)
        owner = {"key": "x", "owner_id": "A"}
        node.apply_entry(lock_command("A", key="x"))
        start = len(node.log)
        renew = asyncio.create_task(self.post(client, "/lock", {**owner, "ttl": 10}, 200))
        await wait_until(lambda: len(node.log) == start + 1, timeout=1)
        release = asyncio.create_task(self.post(client, "/release", owner, 412))
        await wait_until(lambda: len(node.log) == start + 2, timeout=1)
        self.assertEqual(node.log[-1].command["version"], 1)
        node.match_index[2] = len(node.log)
        node.check_commit()
        await renew
        self.assertEqual(await release, {"error": "lease_changed"})
        self.assertEqual(node.lease_version("x", "A"), 2)

    async def test_cas_and_lease_log_namespaces(self):
        node = await self.single_node()
        client = await self.client(node)
        owner = {"key": "x", "owner_id": "A"}
        await self.post(client, "/query", {"key": "x", "value": 1}, 200)
        await self.post(client, "/lock", {**owner, "ttl": 5}, 200)
        cas = {"key": "x", "expected": 1, "new": 2}
        await self.post(client, "/cas", cas, 200)
        self.assertEqual(node.log[-1].command, {"op": "cas", **cas})
        await self.post(client, "/release", owner, 200)
        self.assertEqual(node.log[-1].command["version"], 1)
        self.assertEqual(node.handle_get_log(), [{"key": "x", "value": 1}])

    async def test_validation(self):
        client = await self.client(await self.single_node())
        for path, payload in [
            ("/query", {"key": "x"}),
            ("/query", {"key": 1, "value": 1}),
            ("/cas", {"key": "x", "expected": None, "value": 10}),
            ("/cas", {"key": "x", "new": 10}),
            ("/lock", {"key": "x", "owner_id": "A"}),
            ("/lock", {"key": "", "owner_id": "A", "ttl": 1}),
            ("/lock", {"key": "x", "owner_id": "", "ttl": 1}),
            ("/lock", {"key": "x", "owner_id": "A", "ttl": 0}),
            ("/lock", {"key": "x", "owner_id": "A", "ttl": -1}),
            ("/lock", {"key": "x", "owner_id": "A", "ttl": 86401}),
            ("/lock", {"key": "x", "owner_id": "A", "ttl": True}),
            ("/lock", {"key": "x", "owner_id": "A", "ttl": "10"}),
            ("/release", {"key": "x", "owner": "A"}),
            ("/release", {"key": "", "owner_id": "A"}),
        ]:
            with self.subTest(path=path, payload=payload):
                await self.post(client, path, payload, 422)

        for body in ("{", "null", '{"key":"x","value":NaN}'):
            async with client.post(
                "/query",
                data=body,
                headers={"Content-Type": "application/json"},
            ) as response:
                self.assertEqual(response.status, 422)
        async with client.get("/query", params={"key": ""}) as response:
            self.assertEqual(response.status, 422)

        await self.post(client, "/query", {"key": "", "value": 1, "extra": True}, 200)
        await self.post(client, "/cas", {"key": "", "expected": 1, "new": 2}, 200)
        await self.post(client, "/lock", {"key": "x", "owner_id": "A", "ttl": 86400}, 200)

    async def test_redirect_and_unknown_leader(self):
        node = make_node(2, peers={1: MEMBERS[1], 3: MEMBERS[3]})
        self.addCleanup(node.stop)
        client = await self.client(node)
        self.assertEqual(
            await self.post(client, "/query", {"key": "x", "value": 1}, 503),
            {"error": "leader_unknown"},
        )

        node.leader_id = 1
        for path, payload in [
            ("/query", {"key": "x", "value": 1}),
            ("/cas", {"key": "x", "expected": 1, "new": 2}),
            ("/lock", {"key": "x", "owner_id": "A", "ttl": 1}),
            ("/release", {"key": "x", "owner_id": "A"}),
        ]:
            async with client.post(path, json=payload, allow_redirects=False) as response:
                self.assertEqual(response.status, 307)
                self.assertEqual(response.headers["Location"], "http://" + MEMBERS[1] + path)
        async with client.get("/query?key=a%20b", allow_redirects=False) as response:
            self.assertEqual(response.status, 307)
            self.assertIn("key=a%20b", response.headers["Location"])
        self.assertEqual(node.log, [])

    async def test_leader_not_ready(self):
        node = await self.single_node(ready=False)
        client = await self.client(node)
        self.assertEqual(await self.post(client, "/lock", {
            "key": "x", "owner_id": "A", "ttl": 1,
        }, 503), {"error": "leader_not_ready"})
        self.assertEqual(len(node.log), 1)

    async def test_timeout_and_entry_lost(self):
        node = await self.clustered_leader()
        client = await self.client(node)
        self.assertEqual(
            await self.post(client, "/query", {"key": "a", "value": 1}, 503),
            {"error": "apply_timeout"},
        )
        self.assertEqual(node.kv, {})

        request = asyncio.create_task(
            self.post(client, "/query", {"key": "b", "value": 2}, 409),
        )
        await wait_until(lambda: len(node.log) >= 3)
        node.become_follower(node.current_term + 1)
        self.assertEqual(await request, {"error": "entry_lost"})

    async def test_uncertain_lease_applies_after_replication(self):
        node = await self.clustered_leader()
        client = await self.client(node)
        payload = {"key": "resource", "owner_id": "A", "ttl": 5}
        self.assertEqual(
            await self.post(client, "/lock", payload, 503),
            {"error": "apply_timeout"},
        )
        self.assertEqual(node.leases, {})

        index = len(node.log)
        node.match_index[2] = index
        node.check_commit()
        await wait_until(lambda: node.last_applied == index)
        self.assertEqual(node.leases["resource"]["owner_id"], "A")

    async def test_release_after_expiry(self):
        node = await self.single_node()
        client = await self.client(node)
        payload = {"key": "resource", "owner_id": "A", "ttl": 0.1}
        await self.post(client, "/lock", payload, 200)
        deadline = node.leases["resource"]["expires_at_ns"]
        await wait_until(lambda: time.time_ns() >= deadline)
        self.assertEqual(await self.post(client, "/release", {
            "key": "resource", "owner_id": "A",
        }, 412), {"error": "owner_retired"})
        self.assertEqual(
            await self.post(client, "/lock", payload, 412),
            {"error": "owner_retired"},
        )

    async def test_leader_failover(self):
        nodes = {}
        down = set()
        for node_id in MEMBERS:
            peers = {peer: MEMBERS[peer] for peer in MEMBERS if peer != node_id}
            peer_client = DirectPeerClient(node_id, nodes, down)
            nodes[node_id] = make_node(
                node_id,
                peers=peers,
                client_timeout=1,
                peer_client=peer_client,
            )
            self.addCleanup(nodes[node_id].stop)

        old_leader = nodes[1]
        old_leader.become_candidate()
        await wait_until(lambda: old_leader.leader_ready, timeout=2)
        old_client = await self.client(old_leader)
        await self.post(old_client, "/lock", {
            "key": "resource", "owner_id": "A", "ttl": 2,
        }, 200)
        old_deadline = old_leader.leases["resource"]["expires_at_ns"]
        await wait_until(lambda: all(
            node.leases.get("resource", {}).get("owner_id") == "A"
            for node in nodes.values()
        ))

        down.add(1)
        old_leader.stop()
        new_leader = nodes[2]
        new_leader.become_candidate()
        await wait_until(lambda: new_leader.leader_ready, timeout=2)
        self.assertLess(time.time_ns(), old_deadline)
        self.assertGreaterEqual(new_leader.leases["resource"]["expires_at_ns"], old_deadline)

        client = await self.client(new_leader)
        b = {"key": "resource", "owner_id": "B", "ttl": 2}
        self.assertEqual(await self.post(client, "/lock", b, 412), {"error": "lease_held"})
        await wait_until(lambda: time.time_ns() >= new_leader.leases["resource"]["expires_at_ns"] + Node.LEASE_GRACE_NS)
        await self.post(client, "/lock", b, 200)
        self.assertEqual(await self.post(client, "/lock", {
            **b, "owner_id": "A",
        }, 412), {"error": "owner_retired"})

    async def test_log_replay_preserves_retirement_and_live_lease(self):
        original = await self.single_node()
        client = await self.client(original)
        await self.post(client, "/lock", {
            "key": "resource", "owner_id": "A", "ttl": 5,
        }, 200)
        await self.post(client, "/release", {
            "key": "resource", "owner_id": "A",
        }, 200)
        await self.post(client, "/lock", {
            "key": "resource", "owner_id": "B", "ttl": 5,
        }, 200)

        replayed = make_node()
        self.addCleanup(replayed.stop)
        for entry in original.log:
            replayed.apply_entry(entry.command)
        self.assertEqual(replayed.leases["resource"]["owner_id"], "B")
        self.assertEqual(
            replayed.apply_entry(lock_command("A"))["outcome"],
            "owner_retired",
        )
        self.assertEqual(
            replayed.apply_entry(lock_command("C"))["outcome"],
            "lease_held",
        )


if __name__ == "__main__":
    unittest.main()
