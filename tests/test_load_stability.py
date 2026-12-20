import asyncio
import os
import time
import unittest

from aiohttp import ClientSession, ClientTimeout


NODES = tuple(
    url.rstrip("/")
    for url in os.getenv(
        "RAFT_TEST_NODES",
        "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
    ).split(",")
    if url.strip()
)
DURATION = float(os.getenv("RAFT_LOAD_SECONDS", "5"))
WRITE_WORKERS = int(os.getenv("RAFT_LOAD_WRITERS", "3"))
READ_WORKERS = int(os.getenv("RAFT_LOAD_READERS", "9"))


class LoadStabilityTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.session = ClientSession(timeout=ClientTimeout(total=5))
        self.writes_completed = 0
        self.reads_completed = 0

    async def asyncTearDown(self):
        await self.session.close()

    async def request(self, method, url, **kwargs):
        async with self.session.request(method, url, **kwargs) as response:
            return response.status, await response.json()

    async def statuses(self):
        results = await asyncio.gather(
            *(self.request("GET", node + "/status") for node in NODES),
            return_exceptions=True,
        )
        if any(isinstance(result, Exception) for result in results):
            return None
        if any(status != 200 for status, _ in results):
            return None
        return [data for _, data in results]

    async def wait_for_stable_leader(self, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            statuses = await self.statuses()
            if statuses is not None:
                leaders = [
                    index for index, status in enumerate(statuses)
                    if status["role"] == "leader"
                ]
                leader_ids = {status["leader_id"] for status in statuses}
                if len(leaders) == 1 and len(leader_ids) == 1:
                    leader_index = leaders[0]
                    leader_id = statuses[leader_index]["leader_id"]
                    if leader_id is not None and leader_ids == {leader_id}:
                        return leader_index, leader_id, statuses[leader_index]["term"]
            await asyncio.sleep(0.05)
        self.fail("Cluster did not converge to one known leader; start all three nodes first")

    async def wait_applied(self, index, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            results = await asyncio.gather(
                *(self.request("GET", node + "/show-log") for node in NODES),
                return_exceptions=True,
            )
            if all(
                not isinstance(result, Exception)
                and result[0] == 200
                and result[1]["last_applied"] >= index
                for result in results
            ):
                return
            await asyncio.sleep(0.02)
        self.fail(f"Replicas did not apply log index {index} within {timeout} seconds")

    async def applied_values(self, node, target_index, expected_keys):
        status, data = await self.request("GET", node + "/show-log")
        if status != 200 or data["last_applied"] < target_index:
            return None

        values = {}
        for entry in data["entries"]:
            if not entry["is_applied"] or entry["index"] > target_index:
                continue
            command = entry["command"]
            if (
                isinstance(command, dict)
                and command.get("op") == "set"
                and command.get("key") in expected_keys
            ):
                values[command["key"]] = command["value"]
        return values

    async def test_leader_and_replicas_stable_under_load(self):
        self.assertGreaterEqual(len(NODES), 3)
        leader_index, leader_id, leader_term = await self.wait_for_stable_leader()
        leader_url = NODES[leader_index]

        prefix = f"load:{time.time_ns()}"
        stable_key = prefix + ":stable"
        stable_value = {"unchanged": True}
        expected = {stable_key: stable_value}
        latest_indexes = []

        status, data = await self.request(
            "POST",
            leader_url + "/query",
            json={"key": stable_key, "value": stable_value},
        )
        self.assertEqual(status, 200, data)
        latest_indexes.append(data["leader_log_index"])
        await self.wait_applied(data["leader_log_index"])

        leader_index, leader_id, leader_term = await self.wait_for_stable_leader()
        self.assertEqual(NODES[leader_index], leader_url)

        stop = asyncio.Event()
        failures = []

        def fail(message):
            failures.append(message)
            stop.set()

        async def writer(worker_id):
            key = f"{prefix}:writer:{worker_id}"
            sequence = 0
            try:
                while not stop.is_set():
                    sequence += 1
                    value = {"worker": worker_id, "sequence": sequence}
                    status, data = await self.request(
                        "POST",
                        leader_url + "/query",
                        json={"key": key, "value": value},
                    )
                    if status != 200:
                        fail(f"Writer {worker_id}: expected 200, got {status}: {data}")
                        return
                    expected[key] = value
                    latest_indexes.append(data["leader_log_index"])
                    self.writes_completed += 1
                    await asyncio.sleep(0)
            except Exception as error:
                fail(f"Writer {worker_id}: {type(error).__name__}: {error}")

        async def reader(worker_id):
            node_index = worker_id % len(NODES)
            try:
                while not stop.is_set():
                    node = NODES[node_index]
                    node_index = (node_index + 1) % len(NODES)
                    status, data = await self.request(
                        "GET",
                        node + "/query",
                        params={"key": stable_key},
                    )
                    if status != 200 or data != {"key": stable_key, "value": stable_value}:
                        fail(
                            f"Reader {worker_id} via {node}: "
                            f"expected stable value, got {status}: {data}"
                        )
                        return
                    self.reads_completed += 1
                    await asyncio.sleep(0)
            except Exception as error:
                fail(f"Reader {worker_id}: {type(error).__name__}: {error}")

        async def leader_monitor():
            try:
                while not stop.is_set():
                    statuses = await self.statuses()
                    if statuses is None:
                        fail("Leader monitor: a node did not return /status")
                        return
                    for index, status in enumerate(statuses):
                        if status["leader_id"] != leader_id:
                            fail(
                                f"Leader changed: node at {NODES[index]} reports "
                                f"{status}, expected leader_id={leader_id}"
                            )
                            return
                    current_leader = statuses[leader_index]
                    if (
                        current_leader["role"] != "leader"
                        or current_leader["term"] != leader_term
                    ):
                        fail(
                            f"Original leader changed state: {current_leader}; "
                            f"expected role=leader term={leader_term}"
                        )
                        return
                    await asyncio.sleep(0.05)
            except Exception as error:
                fail(f"Leader monitor: {type(error).__name__}: {error}")

        tasks = [
            asyncio.create_task(writer(worker_id))
            for worker_id in range(WRITE_WORKERS)
        ]
        tasks.extend(
            asyncio.create_task(reader(worker_id))
            for worker_id in range(READ_WORKERS)
        )
        tasks.append(asyncio.create_task(leader_monitor()))

        try:
            await asyncio.wait_for(stop.wait(), timeout=DURATION)
        except TimeoutError:
            pass
        finally:
            stop.set()
            await asyncio.gather(*tasks)

        self.assertFalse(failures, "\n".join(failures))
        self.assertGreater(self.writes_completed, 0)
        self.assertGreater(self.reads_completed, 0)

        target_index = max(latest_indexes)
        deadline = time.monotonic() + 10
        while True:
            states = await asyncio.gather(
                *(
                    self.applied_values(node, target_index, expected.keys())
                    for node in NODES
                ),
                return_exceptions=True,
            )
            if all(not isinstance(state, Exception) and state == expected for state in states):
                break
            if time.monotonic() >= deadline:
                self.fail(f"Replicas diverged after writes; expected {expected}, got {states}")
            await asyncio.sleep(0.02)

        print(
            f"\nLoad completed: {self.writes_completed} writes, "
            f"{self.reads_completed} reads; leader {leader_id} stayed at term {leader_term}; "
            f"all replicas applied index {target_index}"
        )


if __name__ == "__main__":
    unittest.main()
