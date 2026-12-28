"""Тесты CAS и распределённых блокировок на живом кластере (контракт openapi_lock.json).

Direct, 9 тестов. Узлы запущены как обычно (node1.sh, node2.sh, node3.sh):

    python cas_lock_load.py
    python cas_lock_load.py --tests cas-counter dining-philosophers

Toxiproxy, 11 тестов. Запустить toxiproxy-server, а узлы направить друг на друга через прокси.
Порт прокси для связи "узел A -> узел B" равен 20000 + A * 1000 + B:

    python -m raft --id 1 --port 8001 --peers 2=127.0.0.1:21002 3=127.0.0.1:21003
    python -m raft --id 2 --port 8002 --peers 1=127.0.0.1:22001 3=127.0.0.1:22003
    python -m raft --id 3 --port 8003 --peers 1=127.0.0.1:23001 2=127.0.0.1:23002
    python cas_lock_load.py --toxiproxy

Прокси скрипт создаёт сам, порядок запуска узлов и скрипта не важен.
"""

import argparse
import asyncio
import random
import time
import uuid
from urllib.parse import urlsplit

from aiohttp import ClientError, ClientSession, ClientTimeout

DEFAULT_NODES = ["http://127.0.0.1:8001", "http://127.0.0.1:8002", "http://127.0.0.1:8003"]
LEADER_TIMEOUT = 20  # сколько ждать готового лидера
EXPIRY_GRACE = 5  # за сколько после TTL ресурс обязан стать доступным
CLOCK_TOLERANCE = 0.05  # погрешность часов при проверке "не раньше срока"
NOT_ACCEPTED = ("leader_unknown", "leader_not_ready")  # команда точно не принята, повтор безопасен


class CheckFailed(Exception):
    pass


def check(condition, message):
    if not condition:
        raise CheckFailed(message)


def new_owner(name="owner"):
    return f"{name}-{uuid.uuid4().hex}"


async def run_all(*coroutines):
    """Как gather, но первая же ошибка останавливает остальных участников."""
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(coroutine) for coroutine in coroutines]
    except ExceptionGroup as error:
        raise error.exceptions[0] from None
    return [task.result() for task in tasks]


class Cluster:
    """Клиент кластера. Ответ любого метода: (status, body)."""

    def __init__(self, session, nodes, prefix):
        self.session = session
        self.nodes = nodes
        self.prefix = prefix
        self.turn = 0

    def key(self, name):
        return f"{self.prefix}:{name}"

    async def send(self, method, node, path, **kwargs):
        async with self.session.request(method, node + path, **kwargs) as response:
            if response.status == 307:
                return 307, {"location": response.headers["Location"]}
            return response.status, await response.json()

    async def call(self, method, path, node=None, **kwargs):
        # Явно заданный узел опрашиваем напрямую, иначе идём по кругу и следуем за 307.
        if node is not None:
            return await self.send(method, node, path, allow_redirects=False, **kwargs)
        deadline = time.perf_counter() + LEADER_TIMEOUT
        while True:
            self.turn += 1
            status, body = await self.send(
                method, self.nodes[self.turn % len(self.nodes)], path, **kwargs,
            )
            rejected = status == 503 and body.get("error") in NOT_ACCEPTED
            if not rejected or time.perf_counter() > deadline:
                return status, body
            await asyncio.sleep(0.05)

    async def get(self, key, node=None):
        return await self.call("GET", "/query", node, params={"key": key})

    async def put(self, key, value, node=None):
        return await self.call("POST", "/query", node, json={"key": key, "value": value})

    async def cas(self, key, expected, new, node=None):
        return await self.call(
            "POST", "/cas", node, json={"key": key, "expected": expected, "new": new},
        )

    async def lock(self, key, owner, ttl, node=None):
        return await self.call(
            "POST", "/lock", node, json={"key": key, "owner_id": owner, "ttl": ttl},
        )

    async def release(self, key, owner, node=None):
        return await self.call("POST", "/release", node, json={"key": key, "owner_id": owner})

    async def wait_leader(self, nodes=None):
        """Адрес узла, который подтвердил запись, то есть готового лидера с кворумом."""
        deadline = time.perf_counter() + LEADER_TIMEOUT
        answers = {}
        while time.perf_counter() < deadline:
            for node in nodes or self.nodes:
                try:
                    status, body = await self.put(self.key("barrier"), 1, node)
                except (ClientError, TimeoutError) as error:
                    status, body = None, type(error).__name__
                if status == 200:
                    return node
                answers[node] = f"{status} {body}"
            await asyncio.sleep(0.1)
        raise CheckFailed(f"за {LEADER_TIMEOUT} с не появился готовый лидер, ответы: {answers}")


def expect_ok(answer, what):
    status, body = answer
    check(status == 200, f"{what}: ожидался 200, получен {status} {body}")
    check(
        set(body) == {"leader_log_index"} and type(body["leader_log_index"]) is int,
        f"{what}: в ответе 200 ожидался только целый leader_log_index, получен {body}",
    )


def expect_error(answer, status, *errors, what):
    check(
        answer[0] == status and answer[1].get("error") in errors,
        f"{what}: ожидался {status} {' или '.join(errors)}, получен {answer[0]} {answer[1]}",
    )


async def expect_value(cluster, key, value, what):
    answer = await cluster.get(key)
    check(
        answer == (200, {"key": key, "value": value}),
        f"{what}: ожидалось значение {value!r}, получен ответ {answer}",
    )


async def acquire_after(cluster, key, owner, ttl, not_before, not_after, node=None):
    """Повторяет /lock, пока чужая аренда не истечёт. Раньше срока и слишком поздно - ошибка."""
    while True:
        answer = await cluster.lock(key, owner, ttl, node)
        now = time.perf_counter()
        if answer[0] == 200:
            check(
                now >= not_before - CLOCK_TOLERANCE,
                f"аренда выдана другому владельцу на {not_before - now:.3f} с раньше срока",
            )
            return now
        expect_error(answer, 412, "lease_held", what="захват занятого ресурса")
        check(now <= not_after, f"ресурс не освободился за {EXPIRY_GRACE} с после истечения TTL")
        await asyncio.sleep(0.05)


# ===== CAS =====

async def cas_basic(cluster):
    key = cluster.key("cas-basic")
    expect_error(await cluster.cas(key, None, 1), 404, "not_found", what="CAS без ключа")
    expect_error(await cluster.get(key), 404, "not_found", what="CAS не должен создавать ключ")

    expect_ok(await cluster.put(key, None), "запись null")
    await expect_value(cluster, key, None, "сохранённый null")
    expect_ok(await cluster.cas(key, None, 100), "CAS null -> 100")
    await expect_value(cluster, key, 100, "после CAS")

    expect_error(await cluster.cas(key, None, 0), 412, "mismatch", what="устаревшее expected")
    await expect_value(cluster, key, 100, "отклонённый CAS не меняет значение")
    expect_ok(await cluster.cas(key, 100, 100), "CAS на то же значение")

    for body in (
        {"key": key, "new": 1},
        {"key": key, "expected": 100},
        {"expected": 100, "new": 1},
        {"key": 1, "expected": 100, "new": 1},
    ):
        status, answer = await cluster.call("POST", "/cas", json=body)
        check(status == 422 and answer.get("detail"), f"CAS {body}: ожидался 422, получен {status}")
    await expect_value(cluster, key, 100, "невалидные запросы не меняют значение")
    return "контракт соблюдён"


async def cas_json(cluster):
    deep = {"leaf": [{}, [], "", 0, None]}
    deep_changed = {"leaf": [{}, [], "", 0, False]}
    for _ in range(20):
        deep, deep_changed = {"next": [deep]}, {"next": [deep_changed]}

    # (сценарий, сохранено, совпадающее expected, несовпадающие expected)
    scenarios = [
        ("порядок полей не важен",
         {"a": 1, "b": {"c": [1, 2], "d": "x"}},
         {"b": {"d": "x", "c": [1, 2]}, "a": 1},
         [{"a": 1, "b": {"c": [1, 2]}}, {"a": 1, "b": {"c": [1, 2], "d": "x"}, "e": 0}]),
        ("порядок массива важен",
         {"items": [1, [2, 3], {"id": 4}]},
         {"items": [1, [2, 3], {"id": 4}]},
         [{"items": [[2, 3], 1, {"id": 4}]}, {"items": [1, [3, 2], {"id": 4}]}, {"items": [1]}]),
        ("true и false - не числа",
         {"flags": [True, False]},
         {"flags": [True, False]},
         [{"flags": [1, False]}, {"flags": [True, 0]}, {"flags": ["true", "false"]}]),
        ("null, пустое и отсутствующее поле различны",
         {"value": None, "empty": {}},
         {"empty": {}, "value": None},
         [{"empty": {}}, {"value": None, "empty": []}, {"value": "", "empty": {}},
          {"value": 0, "empty": {}}, {"value": None, "empty": None}]),
        ("юникод и экранирование",
         {"ключ \"1\"": "строка\n\t\\ \u0000 \U0001f512", "": "\u00e9"},
         {"": "\u00e9", "ключ \"1\"": "строка\n\t\\ \u0000 \U0001f512"},
         [{"ключ \"1\"": "строка\n\t\\ \u0000 \U0001f512", "": "e"},
          {"ключ \"1\"": "строка", "": "\u00e9"}]),
        ("глубокая вложенность", deep, deep, [deep_changed, deep["next"]]),
    ]

    for number, (name, stored, equal, different) in enumerate(scenarios, start=1):
        key = cluster.key(f"cas-json:{number}")
        expect_ok(await cluster.put(key, stored), name)
        await expect_value(cluster, key, stored, name)
        for wrong in different:
            answer = await cluster.cas(key, wrong, "wrong")
            expect_error(answer, 412, "mismatch", what=f"{name}, expected={wrong!r}")
        await expect_value(cluster, key, stored, f"{name}: значение после отказов")
        expect_ok(await cluster.cas(key, equal, {"done": [number]}), name)
        await expect_value(cluster, key, {"done": [number]}, f"{name}: значение после CAS")
    return f"сценариев: {len(scenarios)}"


async def cas_contention(cluster, clients=20, rounds=50):
    key = cluster.key("cas-contention")
    current = {"round": 0, "winner": None}
    expect_ok(await cluster.put(key, current), "начальное значение")

    for number in range(1, rounds + 1):
        values = [{"round": number, "winner": client} for client in range(clients)]
        answers = await run_all(*(cluster.cas(key, current, value) for value in values))
        winners = [value for value, answer in zip(values, answers) if answer[0] == 200]
        check(len(winners) == 1, f"раунд {number}: победителей {len(winners)}, ответы {answers}")
        for answer in answers:
            if answer[0] != 200:
                expect_error(answer, 412, "mismatch", what=f"раунд {number}, проигравший")
        current = winners[0]
        await expect_value(cluster, key, current, f"раунд {number}")
    return f"{clients} участников x {rounds} раундов, в каждом ровно один победитель"


async def cas_counter(cluster, clients=10, increments=20):
    key = cluster.key("cas-counter")
    expect_ok(await cluster.put(key, 0), "начальное значение")
    written = []
    conflicts = 0

    async def client():
        nonlocal conflicts
        for _ in range(increments):
            while True:
                status, body = await cluster.get(key)
                check(status == 200, f"чтение счётчика: {status} {body}")
                value = body["value"]
                answer = await cluster.cas(key, value, value + 1)
                if answer[0] == 200:
                    written.append(value + 1)
                    break
                expect_error(answer, 412, "mismatch", what="увеличение счётчика")
                conflicts += 1

    await run_all(*(client() for _ in range(clients)))
    total = clients * increments
    check(sorted(written) == list(range(1, total + 1)), "есть потерянные или повторные увеличения")
    await expect_value(cluster, key, total, "итог счётчика")
    return f"счётчик={total}, конфликтов={conflicts}"


# ===== Аренда =====

async def lease_lock(cluster):
    key = cluster.key("lease-lock")
    a, b, c = new_owner("a"), new_owner("b"), new_owner("c")

    expect_ok(await cluster.lock(key, a, 60), "захват A")
    expect_error(await cluster.lock(key, b, 60), 412, "lease_held", what="захват занятого")
    expect_error(await cluster.release(key, b), 412, "owner_retired", what="чужое освобождение")
    expect_error(await cluster.lock(key, b, 60), 412, "lease_held", what="A всё ещё владеет")
    expect_ok(await cluster.release(key, a), "освобождение A")
    expect_error(await cluster.release(key, a), 412, "owner_retired", what="повторный release")
    expect_error(await cluster.lock(key, a, 60), 412, "owner_retired", what="старый токен A")

    ttl = 1
    sent = time.perf_counter()
    expect_ok(await cluster.lock(key, b, ttl), "захват B после освобождения")
    answered = time.perf_counter()
    await acquire_after(cluster, key, c, 60, sent + ttl, answered + ttl + EXPIRY_GRACE)
    expect_error(await cluster.lock(key, b, ttl), 412, "lease_held", "owner_retired",
                 what="истёкший токен B")
    expect_error(await cluster.release(key, b), 412, "owner_retired", "lease_changed",
                 what="release истёкшего B")
    expect_ok(await cluster.release(key, c), "освобождение C")

    valid = {"key": key, "owner_id": new_owner(), "ttl": 1}
    invalid = [("/lock", {**valid, "ttl": bad}) for bad in (0, -1, 86401, "10", None)]
    for path in ("/lock", "/release"):
        invalid += [(path, {**valid, "key": ""}), (path, {**valid, "owner_id": ""})]
    invalid += [("/lock", {"key": key, "owner_id": valid["owner_id"]}), ("/release", {"key": key})]
    for path, body in invalid:
        status, _ = await cluster.call("POST", path, json=body)
        check(status == 422, f"{path} {body}: ожидался 422, получен {status}")
    return "контракт соблюдён"


async def lease_contention(cluster, clients=20, rounds=10):
    key = cluster.key("lease-contention")
    for number in range(1, rounds + 1):
        owners = [new_owner(str(client)) for client in range(clients)]
        answers = await run_all(*(cluster.lock(key, owner, 60) for owner in owners))
        winners = [owner for owner, answer in zip(owners, answers) if answer[0] == 200]
        check(len(winners) == 1, f"раунд {number}: владельцев {len(winners)}, ответы {answers}")
        for answer in answers:
            if answer[0] != 200:
                expect_error(answer, 412, "lease_held", what=f"раунд {number}, проигравший")
        expect_ok(await cluster.release(key, winners[0]), f"раунд {number}, освобождение")
    return f"{clients} участников x {rounds} раундов, в каждом ровно один владелец"


async def lease_independent_keys(cluster, count=10):
    keys = [cluster.key(f"lease-independent:{number}") for number in range(count)]
    owners = [new_owner(str(number)) for number in range(count)]
    for answer in await run_all(*(cluster.lock(k, o, 60) for k, o in zip(keys, owners))):
        expect_ok(answer, "параллельный захват разных ключей")

    # Одноимённые данные живут отдельно от блокировок.
    expect_error(await cluster.get(keys[0]), 404, "not_found", what="/lock не создаёт KV-ключ")
    expect_ok(await cluster.put(keys[0], "data"), "запись под чужой блокировкой")

    freed = count // 2
    for key, owner in zip(keys[:freed], owners[:freed]):
        expect_ok(await cluster.release(key, owner), "освобождение половины ключей")
    for number, key in enumerate(keys):
        answer = await cluster.lock(key, new_owner("next"), 60)
        if number < freed:
            expect_ok(answer, "захват освобождённого ключа")
        else:
            expect_error(answer, 412, "lease_held", what="release другого ключа не влияет")
    for key, owner in zip(keys[freed:], owners[freed:]):
        expect_ok(await cluster.release(key, owner), "освобождение остальных ключей")
    await expect_value(cluster, keys[0], "data", "KV после операций с арендой")
    return f"ключей: {count}"


async def lease_renewal(cluster, renewals=3, rivals=3, ttl=3):
    key = cluster.key("lease-renewal")
    owner = new_owner("holder")
    window = None  # (не раньше, не позже): когда ресурс должен достаться сопернику
    taken = False
    attempts = 0
    started = sent = time.perf_counter()
    expect_ok(await cluster.lock(key, owner, ttl), "первый захват")

    async def holder():
        nonlocal sent, window
        for number in range(1, renewals + 1):
            deadline = sent + ttl
            await asyncio.sleep(max(0, sent + ttl / 2 - time.perf_counter()))
            sent = time.perf_counter()
            expect_ok(await cluster.lock(key, owner, ttl), f"продление {number}")
            answered = time.perf_counter()
            check(answered < deadline, f"продление {number} подтверждено позже прежнего дедлайна")
        window = sent + ttl, answered + ttl + EXPIRY_GRACE

    async def rival(number):
        nonlocal taken, attempts
        token = new_owner(f"rival{number}")
        while not taken:
            attempts += 1
            answer = await cluster.lock(key, token, 60)
            now = time.perf_counter()
            if answer[0] == 200:
                check(not taken, "после TTL ресурс получили два соперника")
                check(window is not None and now >= window[0] - CLOCK_TOLERANCE,
                      "соперник захватил ресурс до истечения продлённой аренды")
                taken = True
                return
            expect_error(answer, 412, "lease_held", what="соперник")
            check(window is None or now <= window[1],
                  f"ресурс не освободился за {EXPIRY_GRACE} с после последнего TTL")
            await asyncio.sleep(0.1)

    await run_all(holder(), *(rival(number) for number in range(rivals)))
    expect_error(await cluster.lock(key, owner, ttl), 412, "lease_held", "owner_retired",
                 what="токен прежнего владельца")
    return f"TTL {ttl} с удержан {window[0] - started:.1f} с, попыток соперников: {attempts}"


async def dining_philosophers(cluster, count=10, meals=20):
    forks = [cluster.key(f"fork:{number}") for number in range(count)]
    holders = [None] * count
    eaten = [0] * count
    ttl = 600  # больше лимита теста: аренда не должна истечь за время ожидания второй вилки

    async def take(philosopher, fork):
        owner = new_owner(f"philosopher{philosopher}")
        while True:
            answer = await cluster.lock(forks[fork], owner, ttl)
            if answer[0] == 200:
                check(holders[fork] is None,
                      f"вилка {fork} одновременно у философов {holders[fork]} и {philosopher}")
                holders[fork] = philosopher
                return owner
            expect_error(answer, 412, "lease_held", what=f"вилка {fork}")
            await asyncio.sleep(random.uniform(0.01, 0.05))

    async def put_back(philosopher, fork, owner):
        check(holders[fork] == philosopher, f"вилку {fork} перехватил философ {holders[fork]}")
        holders[fork] = None  # работа с вилкой закончена до отправки release
        expect_ok(await cluster.release(forks[fork], owner), f"освобождение вилки {fork}")

    async def philosopher(number):
        # Все берут сначала вилку с меньшим номером, поэтому кругового ожидания нет.
        first, second = sorted((number, (number + 1) % count))
        for _ in range(meals):
            first_owner = await take(number, first)
            second_owner = await take(number, second)
            await asyncio.sleep(random.uniform(0.001, 0.01))
            eaten[number] += 1
            await put_back(number, second, second_owner)
            await put_back(number, first, first_owner)

    try:
        await run_all(*(philosopher(number) for number in range(count)))
    except asyncio.CancelledError:
        print(f"    приёмов пищи до остановки: {eaten}")
        raise
    check(eaten == [meals] * count, f"не все поели: {eaten}")
    return f"{count} философов x {meals} приёмов пищи"


# ===== Отказ лидера (Toxiproxy) =====

class Toxiproxy:
    """Отдельный прокси на каждое направление между узлами."""

    def __init__(self, session, url, nodes):
        self.session = session
        self.url = url
        self.nodes = nodes
        addresses = {number: urlsplit(node).netloc for number, node in enumerate(nodes, start=1)}
        self.links = {
            (source, target): {
                "name": f"raft-{source}-{target}",
                "listen": f"127.0.0.1:{20000 + source * 1000 + target}",
                "upstream": address,
                "enabled": True,
            }
            for source in addresses for target, address in addresses.items() if source != target
        }

    async def post(self, path, body):
        async with self.session.post(self.url + path, json=body) as response:
            text = await response.text()
            check(response.status in (200, 201), f"Toxiproxy {path}: {response.status} {text}")

    async def switch(self, links, enabled):
        await run_all(*(
            self.post(f"/proxies/{self.links[link]['name']}", {"enabled": enabled})
            for link in links
        ))

    async def create(self):
        await self.post("/populate", list(self.links.values()))
        await self.restore()  # populate не включает уже существующий выключенный прокси

    async def restore(self):
        await self.switch(self.links, True)

    async def isolate(self, node):
        number = self.nodes.index(node) + 1
        await self.switch([link for link in self.links if number in link], False)

    async def check_routes(self, cluster):
        """307 ведёт на адрес лидера из --peers, поэтому по нему видно, что узлы идут через прокси."""
        listens = {link["listen"] for link in self.links.values()}
        for node in self.nodes:
            status, body = await cluster.get(cluster.key("route"), node)
            if status == 307:
                address = urlsplit(body["location"]).netloc
                check(address in listens,
                      f"{node} обращается к лидеру напрямую ({address}), а не через Toxiproxy: "
                      "проверьте --peers, команды запуска есть в начале cas_lock_load.py")


async def cas_leader_failover(cluster, toxiproxy):
    key = cluster.key("cas-failover")
    expect_ok(await cluster.put(key, "v0"), "начальное значение")
    old = await cluster.wait_leader()
    expect_ok(await cluster.cas(key, "v0", "v1"), "CAS до отказа")

    await toxiproxy.isolate(old)
    # У изолированного лидера нет кворума: он не вправе подтвердить запись.
    try:
        status, _ = await cluster.cas(key, "v1", "orphan", old)
        check(status != 200, "изолированный лидер подтвердил CAS без кворума")
    except (ClientError, TimeoutError):
        pass

    others = [node for node in cluster.nodes if node != old]
    new = await cluster.wait_leader(others)
    expect_error(await cluster.cas(key, "v0", "bad", new), 412, "mismatch", what="устаревший CAS")
    expect_ok(await cluster.cas(key, "v1", "v2", new), "подтверждённый v1 на новом лидере")

    await toxiproxy.restore()
    deadline = time.perf_counter() + LEADER_TIMEOUT
    while (await cluster.get(key, old))[0] != 307:
        check(time.perf_counter() < deadline, "прежний лидер не вернулся в кластер как follower")
        await asyncio.sleep(0.05)
    current = await cluster.wait_leader()
    await expect_value(cluster, key, "v2", "после восстановления сети")

    # Второй отказ: теперь кворум невозможен без вернувшегося узла, его журнал обязан догнать.
    await toxiproxy.isolate(current)
    others = [node for node in cluster.nodes if node != current]
    last = await cluster.wait_leader(others)
    expect_ok(await cluster.cas(key, "v2", "v3", last), "CAS с участием вернувшегося узла")

    await toxiproxy.restore()
    await cluster.wait_leader()
    return f"лидеры: {' -> '.join(urlsplit(node).netloc for node in (old, new, last))}"


async def lease_leader_failover(cluster, toxiproxy, ttl=15):
    key = cluster.key("lease-failover")
    a, b = new_owner("a"), new_owner("b")
    old = await cluster.wait_leader()
    sent = time.perf_counter()
    expect_ok(await cluster.lock(key, a, ttl), "захват A")
    answered = time.perf_counter()
    await asyncio.sleep(0.5)  # остальные узлы успевают применить аренду ещё до выборов

    await toxiproxy.isolate(old)
    new = await cluster.wait_leader([node for node in cluster.nodes if node != old])
    elected = time.perf_counter()
    check(elected < sent + ttl, f"новый лидер появился позже TTL ({elected - sent:.1f} с)")

    b_answered = await acquire_after(
        cluster, key, b, 60, sent + ttl, answered + ttl + EXPIRY_GRACE, new,
    )
    expect_error(await cluster.release(key, a, new), 412, "owner_retired", "lease_changed",
                 what="release истёкшего A")

    await toxiproxy.restore()
    await cluster.wait_leader()
    expect_error(await cluster.lock(key, new_owner("c"), 60), 412, "lease_held",
                 what="аренда B после восстановления сети")
    expect_ok(await cluster.release(key, b), "освобождение B")
    return f"выборы заняли {elected - answered:.1f} с, передача через {b_answered - sent:.1f} с"


# Имя -> (тест, лимит в секундах).
DIRECT_TESTS = {
    "cas-basic": (cas_basic, 30),
    "cas-json": (cas_json, 60),
    "cas-contention": (cas_contention, 180),
    "cas-counter": (cas_counter, 180),
    "lease-lock": (lease_lock, 60),
    "lease-contention": (lease_contention, 120),
    "lease-independent-keys": (lease_independent_keys, 60),
    "lease-renewal": (lease_renewal, 60),
    "dining-philosophers": (dining_philosophers, 90),
}
FAILOVER_TESTS = {
    "cas-leader-failover": (cas_leader_failover, 120),
    "lease-leader-failover": (lease_leader_failover, 120),
}


async def run_test(name, test, limit, *args):
    started = time.perf_counter()
    try:
        async with asyncio.timeout(limit):
            result = await test(*args)
        passed = True
    except TimeoutError:
        passed, result = False, f"не уложился в лимит {limit:.0f} с или узел не ответил"
    except CheckFailed as error:
        passed, result = False, str(error)
    except Exception as error:
        passed, result = False, f"{type(error).__name__}: {error}"
    elapsed = time.perf_counter() - started
    print(f"{'PASS' if passed else 'FAIL'} {name:<24} elapsed={elapsed:.3f}s {result}", flush=True)
    return passed


async def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("nodes", nargs="*", default=DEFAULT_NODES,
                        help="адреса узлов по порядку id (по умолчанию порты 8001-8003)")
    parser.add_argument("--toxiproxy", action="store_true", help="добавить тесты отказа лидера")
    parser.add_argument("--toxiproxy-url", default="http://127.0.0.1:8474")
    parser.add_argument("--tests", nargs="+", choices=[*DIRECT_TESTS, *FAILOVER_TESTS],
                        metavar="TEST", help="запустить только указанные тесты")
    parser.add_argument("--time-limit", type=float,
                        help="общий лимит в секундах (1200, с Toxiproxy 1500)")
    parser.add_argument("--timeout", type=float, default=10, help="таймаут одного запроса")
    args = parser.parse_args()

    nodes = [node.rstrip("/") for node in args.nodes]
    tests = DIRECT_TESTS | (FAILOVER_TESTS if args.toxiproxy else {})
    selected = args.tests or list(tests)
    if not args.toxiproxy and any(name in FAILOVER_TESTS for name in selected):
        parser.error("тестам отказа лидера нужен --toxiproxy")
    if args.toxiproxy and len(nodes) < 3:
        parser.error("для отказа лидера нужны хотя бы три узла")

    started = time.perf_counter()
    time_limit = args.time_limit or (1500 if args.toxiproxy else 1200)
    passed = 0

    async with ClientSession(timeout=ClientTimeout(total=args.timeout)) as session:
        cluster = Cluster(session, nodes, f"cas-lock:{time.time_ns()}")
        toxiproxy = Toxiproxy(session, args.toxiproxy_url.rstrip("/"), nodes)
        try:
            if args.toxiproxy:
                await toxiproxy.create()
            await cluster.wait_leader()
            if args.toxiproxy:
                await toxiproxy.check_routes(cluster)
        except (CheckFailed, ClientError, TimeoutError) as error:
            raise SystemExit(f"Кластер не готов: {type(error).__name__}: {error}")

        for name in selected:
            test, limit = tests[name]
            limit = min(limit, max(0, started + time_limit - time.perf_counter()))
            if name in DIRECT_TESTS:
                passed += await run_test(name, test, limit, cluster)
                continue
            try:
                passed += await run_test(name, test, limit, cluster, toxiproxy)
            finally:
                await toxiproxy.restore()

    print(f"\nSummary: passed={passed}/{len(selected)}, total={time.perf_counter() - started:.3f}s")
    if passed != len(selected):
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
