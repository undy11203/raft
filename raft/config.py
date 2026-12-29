import argparse
from dataclasses import dataclass
from pathlib import Path

@dataclass
class Config:
    node_id: int
    host: str
    port: int
    peers: dict[int, str] # host:port всех узлов кластера
    data_dir: Path # путь до директории с журналами и всяким
    election_timeout: tuple[float, float] # диапозон когда стоит проводить выборы
    heartbeat_interval: float # heartbeat
    rpc_timeout: float
    client_timeout: float
    log_level: str = "INFO"
    client_peers: dict[int, str] | None = None  # Прямые адреса для HTTP 307

def parse_args(argv: list[str] | None = None) -> Config:
    parser = argparse.ArgumentParser(prog="Raft'овый узел", description="Один из узлов")
    parser.add_argument("--id", type=int, help="id этого узла")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int)
    parser.add_argument("--peers", nargs="*", default=[], metavar="ID=HOST:PORT",
                        help="остальные узлы кластера, например 2=127.0.0.1:8002 3=127.0.0.1:8003")
    parser.add_argument("--self-ip")
    parser.add_argument("--self-port", type=int)
    parser.add_argument("--other-ports", type=int, nargs="*", default=[])
    parser.add_argument("--bind-host")
    parser.add_argument("--peer-endpoints", nargs="*", default=[], metavar="PORT=HOST:PORT")
    parser.add_argument("--data-dir", type=Path,
                        help="папка для данных (по умолчанию data/node<ID>)")
    parser.add_argument("--election-timeout", type=int, nargs=2, default=None,
                        metavar=("MIN_MS", "MAX_MS"), help="Временной диапозон выбора лидера")
    parser.add_argument("--heartbeat", type=int, default=50, metavar="MS", help="Частота проверки связи")
    parser.add_argument("--rpc-timeout", type=int, default=None, metavar="MS", help="Через сколько решать что узел упал")
    parser.add_argument("--client-timeout", type=int, default=None, metavar="MS", help="Сколько ждать commit и apply клиентской команды")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING"])

    args = parser.parse_args(argv)

    new_format = (
        args.self_ip is not None
        or args.self_port is not None
        or args.bind_host is not None
        or bool(args.other_ports)
        or bool(args.peer_endpoints)
    )
    client_peers = None
    if new_format:
        if args.self_ip is None or args.self_port is None:
            parser.error("для нового формата нужны --self-ip и --self-port")
        if args.id is not None or args.port is not None or args.host is not None or args.peers:
            parser.error("новый формат нельзя совмещать с --id, --port, --host и --peers")

        ports = [args.self_port, *args.other_ports]
        if any(not 0 < port <= 65535 for port in ports):
            parser.error("порты должны быть в диапазоне 1..65535")
        if len(ports) != len(set(ports)):
            parser.error("порты узлов не должны повторяться")

        ids = {port: index for index, port in enumerate(sorted(ports), start=1)}
        endpoints = {}
        for endpoint in args.peer_endpoints:
            try:
                port_text, address = endpoint.split("=", 1)
                peer_port = int(port_text)
                endpoint_host, endpoint_port_text = address.rsplit(":", 1)
                endpoint_port = int(endpoint_port_text)
                if not endpoint_host or not 0 < endpoint_port <= 65535:
                    raise ValueError
            except ValueError:
                parser.error(f"неверный endpoint {endpoint}, нужен формат PORT=HOST:PORT")
            if peer_port in endpoints:
                parser.error(f"endpoint для порта {peer_port} указан повторно")
            endpoints[peer_port] = address

        if set(endpoints) != set(args.other_ports):
            parser.error("--peer-endpoints должен содержать по одному адресу для каждого --other-ports")

        # Все узлы на одном хосте. Toxiproxy используется только для Raft RPC.
        client_peers = {ids[port]: f"{args.self_ip}:{port}" for port in args.other_ports}
        args.id = ids[args.self_port]
        args.host = args.bind_host or args.self_ip
        args.port = args.self_port
        args.peers = [f"{ids[port]}={endpoints[port]}" for port in args.other_ports]
    else:
        if args.id is None or args.port is None:
            parser.error("нужны --id и --port либо --self-ip и --self-port")
        args.host = args.host or "127.0.0.1"

    peers: dict[int, str] = {}
    for peer in args.peers:
        try:
            peer_id_str, address = peer.split("=", 1)
            peer_id = int(peer_id_str)
            _, port = address.rsplit(":", 1)
            int(port)
        except ValueError:
            parser.error(f"неверный пир {peer}, нужен формат ID=HOST:PORT")
        if peer_id == args.id:
            parser.error(f"в --peers указан собственный id {peer_id}")
        peers[peer_id] = address

    # У прямого запуска сохраняются прежние значения. Явные флаги имеют приоритет.
    via_proxy = bool(args.peer_endpoints)
    if args.rpc_timeout is None:
        args.rpc_timeout = 22000 if via_proxy else 100
    if args.client_timeout is None:
        args.client_timeout = 27000 if via_proxy else 2000
    min_ms, max_ms = args.election_timeout or ((10000, 14000) if via_proxy else (500, 1000))
    if not 0 < min_ms <= max_ms:
        parser.error("--election-timeout: нужно 0 < MIN_MS <= MAX_MS")

    return Config(
        node_id=args.id,
        host=args.host,
        port=args.port,
        peers=peers,
        client_peers=client_peers,
        data_dir=args.data_dir or Path("data") / f"node{args.id}",
        election_timeout=(min_ms / 1000, max_ms / 1000),
        heartbeat_interval=args.heartbeat / 1000,
        rpc_timeout=args.rpc_timeout / 1000,
        client_timeout=args.client_timeout / 1000,
        log_level=args.log_level,
    )
