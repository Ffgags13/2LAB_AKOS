"""CLI-скрипт ping/pong-клиента поверх общего файла.

Примеры:
    python client.py --file /tmp/pingpong.bin --servers 9001,9002,9003 --cycles 3
    python client.py --file /tmp/pingpong.bin --servers 9001 --clients 5 --cycles 10
"""

from __future__ import annotations

import argparse
import logging
import sys
import threading

from client_core import Client
from protocol import CONNECT_TIMEOUT, DEFAULT_CYCLE_PAUSE, MAX_RETRIES, READ_TIMEOUT
from transport import Connection, Node


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ping/pong клиент поверх общего файла с failover и повторами.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--file", required=True, help="Путь к общему файлу обмена.")
    parser.add_argument(
        "--servers", required=True,
        help="Имена серверов через запятую, например 9001,9002,9003.",
    )
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--pause", type=float, default=DEFAULT_CYCLE_PAUSE)
    parser.add_argument("--timeout", type=float, default=READ_TIMEOUT)
    parser.add_argument("--connect-timeout", type=float, default=CONNECT_TIMEOUT)
    parser.add_argument("--retries", type=int, default=MAX_RETRIES)
    parser.add_argument("--clients", type=int, default=1,
                        help="Число параллельных клиентов (уникальные client_id).")
    parser.add_argument(
        "--log-level", default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser


def _parse_server_names(text: str) -> list[str]:
    names = [item.strip() for item in text.split(",")]
    if not names or any(not n for n in names):
        raise ValueError("Список серверов пуст или содержит пустое имя.")
    return names


def _server_name_to_address(name: str) -> tuple[str, int]:
    """client_core.Client ждёт (host, port). host = имя сервера,
    port — заглушка для прохождения валидации (не используется в файловом транспорте)."""
    try:
        port = int(name)
    except ValueError:
        port = abs(hash(name)) % 65535 + 1
    return (name, port)


def _patch_file_transport(client: Client, filepath: str) -> None:
    """Подменяет Client._connect на файловое Connection.connect."""

    def _connect(self, address):
        server_name = address[0]
        return Connection.connect(
            filepath,
            Node.client(self.client_id),
            Node.server(server_name),
        )

    client._connect = _connect.__get__(client, Client)


def _run_one(client: Client, cycles: int, pause: float) -> None:
    stats = client.run(cycles=cycles, pause=pause)
    print(stats.summary(), flush=True)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] client %(message)s",
    )

    try:
        server_names = _parse_server_names(args.servers)
    except ValueError as exc:
        print(f"Ошибка в --servers: {exc}", file=sys.stderr)
        return 2

    if args.clients <= 0:
        print("Ошибка: --clients должен быть > 0", file=sys.stderr)
        return 2
    if args.cycles < 0:
        print("Ошибка: --cycles должен быть >= 0", file=sys.stderr)
        return 2
    if args.timeout <= 0 or args.connect_timeout <= 0:
        print("Ошибка: таймауты должны быть > 0", file=sys.stderr)
        return 2

    addresses = [_server_name_to_address(name) for name in server_names]

    clients = [
        Client(
            client_id=f"client-{i + 1}",
            servers=addresses,
            read_timeout=args.timeout,
            connect_timeout=args.connect_timeout,
            retries=args.retries,
        )
        for i in range(args.clients)
    ]
    for c in clients:
        _patch_file_transport(c, args.file)

    threads = [
        threading.Thread(target=_run_one, args=(c, args.cycles, args.pause), daemon=False)
        for c in clients
    ]

    interrupted = False
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        interrupted = True
        for c in clients:
            c.stop()
        for t in threads:
            t.join(timeout=5.0)
        print("Прервано пользователем (Ctrl+C).", file=sys.stderr)

    if interrupted:
        return 130
    return 0 if all(c.last_status == "ok" for c in clients) else 1


if __name__ == "__main__":
    raise SystemExit(main())