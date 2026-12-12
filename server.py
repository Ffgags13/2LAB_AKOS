"""CLI-скрипт одного ping/pong-сервера (файловый транспорт).

Пример:
    python server.py --name 9001 --file /tmp/pingpong.bin
    python server.py --name 9002 --file /tmp/pingpong.bin --max-connections 100
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys

from protocol import MAX_CONNECTIONS, READ_TIMEOUT, SEND_TIMEOUT
from server_core import Server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ping/pong сервер поверх общего файла.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--name", required=True, help="Имя сервера (например, 9001).")
    parser.add_argument("--file", required=True, help="Путь к общему файлу обмена.")
    parser.add_argument(
        "--max-connections", type=int, default=MAX_CONNECTIONS,
        help="Лимит одновременных соединений.",
    )
    parser.add_argument("--read-timeout", type=float, default=READ_TIMEOUT)
    parser.add_argument("--send-timeout", type=float, default=SEND_TIMEOUT)
    parser.add_argument("--accept-timeout", type=float, default=1.0)
    parser.add_argument(
        "--log-level", default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    if args.max_connections <= 0:
        print("Ошибка: --max-connections должен быть > 0", file=sys.stderr)
        return 2
    if args.read_timeout <= 0 or args.send_timeout <= 0 or args.accept_timeout <= 0:
        print("Ошибка: таймауты должны быть > 0", file=sys.stderr)
        return 2

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] server:%(name)s %(message)s",
    )
    log = logging.getLogger(args.name)

    try:
        server = Server(
            serverName=args.name,
            filepath=args.file,
            maxConnections=args.max_connections,
            readTimeout=args.read_timeout,
            sendTimeout=args.send_timeout,
            acceptTimeout=args.accept_timeout,
        )
    except (ValueError, OSError) as exc:
        log.error("Не удалось создать сервер: %s", exc)
        return 2

    def _shutdown(signum, frame):  # noqa: ARG001
        log.info("Сигнал %s: останавливаемся...", signum)
        server.shutdown()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    log.info("Сервер '%s' слушает файл %s", args.name, args.file)
    try:
        server.serveForever()
    except KeyboardInterrupt:
        server.shutdown()
    finally:
        log.info("Сервер '%s' остановлен.", args.name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())