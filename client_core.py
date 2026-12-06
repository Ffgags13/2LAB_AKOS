"""Логика клиента ping/pong через общий файл.

Клиент использует Node и Connection из transport.py.
Формат сообщений и ошибки предоставляет protocol.py.
"""

from dataclasses import dataclass, field
from threading import Event
from typing import TYPE_CHECKING

from protocol import (
    DEFAULT_CYCLE_PAUSE,
    MAX_RETRIES,
    READ_TIMEOUT,
    SEND_TIMEOUT,
    STATUS_ALL_SERVERS_DOWN,
    STATUS_INTERRUPTED,
    STATUS_OK,
    STATUS_PROTOCOL_ERROR,
    ProtocolError,
    ProtocolTimeoutError,
    backoff_delay,
    make_ping,
    validate_response,
)

if TYPE_CHECKING:
    from transport import Node


@dataclass
class ClientStats:
    """Счётчики работы одного клиента."""

    client_id: str
    cycles: int = 0
    successes: int = 0
    timeouts: int = 0
    retries: int = 0
    failovers: int = 0
    errors: dict[str, int] = field(default_factory=dict)
    status: str = STATUS_OK

    def summary(self) -> str:
        """Возвращает краткую текстовую сводку."""
        errors_text = (
            ", ".join(
                f"{code}: {count}"
                for code, count in sorted(self.errors.items())
            )
            if self.errors
            else "нет"
        )
        return (
            f"client={self.client_id} status={self.status} "
            f"cycles={self.cycles} successes={self.successes} "
            f"timeouts={self.timeouts} retries={self.retries} "
            f"failovers={self.failovers} errors=[{errors_text}]"
        )


class Client:
    """Клиент, выполняющий ping/pong-циклы через общий файл."""

    def __init__(
        self,
        client_id: str,
        filepath: str,
        servers: list["Node"],
        read_timeout: float = READ_TIMEOUT,
        send_timeout: float = SEND_TIMEOUT,
        retries: int = MAX_RETRIES,
    ) -> None:
        if not isinstance(client_id, str) or not client_id.strip():
            raise ValueError("client_id должен быть непустой строкой.")
        if not isinstance(filepath, str) or not filepath.strip():
            raise ValueError("filepath должен быть непустым путём к общему файлу.")
        if not servers:
            raise ValueError("Список servers не должен быть пустым.")
        if read_timeout <= 0:
            raise ValueError("read_timeout должен быть больше нуля.")
        if send_timeout <= 0:
            raise ValueError("send_timeout должен быть больше нуля.")
        if not isinstance(retries, int) or isinstance(retries, bool) or retries < 0:
            raise ValueError("retries должен быть целым неотрицательным числом.")

        # Отложенный импорт не позволяет создавать циклическую зависимость
        # между типами протокола и транспортом.
        from transport import Node, NodeRole

        checked_servers = []
        for server in servers:
            if not isinstance(server, Node):
                raise ValueError(
                    "Каждый сервер должен быть объектом Node.server(name)."
                )
            if server.role is not NodeRole.SERVER:
                raise ValueError("В списке servers допускаются только серверные узлы.")
            checked_servers.append(server)

        self.client_id = client_id.strip()
        self.filepath = filepath
        self.client = Node.client(self.client_id)
        self.servers = checked_servers
        self.read_timeout = float(read_timeout)
        self.send_timeout = float(send_timeout)
        self.retries = retries

        self.stats = ClientStats(client_id=self.client_id)
        self._stop_event = Event()
        self._current_server_index = 0
        self.last_status = STATUS_OK

    def _try_server(self, server: "Node") -> str:
        """Выполняет одну попытку обмена с сервером.

        Исключения ProtocolError передаются в run_cycle(), где выбирается
        стратегия повтора или переключения на другой сервер.
        """
        from transport import Connection

        with Connection.connect(self.filepath, self.client, server) as connection:
            connection.sendMessage(make_ping(), self.send_timeout)
            try:
                response = connection.recvMessage(self.read_timeout)
            except ProtocolTimeoutError:
                # Если ответ не пришёл, удаляем оставшийся в очереди ping.
                # Ошибку очистки не подменяем исходным таймаутом.
                try:
                    connection.discardOutgoing(self.send_timeout)
                except ProtocolError:
                    pass
                raise

            validate_response(response)

        return STATUS_OK

    def _record_error(self, exc: ProtocolError) -> None:
        """Учитывает ошибку в статистике."""
        code = getattr(exc, "code", "protocol")
        self.stats.errors[code] = self.stats.errors.get(code, 0) + 1
        if isinstance(exc, ProtocolTimeoutError):
            self.stats.timeouts += 1

    def _set_status(self, status: str) -> str:
        self.last_status = status
        self.stats.status = status
        return status

    def run_cycle(self) -> str:
        """Выполняет один цикл: попытки, повторы и failover."""
        self.stats.cycles += 1

        if self._stop_event.is_set():
            return self._set_status(STATUS_INTERRUPTED)

        server_count = len(self.servers)
        start_index = self._current_server_index

        for server_offset in range(server_count):
            if self._stop_event.is_set():
                return self._set_status(STATUS_INTERRUPTED)

            server_index = (start_index + server_offset) % server_count
            server = self.servers[server_index]

            if server_offset > 0:
                self.stats.failovers += 1

            for attempt in range(self.retries + 1):
                if self._stop_event.is_set():
                    return self._set_status(STATUS_INTERRUPTED)

                try:
                    self._try_server(server)
                except ProtocolError as exc:
                    self._record_error(exc)

                    if exc.retryable:
                        if attempt < self.retries:
                            self.stats.retries += 1
                            if self._stop_event.wait(backoff_delay(attempt)):
                                return self._set_status(STATUS_INTERRUPTED)
                            continue
                        # На этом сервере попытки закончились.
                        break

                    return self._set_status(STATUS_PROTOCOL_ERROR)
                else:
                    self._current_server_index = server_index
                    self.stats.successes += 1
                    return self._set_status(STATUS_OK)

        return self._set_status(STATUS_ALL_SERVERS_DOWN)

    def run(
        self,
        cycles: int = 1,
        pause: float = DEFAULT_CYCLE_PAUSE,
    ) -> ClientStats:
        """Выполняет заданное число циклов и возвращает статистику."""
        if not isinstance(cycles, int) or isinstance(cycles, bool) or cycles < 0:
            raise ValueError("cycles должно быть целым неотрицательным числом.")
        if pause < 0:
            raise ValueError("pause не может быть отрицательным.")

        # run() можно вызывать повторно после завершения предыдущего запуска.
        self._stop_event.clear()
        overall_status = STATUS_OK

        try:
            for cycle_number in range(cycles):
                if self._stop_event.is_set():
                    overall_status = STATUS_INTERRUPTED
                    break

                cycle_status = self.run_cycle()

                if cycle_status == STATUS_INTERRUPTED:
                    overall_status = STATUS_INTERRUPTED
                    break
                if cycle_status == STATUS_PROTOCOL_ERROR:
                    overall_status = STATUS_PROTOCOL_ERROR
                elif (
                    cycle_status == STATUS_ALL_SERVERS_DOWN
                    and overall_status == STATUS_OK
                ):
                    overall_status = STATUS_ALL_SERVERS_DOWN

                if cycle_number < cycles - 1 and pause > 0:
                    if self._stop_event.wait(pause):
                        overall_status = STATUS_INTERRUPTED
                        break

        except KeyboardInterrupt:
            self.stop()
            overall_status = STATUS_INTERRUPTED

        self._set_status(overall_status)
        return self.stats

    def stop(self) -> None:
        """Запрашивает остановку клиента."""
        self._stop_event.set()
