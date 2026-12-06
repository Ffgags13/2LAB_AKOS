"""Логика TCP-клиента для обмена ping/pong.

Модуль не работает с сокетами напрямую: сетевые операции выполняет
transport.py. Формат сообщений и классы ошибок предоставляет protocol.py.
"""

from dataclasses import dataclass, field
from threading import Event
from typing import TypeAlias

from protocol import (
    CONNECT_TIMEOUT,
    MAX_RETRIES,
    READ_TIMEOUT,
    ProtocolConnectionResetError,
    ProtocolError,
    ProtocolTimeoutError,
    backoff_delay,
    make_ping,
    validate_response,
)

Address: TypeAlias = tuple[str, int]

STATUS_OK = "ok"
STATUS_ALL_SERVERS_DOWN = "all_servers_down"
STATUS_PROTOCOL_ERROR = "protocol_error"
STATUS_INTERRUPTED = "interrupted"


def parse_servers(text: str) -> list[Address]:
    """Разбирает список адресов вида 'host:port,host:port'.

    IPv6-адреса должны быть заключены в квадратные скобки:
    '[::1]:9001'. При неверном формате выбрасывает ValueError.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Нужно указать хотя бы один адрес сервера.")

    servers: list[Address] = []

    for item in text.split(","):
        item = item.strip()
        if not item:
            raise ValueError("В списке серверов обнаружен пустой адрес.")

        if item.startswith("["):
            closing = item.find("]")
            if closing == -1 or closing + 1 >= len(item):
                raise ValueError(f"Некорректный IPv6-адрес: {item!r}")
            if item[closing + 1] != ":":
                raise ValueError(f"После IPv6-адреса ожидается порт: {item!r}")
            host = item[1:closing].strip()
            port_text = item[closing + 2:].strip()
        else:
            host, separator, port_text = item.rpartition(":")
            if not separator or ":" in host:
                raise ValueError(
                    f"Некорректный адрес {item!r}; ожидается host:port "
                    "или [IPv6]:port."
                )
            host = host.strip()
            port_text = port_text.strip()

        if not host:
            raise ValueError(f"В адресе {item!r} не указано имя хоста.")

        try:
            port = int(port_text)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Некорректный порт в адресе {item!r}.") from exc

        if not 1 <= port <= 65535:
            raise ValueError(f"Порт в адресе {item!r} должен быть от 1 до 65535.")

        servers.append((host, port))

    return servers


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
    # Дополнительное поле: в api.md итоговый статус описан,
    # но в исходном перечне полей ClientStats для него нет места.
    status: str = STATUS_OK

    def summary(self) -> str:
        """Возвращает компактную сводку статистики."""
        errors_text = (
            ", ".join(f"{code}: {count}" for code, count in sorted(self.errors.items()))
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
    """Клиент, который выполняет ping/pong-циклы с одним или несколькими серверами."""

    def __init__(
        self,
        client_id: str,
        servers: list[Address],
        read_timeout: float = READ_TIMEOUT,
        connect_timeout: float = CONNECT_TIMEOUT,
        retries: int = MAX_RETRIES,
    ) -> None:
        if not isinstance(client_id, str) or not client_id.strip():
            raise ValueError("client_id должен быть непустой строкой.")
        if not servers:
            raise ValueError("Список servers не должен быть пустым.")
        if read_timeout <= 0:
            raise ValueError("read_timeout должен быть больше нуля.")
        if connect_timeout <= 0:
            raise ValueError("connect_timeout должен быть больше нуля.")
        if not isinstance(retries, int) or retries < 0:
            raise ValueError("retries должен быть целым неотрицательным числом.")

        checked_servers: list[Address] = []
        for address in servers:
            if (
                not isinstance(address, (tuple, list))
                or len(address) != 2
                or not isinstance(address[0], str)
                or not address[0].strip()
                or not isinstance(address[1], int)
                or isinstance(address[1], bool)
                or not 1 <= address[1] <= 65535
            ):
                raise ValueError(f"Некорректный адрес сервера: {address!r}")
            checked_servers.append((address[0].strip(), address[1]))

        self.client_id = client_id.strip()
        self.servers = checked_servers
        self.read_timeout = float(read_timeout)
        self.connect_timeout = float(connect_timeout)
        self.retries = retries

        self.stats = ClientStats(client_id=self.client_id)
        self._stop_event = Event()
        self._current_server_index = 0
        self.last_status = STATUS_OK

    def _connect(self, address: Address):
        """Создаёт соединение через transport.py.

        Импорт отложен, чтобы client_core.py можно было импортировать и
        тестировать до появления transport.py в репозитории.
        """
        from transport import connect

        host, port = address
        return connect(host, port, timeout=self.connect_timeout)

    def _record_error(self, exc: ProtocolError) -> None:
        """Добавляет ошибку в общую статистику."""
        code = getattr(exc, "code", "protocol")
        self.stats.errors[code] = self.stats.errors.get(code, 0) + 1

        if isinstance(exc, ProtocolTimeoutError):
            self.stats.timeouts += 1

    def _try_server(self, address: Address) -> str:
        """Выполняет одну попытку ping/pong с указанным сервером.

        Возвращает STATUS_OK при успехе. Ошибки протокола передаются
        в run_cycle(), где определяется стратегия повтора или failover.
        """
        with self._connect(address) as connection:
            connection.send_message(make_ping())
            response = connection.recv_message(timeout=self.read_timeout)

            if response is None:
                raise ProtocolConnectionResetError(
                    "Сервер закрыл соединение, не отправив ответ."
                )

            validate_response(response)

        return STATUS_OK

    def run_cycle(self) -> str:
        """Выполняет один логический цикл с повторами и переключением серверов."""
        self.stats.cycles += 1

        if self._stop_event.is_set():
            return self._set_status(STATUS_INTERRUPTED)

        server_count = len(self.servers)
        start_index = self._current_server_index

        for server_offset in range(server_count):
            if self._stop_event.is_set():
                return self._set_status(STATUS_INTERRUPTED)

            server_index = (start_index + server_offset) % server_count
            address = self.servers[server_index]

            # Переключение учитывается при переходе на очередной сервер,
            # но не при первой попытке цикла.
            if server_offset > 0:
                self.stats.failovers += 1

            for attempt in range(self.retries + 1):
                if self._stop_event.is_set():
                    return self._set_status(STATUS_INTERRUPTED)

                try:
                    self._try_server(address)
                except ProtocolError as exc:
                    self._record_error(exc)

                    # Ошибка с retryable=True: повторяем тот же сервер,
                    # пока не исчерпано число дополнительных попыток.
                    if exc.retryable:
                        if attempt < self.retries:
                            self.stats.retries += 1
                            delay = backoff_delay(attempt)
                            if self._stop_event.wait(delay):
                                return self._set_status(STATUS_INTERRUPTED)
                            continue

                        # Попытки на этом сервере исчерпаны — следующий сервер.
                        break

                    # Базовый ProtocolError (например, ошибка DNS) по
                    # README считается недоступностью текущего сервера.
                    # Остальные неретрайные ошибки означают проблему протокола.
                    if type(exc) is ProtocolError:
                        break

                    return self._set_status(STATUS_PROTOCOL_ERROR)

                else:
                    self._current_server_index = server_index
                    self.stats.successes += 1
                    return self._set_status(STATUS_OK)

        return self._set_status(STATUS_ALL_SERVERS_DOWN)

    def run(self, cycles: int = 1, pause: float = 0.0) -> ClientStats:
        """Выполняет заданное количество циклов и возвращает статистику."""
        if not isinstance(cycles, int) or cycles < 0:
            raise ValueError("cycles должно быть целым неотрицательным числом.")
        if pause < 0:
            raise ValueError("pause не может быть отрицательным.")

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

        self.stats.status = overall_status
        self.last_status = overall_status
        return self.stats

    def stop(self) -> None:
        """Запрашивает остановку; безопасно вызывать из другого потока."""
        self._stop_event.set()

    def _set_status(self, status: str) -> str:
        self.last_status = status
        self.stats.status = status
        return status
