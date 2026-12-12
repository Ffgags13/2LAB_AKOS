from protocol import (
    MAX_CONNECTIONS,
    READ_TIMEOUT,
    SEND_TIMEOUT,
    ProtocolError,
    ProtocolTimeoutError,
    make_error,
    make_pong,
    validate_request,
)
from transport import Connection, Node
import threading

class ClientHandler:
    def __init__(self, conn: Connection, readTimeout: float, sendTimeout: float, onFinish):
        self.__conn = conn
        self.__readTimeout = readTimeout
        self.__sendTimeout = sendTimeout
        self.__onFinish = onFinish

    def handle(self):
        try:
            # 1. Читаем единственный запрос, ради которого accept() создал этот Connection
            msg = self.__conn.recvMessage(self.__readTimeout)

            # 2. Проверяем и формируем ответ ("pong" или "error:...")
            reply = process_request(msg)

            # 3. Отправляем ответ клиенту в файл
            self.__conn.sendMessage(reply, self.__sendTimeout)

        except ProtocolError:
            # Логируем ошибку, наружу исключения не выпускаем
            pass
        finally:
            # 4. Обязательно освобождаем слот клиента в сервере и закрываем Connection
            self.__onFinish(self.__conn.client)
            self.__conn.close()


def process_request(message: str) -> str:
    """Чистая функция обработки запроса. Возвращает строку ответа."""
    if not message or not message.strip():
        return make_error("invalid", "empty message")
    if validate_request(message):
        return make_pong()
    return make_error("unknown_command", f"unknown command: {message}")


class Server:
    """Сервер, принимающий запросы клиентов через общий файл."""

    def __init__(
        self,
        serverName: str,
        filepath: str,
        maxConnections: int = MAX_CONNECTIONS,
        readTimeout: float = READ_TIMEOUT,
        sendTimeout: float = SEND_TIMEOUT,
        acceptTimeout: float = 1.0,
    ) -> None:
        if maxConnections <= 0:
            raise ValueError("maxConnections must be > 0")

        self.server: Node = Node.server(serverName)
        self.filepath = filepath
        self.maxConnections = maxConnections
        self.readTimeout = readTimeout
        self.sendTimeout = sendTimeout
        self.acceptTimeout = acceptTimeout

        self.existConnections: list[Node] = []
        self._lock = threading.Lock()
        self._stopEvent = threading.Event()
        self._threads: list[threading.Thread] = []

    @property
    def activeConnections(self) -> int:
        with self._lock:
            return len(self.existConnections)

    def _releaseClient(self, client: Node) -> None:
        """Удаляет клиента из списка активных подключений после завершения работы."""
        with self._lock:
            if client in self.existConnections:
                self.existConnections.remove(client)

    def _getExistConnectionsSnapshot(self) -> list[Node]:
        """Возвращает безопасную копию списка текущих клиентов для accept()."""
        with self._lock:
            return list(self.existConnections)

    def serveForever(self) -> None:
        """Основной цикл приёма запросов. Работает до вызова shutdown()."""
        self._stopEvent.clear()

        while not self._stopEvent.is_set():
            try:
                conn = Connection.accept(
                    self.filepath,
                    self.server,
                    self._getExistConnectionsSnapshot(),
                    self.acceptTimeout,
                )
            except ProtocolTimeoutError:
                continue
            except ProtocolError:
                continue

            with self._lock:
                if len(self.existConnections) >= self.maxConnections:
                    is_busy = True
                else:
                    self.existConnections.append(conn.client)
                    is_busy = False

            if is_busy:
                try:
                    conn.sendMessage(
                        make_error("busy", "server is busy"), self.sendTimeout
                    )
                except ProtocolError:
                    pass
                finally:
                    conn.close()
                continue

            handler = ClientHandler(
                conn=conn,
                readTimeout=self.readTimeout,
                sendTimeout=self.sendTimeout,
                onFinish=self._releaseClient,
            )
            thread = threading.Thread(target=handler.handle, daemon=True)
            self._threads.append(thread)
            thread.start()

            self._threads = [t for t in self._threads if t.is_alive()]

    def shutdown(self, timeout: float = 5.0) -> None:
        """Останавливает сервер и ждёт завершения текущих обработчиков."""
        self._stopEvent.set()
        for thread in self._threads:
            thread.join(timeout=timeout)
