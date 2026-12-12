## Система хранения данных в файле

Клиент и сервер сами очищают необработанный запрос после `ReadTimeout`.
`GarbageCollector` сам очищает старые запросы по `timestamp`.
После чтения сообщения сами удаляются в `transport` слое.

### Формат сообщений в файле

Кадр протокола: `[версия: 1 байт][длина: 4 байта, big-endian][UTF-8 нагрузка]`  
Полезная нагрузка (конверт): `отправитель|получатель|timestamp|сообщение`  
Пример: `client:1|server:9001|1795900100.5|ping`

---

### `transport.py`

#### `@dataclass Class Node`
Класс для хранения `id` и роли узла:
- `Node(String name, Enum NodeRole(CLIENT, SERVER))`
- Фабричные конструкторы:
  - `server(String name) -> Node`
  - `client(String name) -> Node`
- Геттеры:
  - `getName() -> String`
  - `getNoderole() -> NodeRole`

#### `Class Connection`
Класс для взаимодействия клиента и сервера посредством файлового дескриптора (новый клиент обращается к серверу — создаётся новый объект класса).  
Хранит узлы клиента и сервера + данные о файле.

**Фабричные методы:**
- `connect(String filepath, Node client, Node server) -> Connection` — для создания объекта класса со стороны клиента для известного сервера (начало общения).
- `accept(String filepath, Node server, Node[] existConnections, Double timeout) -> Connection` — для создания объекта класса со стороны сервера для неизвестного клиента (начало общения с новым клиентом). Если за `timeout` новых клиентов нет — `ProtocolTimeoutError`.

**Основные методы для обмена сообщениями:**
- `sendMessage(String msg, Double timeout) -> None` — записывает сообщение в файл. Если не получилось сделать лок файла и записать сообщение в течение `timeout` — `ProtocolTimeoutError`.
- `recvMessage(Double timeout) -> String` — читает сообщение в течение `timeout`. Если время истекло — `ProtocolTimeoutError`. Если сообщение прочитано, оно должно быть удалено из файла.
- `discardOutgoing(Double timeout) -> None` — удаляет исходящие сообщения, если на них не было ответа в течение отведённого времени. Если не получается локнуть файл за `timeout` — исключение `ProtocolTimeoutError`.
- `close() -> None` — закрытие соединения (поддержка контекстного менеджера `with`).

#### `Class GarbageCollector` (внутренний фоновый класс)
Чистит файл от старого мусора по `timestamp`.
- `set_ttl(Double ttl) -> None` — внешний метод: установить время жизни сообщения (вызывается из управляющей программы / сборщика всей программы).
- `start() -> None` / `stop() -> None` — запуск и остановка фоновой очистки файла.

---

### `client_core.py`

#### `Class Client`
Класс ядра клиента для выполнения циклов `ping / pong` через общий файл.  
Хранит собственный узел `Node client`, список целевых серверов `Node[] servers`, путь к файлу `filepath`, таймауты и статистику.

**Конструктор:**
- `Client(String clientName, String filepath, Node[] servers, Double readTimeout, Double sendTimeout, Int retries)`

**Основные методы:**
- `runCycle() -> String` — выполняет один цикл общения:
  1. Создаёт соединение через `Connection.connect(filepath, client, currentServer)`.
  2. Отправляет `ping` через `sendMessage(make_ping(), sendTimeout)`.
  3. Ждёт ответ через `recvMessage(readTimeout)` и проверяет его через `validate_response()`.
  4. При `ProtocolTimeoutError` вызывает `conn.discardOutgoing(sendTimeout)` для очистки своего запроса, делает повтор (до `retries`) или переключается на следующий сервер (`failover`).
  5. Возвращает итоговый статус цикла (`STATUS_OK`, `STATUS_ALL_SERVERS_DOWN`, `STATUS_PROTOCOL_ERROR`).
- `run(Int cycles, Double pause) -> ClientStats` — запускает `cycles` циклов подряд с паузой `pause` между ними. Перехватывает `KeyboardInterrupt` (`STATUS_INTERRUPTED`).
- `stop() -> None` — безопасная остановка клиента из другого потока.

---

### `server_core.py`

#### `Class ClientHandler`
Обработчик одного входящего соединения от конкретного клиента.  
Хранит объект `Connection conn` и таймауты чтения/отправки.

**Конструктор:**
- `ClientHandler(Connection conn, Double readTimeout, Double sendTimeout)`

**Основные методы:**
- `handle() -> None` — читает запрос через `conn.recvMessage(readTimeout)`, проверяет через `validate_request()`, формирует ответ (`pong` или `error:<код>:<текст>`) и отправляет обратно через `conn.sendMessage(reply, sendTimeout)`. Никогда не выбрасывает исключений наружу, по завершении удаляет клиента из списка активных соединений сервера.

#### `Class Server`
Класс сервера, принимающий запросы из общего файла.  
Хранит собственный узел `Node server`, путь к файлу `filepath`, лимит подключений `maxConnections` и список текущих активных клиентов `Node[] existConnections`.

**Конструктор:**
- `Server(String serverName, String filepath, Int maxConnections, Double readTimeout, Double sendTimeout)`

**Основные методы:**
- `serveForever() -> None` — в бесконечном цикле вызывает `Connection.accept(filepath, server, existConnections, timeout)`:
  - Если `len(existConnections) >= maxConnections` — отправляет `error:busy` и закрывает соединение.
  - Иначе добавляет `conn.client` в `existConnections` и запускает `ClientHandler(conn).handle()` в отдельном потоке.
  - При `ProtocolTimeoutError` проверяет флаг остановки и продолжает цикл.
- `shutdown() -> None` — останавливает приём новых запросов и корректно завершает работу сервера.
