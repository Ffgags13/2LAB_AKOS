"""Протокол обмена ping/pong между несколькими клиентами и серверами
через общий файл.

Формат кадра (framing). В файле лежит поток кадров без разделителей:

    +---------+-----------------+------------------+
    | версия  | длина (4 байта) | полезная нагрузка|
    | 1 байт  | big-endian      | UTF-8, N байт    |
    +---------+-----------------+------------------+

Полезная нагрузка - конверт:

    отправитель|получатель|timestamp|сообщение
    пример: client:1|server:9001|1795900100.5|ping

Сообщения (текст внутри конверта):
    "ping"                  - запрос клиента
    "pong"                  - ответ сервера
    "error:<код>:<текст>"   - сообщение об ошибке
"""

import math
import struct
import time
from dataclasses import dataclass

# --- Сообщения ---------------------------------------------------------

PING = "ping"
PONG = "pong"

ERROR_PREFIX = "error:"
ERROR_SEPARATOR = ":"

# --- Кодировка, framing и конверт -------------------------------------

PROTOCOL_VERSION = 1
ENCODING = "utf-8"

HEADER_FORMAT = ">BI"  # версия (1 байт) + длина (4 байта, big-endian)
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

MAX_MESSAGE_SIZE = 1024      # максимальный размер самого сообщения, байт
MAX_ENVELOPE_OVERHEAD = 256  # запас под отправителя, получателя и timestamp
MAX_PAYLOAD_SIZE = MAX_MESSAGE_SIZE + MAX_ENVELOPE_OVERHEAD

ENVELOPE_SEPARATOR = "|"
ENVELOPE_FIELDS = 4          # отправитель, получатель, timestamp, сообщение

ROLE_CLIENT = "client"
ROLE_SERVER = "server"

# --- Тайминги (секунды) и повторы -------------------------------------

# --- Тайминги (секунды) и повторы -------------------------------------

CONNECT_TIMEOUT = 5.0    # таймаут установки соединения (для TCP; в файловом транспорте не используется)
READ_TIMEOUT = 5.0       # ожидание ответа (recvMessage)
SEND_TIMEOUT = 5.0       # ожидание лока файла и записи (sendMessage)
ACCEPT_TIMEOUT = 1.0     # ожидание нового клиента в Connection.accept
LOCK_POLL_INTERVAL = 0.05  # пауза между попытками взять лок файла

MESSAGE_TTL = 30.0       # время жизни сообщения для GarbageCollector
GC_INTERVAL = 1.0        # период фоновой очистки файла

MAX_RETRIES = 3          # число повторов клиента на один сервер
BACKOFF_BASE = 0.5       # первая пауза перед повтором
BACKOFF_FACTOR = 2.0     # множитель экспоненциального роста паузы
BACKOFF_MAX = 8.0        # потолок паузы

DEFAULT_CYCLE_PAUSE = 1.0  # пауза между циклами Client.run по умолчанию

# --- Лимиты сервера ----------------------------------------------------

MAX_CONNECTIONS = 50     # при превышении клиент получает error:busy

# --- Статусы цикла клиента (Client.runCycle / Client.run) --------------

STATUS_OK = "ok"
STATUS_ALL_SERVERS_DOWN = "all_servers_down"
STATUS_PROTOCOL_ERROR = "protocol_error"
STATUS_INTERRUPTED = "interrupted"


# =======================================================================
# Иерархия ошибок
# =======================================================================

class ProtocolError(Exception):
    """Базовая ошибка протокола.

    Атрибут retryable подсказывает клиенту, имеет ли смысл повторять запрос
    (на том же или на другом сервере).
    """

    code = "protocol"
    retryable = False


# --- Ошибки транспорта (файл) -----------------------------------------

class ProtocolTimeoutError(ProtocolError):
    """Истекло время ожидания (лока файла, записи, ответа, нового клиента)."""
    code = "timeout"
    retryable = True


class ProtocolIOError(ProtocolError):
    """Не удалось прочитать или записать общий файл."""
    code = "io"
    retryable = True


class ConnectionClosedError(ProtocolError):
    """Операция над уже закрытым Connection."""
    code = "closed"


class AllServersDownError(ProtocolError):
    """Ни один из серверов не ответил (после повторов и failover)."""
    code = "all_servers_down"


# --- Ошибки формата сообщений -----------------------------------------

class PartialMessageError(ProtocolError):
    """В файле обнаружен неполный кадр (обрезанный заголовок или нагрузка)."""
    code = "partial"
    retryable = True


class MessageTooLargeError(ProtocolError):
    """Размер сообщения превышает MAX_MESSAGE_SIZE."""
    code = "too_large"


class InvalidMessageError(ProtocolError):
    """Получено некорректное сообщение или конверт."""
    code = "invalid"


class EncodingError(InvalidMessageError):
    """Полезная нагрузка не является корректным UTF-8."""
    code = "bad_encoding"


class UnknownCommandError(InvalidMessageError):
    """Корректное по формату, но неизвестное серверу сообщение."""
    code = "unknown_command"

class ProtocolConnectionResetError(ProtocolError):
    """Соединение сброшено/закрыто собеседником посреди обмена."""
    code = "reset"
    retryable = True

class ProtocolVersionMismatchError(ProtocolError):
    """Версия протокола в кадре не поддерживается."""
    code = "version"


# --- Состояние сервера ------------------------------------------------

class ServerBusyError(ProtocolError):
    """Сервер перегружен (достигнут MAX_CONNECTIONS)."""
    code = "busy"
    retryable = True  # имеет смысл повторить позже или на другом сервере


# Соответствие кода в сообщении error:<код>:<текст> классу исключения
ERROR_CODES = {
    cls.code: cls
    for cls in (
        MessageTooLargeError,
        InvalidMessageError,
        EncodingError,
        UnknownCommandError,
        ProtocolVersionMismatchError,
        PartialMessageError,
        ServerBusyError,
    )
}


# =======================================================================
# Формирование и разбор сообщений
# =======================================================================

def make_ping():
    """Формирование запроса ping для отправки серверу."""
    return PING


def make_pong():
    """Формирование ответа pong для отправки клиенту."""
    return PONG


def make_error(code, message=""):
    """Создание сообщения об ошибке: error:<код>:<текст>."""
    return f"{ERROR_PREFIX}{code}{ERROR_SEPARATOR}{message}"


def make_error_from_exception(exc):
    """Сообщение об ошибке на основе исключения протокола."""
    return make_error(exc.code, str(exc))


def is_error(message):
    """Определение наличия сообщения об ошибке по установленному префиксу."""
    return isinstance(message, str) and message.startswith(ERROR_PREFIX)


def parse_error(message):
    """Разбор сообщения об ошибке. Возвращает кортеж (код, текст)."""
    if not is_error(message):
        raise InvalidMessageError("Сообщение не является ошибкой.")

    body = message[len(ERROR_PREFIX):]
    code, _, text = body.partition(ERROR_SEPARATOR)
    return code, text


def raise_if_error(message):
    """Если пришло error:..., выбрасывает соответствующее исключение."""
    if is_error(message):
        code, text = parse_error(message)
        exc_class = ERROR_CODES.get(code, ProtocolError)
        raise exc_class(text or f"Удалённая сторона сообщила об ошибке: {code}")


# =======================================================================
# Проверка сообщений
# =======================================================================

def validate_message(message):
    """Проверка корректности сообщения и соответствия формату протокола."""
    if not isinstance(message, str):
        raise InvalidMessageError("Сообщение должно быть строкой.")

    message = message.strip()

    if not message:
        raise InvalidMessageError("Получено пустое сообщение.")

    if len(message.encode(ENCODING)) > MAX_MESSAGE_SIZE:
        raise MessageTooLargeError(
            f"Сообщение больше {MAX_MESSAGE_SIZE} байт."
        )

    if message not in (PING, PONG) and not is_error(message):
        raise InvalidMessageError(f"Неизвестное сообщение: {message}")

    return True


def validate_request(message):
    """Проверка запроса на стороне сервера: допустим только ping."""
    validate_message(message)
    message = message.strip()

    if message != PING:
        raise UnknownCommandError(f"Неизвестная команда: {message}")

    return True


def validate_response(message):
    """Проверка ответа на стороне клиента: pong или ошибка сервера.

    Если пришла ошибка сервера, выбрасывается соответствующее исключение.
    """
    validate_message(message)
    message = message.strip()

    raise_if_error(message)

    if message != PONG:
        raise InvalidMessageError(f"Ожидался {PONG}, получено: {message}")

    return True


# =======================================================================
# Конверт: отправитель|получатель|timestamp|сообщение
# =======================================================================

@dataclass(frozen=True)
class Envelope:
    """Разобранная полезная нагрузка кадра."""

    sender: str
    receiver: str
    timestamp: float
    message: str


def make_address(role, name):
    """Адрес узла для конверта: 'client:1', 'server:9001'."""
    return f"{role}{ERROR_SEPARATOR}{name}"


def _validate_address(address):
    if (
        not isinstance(address, str)
        or not address
        or address != address.strip()
        or ENVELOPE_SEPARATOR in address
        or "\n" in address
    ):
        raise InvalidMessageError(f"Некорректный адрес в конверте: {address!r}")


def make_payload(sender, receiver, message, timestamp=None):
    """Формирование строки конверта (без framing)."""
    _validate_address(sender)
    _validate_address(receiver)
    validate_message(message)

    if timestamp is None:
        timestamp = time.time()

    return ENVELOPE_SEPARATOR.join(
        (sender, receiver, repr(float(timestamp)), message.strip())
    )


def parse_payload(payload):
    """Разбор строки конверта в Envelope.

    Сообщение - последнее поле, поэтому оно может содержать '|'.
    """
    parts = payload.split(ENVELOPE_SEPARATOR, ENVELOPE_FIELDS - 1)

    if len(parts) != ENVELOPE_FIELDS:
        raise InvalidMessageError(
            "Некорректный конверт, ожидается: "
            "отправитель|получатель|timestamp|сообщение."
        )

    sender, receiver, raw_timestamp, message = parts
    _validate_address(sender)
    _validate_address(receiver)

    try:
        timestamp = float(raw_timestamp)
    except ValueError:
        raise InvalidMessageError(
            f"Некорректный timestamp: {raw_timestamp!r}"
        ) from None

    if not math.isfinite(timestamp):
        raise InvalidMessageError(f"Некорректный timestamp: {raw_timestamp!r}")

    validate_message(message)
    return Envelope(sender, receiver, timestamp, message.strip())


def is_expired(envelope, ttl, now=None):
    """True, если сообщение старше ttl секунд (для GarbageCollector и таймаутов)."""
    if now is None:
        now = time.time()
    return now - envelope.timestamp > ttl


# =======================================================================
# Кодирование и декодирование кадров
# =======================================================================

def encode_frame(sender, receiver, message, timestamp=None):
    """Упаковка сообщения в кадр: заголовок + UTF-8 конверт."""
    payload = make_payload(sender, receiver, message, timestamp).encode(ENCODING)

    if len(payload) > MAX_PAYLOAD_SIZE:
        raise MessageTooLargeError(f"Кадр больше {MAX_PAYLOAD_SIZE} байт.")

    header = struct.pack(HEADER_FORMAT, PROTOCOL_VERSION, len(payload))
    return header + payload


def parse_header(header):
    """Разбор заголовка кадра. Возвращает длину полезной нагрузки."""
    if len(header) != HEADER_SIZE:
        raise PartialMessageError("Неполный заголовок кадра.")

    version, length = struct.unpack(HEADER_FORMAT, header)

    if version != PROTOCOL_VERSION:
        raise ProtocolVersionMismatchError(
            f"Версия протокола {version}, поддерживается {PROTOCOL_VERSION}."
        )

    if length == 0:
        raise InvalidMessageError("Получен пустой кадр.")

    if length > MAX_PAYLOAD_SIZE:
        raise MessageTooLargeError(
            f"Заявленный размер {length} байт превышает {MAX_PAYLOAD_SIZE}."
        )

    return length


def decode_payload(payload):
    """Декодирование нагрузки кадра: UTF-8 -> строка -> Envelope."""
    try:
        text = payload.decode(ENCODING)
    except UnicodeDecodeError as exc:
        raise EncodingError(f"Некорректный UTF-8: {exc}") from exc

    return parse_payload(text)


@dataclass(frozen=True)
class Frame:
    """Кадр из файла: разобранный конверт + исходные байты.

    Исходные байты нужны транспорту, чтобы перезаписать файл без
    прочитанных или просроченных кадров.
    """

    envelope: Envelope
    raw: bytes


def _read_frame(data, offset):
    """Читает один кадр с позиции offset.

    Возвращает (Frame, позиция_следующего_кадра) или None, если кадр
    в data ещё неполный.
    """
    if len(data) - offset < HEADER_SIZE:
        return None

    length = parse_header(bytes(data[offset:offset + HEADER_SIZE]))
    end = offset + HEADER_SIZE + length

    if len(data) < end:
        return None

    raw = bytes(data[offset:end])
    envelope = decode_payload(raw[HEADER_SIZE:])
    return Frame(envelope, raw), end


def split_frames(data):
    """Разбирает содержимое файла на кадры.

    Возвращает (список Frame, хвост) - хвост это байты неполного кадра
    в конце (пустой, если файл заканчивается ровно на границе кадра).
    Повреждённый кадр приводит к ProtocolError.
    """
    frames = []
    offset = 0

    while True:
        result = _read_frame(data, offset)
        if result is None:
            break
        frame, offset = result
        frames.append(frame)

    return frames, bytes(data[offset:])


class FrameDecoder:
    """Накопитель байтов: собирает кадры из потока данных.

    Решает проблемы потока: одно сообщение может прийти по частям,
    а несколько сообщений - одним блоком.
    """

    def __init__(self):
        self._buffer = bytearray()

    def feed(self, data):
        """Добавляет байты, возвращает список готовых Envelope."""
        self._buffer.extend(data)
        envelopes = []

        while True:
            result = _read_frame(self._buffer, 0)
            if result is None:
                break
            frame, end = result
            del self._buffer[:end]
            envelopes.append(frame.envelope)

        return envelopes

    @property
    def has_partial(self):
        """True, если в буфере лежит неполный кадр."""
        return len(self._buffer) > 0

    def check_eof(self):
        """Вызывается, когда данные закончились.

        Если в буфере остался неполный кадр, выбрасывает PartialMessageError.
        """
        if self.has_partial:
            raise PartialMessageError(
                f"Данные закончились, получено только {len(self._buffer)} байт кадра."
            )


# =======================================================================
# Тайминги
# =======================================================================

def backoff_delay(attempt):
    """Пауза перед повтором (attempt начинается с 0): 0.5, 1, 2, 4, ... до BACKOFF_MAX."""
    return min(BACKOFF_BASE * (BACKOFF_FACTOR ** attempt), BACKOFF_MAX)