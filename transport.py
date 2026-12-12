"""transport.py: транспортный слой поверх общего файла.

В файле лежит поток кадров от разных отправителей. Каждый кадр содержит
конверт (отправитель|получатель|timestamp|сообщение), поэтому каждый участник
видит в общем файле только кадры, адресованные ему.

Любая операция с файлом выполняется так:
    открыть файл -> взять flock (LOCK_EX) -> прочитать кадры -> изменить -> записать -> закрыть
Закрытие дескриптора снимает блокировку.
"""

from __future__ import annotations

import fcntl
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum

from protocol import (
    GC_INTERVAL,
    LOCK_POLL_INTERVAL,
    MESSAGE_TTL,
    ROLE_CLIENT,
    ROLE_SERVER,
    READ_TIMEOUT,
    SEND_TIMEOUT,
    ConnectionClosedError,
    ProtocolError,
    ProtocolIOError,
    ProtocolTimeoutError,
    encode_frame,
    is_expired,
    make_address,
    split_frames,
)


# =======================================================================
# Node
# =======================================================================

class NodeRole(Enum):
    CLIENT = ROLE_CLIENT
    SERVER = ROLE_SERVER


@dataclass(frozen=True)
class Node:
    """Участник обмена: имя + роль."""

    name: str
    role: NodeRole

    @classmethod
    def server(cls, name) -> "Node":
        return cls(str(name), NodeRole.SERVER)

    @classmethod
    def client(cls, name) -> "Node":
        return cls(str(name), NodeRole.CLIENT)

    def getName(self) -> str:
        return self.name

    def getNoderole(self) -> NodeRole:
        return self.role

    @property
    def address(self) -> str:
        """Адрес для конверта: 'client:1', 'server:9001'."""
        return make_address(self.role.value, self.name)


# =======================================================================
# Низкий уровень: файл + flock
# =======================================================================

@contextmanager
def _locked(path: str, timeout: float):
    """Открывает файл и берёт эксклюзивный lock, ждёт не дольше timeout."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o666)
    except OSError as exc:
        raise ProtocolIOError(f"Не удалось открыть {path}: {exc}") from exc

    try:
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise ProtocolTimeoutError(
                        "Не удалось взять lock файла за отведённое время."
                    ) from None
                time.sleep(LOCK_POLL_INTERVAL)
            except OSError as exc:
                raise ProtocolIOError(f"Ошибка блокировки файла: {exc}") from exc

        try:
            yield fd
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _read_all(fd: int) -> bytes:
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        chunks = []
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError as exc:
        raise ProtocolIOError(f"Ошибка чтения файла: {exc}") from exc


def _write_all(fd: int, data: bytes) -> None:
    try:
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        os.fsync(fd)
    except OSError as exc:
        raise ProtocolIOError(f"Ошибка записи файла: {exc}") from exc


def _load(fd: int) -> list:
    """Читает все кадры из файла.

    Если файл повреждён, он очищается целиком.
    """
    data = _read_all(fd)
    if not data:
        return []
    try:
        frames, _tail = split_frames(data)  # неполный хвост отбрасываем
    except ProtocolError:
        _write_all(fd, b"")
        return []
    return frames


def _store(fd: int, frames: list) -> None:
    _write_all(fd, b"".join(frame.raw for frame in frames))


# =======================================================================
# Connection
# =======================================================================

class Connection:
    """Соединение клиента с сервером через общий файл.

    Создаётся фабриками connect() (сторона клиента) или accept() (сторона сервера).
    """

    def __init__(self, filepath: str, client: Node, server: Node, side: NodeRole):
        self.filepath = filepath
        self.client = client
        self.server = server
        # me - тот, кто владеет этим объектом, peer - собеседник
        if side is NodeRole.CLIENT:
            self._me, self._peer = client, server
        else:
            self._me, self._peer = server, client
        self._closed = False

    # --- фабрики -------------------------------------------------------

    @classmethod
    def connect(cls, filepath: str, client: Node, server: Node) -> "Connection":
        """Сторона клиента: соединение с известным сервером."""
        return cls(filepath, client, server, NodeRole.CLIENT)

    @classmethod
    def accept(
        cls,
        filepath: str,
        server: Node,
        existConnections: list,
        timeout: float,
    ) -> "Connection":
        """Сторона сервера: ждёт кадр от нового клиента."""
        me = server.address
        known = {node.address for node in existConnections}
        client_prefix = ROLE_CLIENT + ":"
        deadline = time.monotonic() + timeout

        while True:
            remaining = max(deadline - time.monotonic(), LOCK_POLL_INTERVAL)
            with _locked(filepath, remaining) as fd:
                for frame in _load(fd):
                    env = frame.envelope
                    if (
                        env.receiver == me
                        and env.sender.startswith(client_prefix)
                        and env.sender not in known
                    ):
                        name = env.sender[len(client_prefix):]
                        return cls(filepath, Node.client(name), server, NodeRole.SERVER)

            if time.monotonic() >= deadline:
                raise ProtocolTimeoutError("Новых клиентов нет.")
            time.sleep(LOCK_POLL_INTERVAL)

    # --- обмен сообщениями ----------------------------------------------

    def _check_open(self) -> None:
        if self._closed:
            raise ConnectionClosedError("Соединение уже закрыто.")

    def sendMessage(self, msg: str, timeout: float) -> None:
        """Дописывает кадр в файл. Не взяли lock за timeout -> ProtocolTimeoutError."""
        self._check_open()
        raw = encode_frame(self._me.address, self._peer.address, msg)
        with _locked(self.filepath, timeout) as fd:
            frames = _load(fd)  # повреждённый файл будет очищен
            _write_all(fd, b"".join(f.raw for f in frames) + raw)

    def recvMessage(self, timeout: float) -> str:
        """Ждёт сообщение от собеседника, забирает его (удаляет из файла)."""
        self._check_open()
        deadline = time.monotonic() + timeout

        while True:
            remaining = max(deadline - time.monotonic(), LOCK_POLL_INTERVAL)
            with _locked(self.filepath, remaining) as fd:
                frames = _load(fd)
                for i, frame in enumerate(frames):
                    env = frame.envelope
                    if env.sender == self._peer.address and env.receiver == self._me.address:
                        del frames[i]
                        _store(fd, frames)
                        return env.message

            if time.monotonic() >= deadline:
                raise ProtocolTimeoutError("Сообщение не получено за отведённое время.")
            time.sleep(LOCK_POLL_INTERVAL)

    def discardOutgoing(self, timeout: float) -> None:
        """Удаляет свои исходящие кадры, на которые не пришёл ответ."""
        self._check_open()
        with _locked(self.filepath, timeout) as fd:
            frames = _load(fd)
            kept = [
                f for f in frames
                if not (
                    f.envelope.sender == self._me.address
                    and f.envelope.receiver == self._peer.address
                )
            ]
            if len(kept) != len(frames):
                _store(fd, kept)

    def close(self) -> None:
        self._closed = True

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


# =======================================================================
# GarbageCollector
# =======================================================================

class GarbageCollector:
    """Фоновая очистка файла от кадров старше ttl секунд."""

    def __init__(self, filepath: str, ttl: float = MESSAGE_TTL, interval: float = GC_INTERVAL):
        self.filepath = filepath
        self._ttl = ttl
        self._interval = interval
        self._stop_event = threading.Event()
        self._thread = None

    def set_ttl(self, ttl: float) -> None:
        self._ttl = ttl

    def _collect_once(self) -> None:
        with _locked(self.filepath, SEND_TIMEOUT) as fd:
            frames = _load(fd)
            now = time.time()
            fresh = [f for f in frames if not is_expired(f.envelope, self._ttl, now)]
            if len(fresh) != len(frames):
                _store(fd, fresh)

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._collect_once()
            except ProtocolError:
                pass  # не получилось сейчас, попробуем в следующий раз
            self._stop_event.wait(self._interval)

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)

def send_message(self, msg: str, timeout: float = SEND_TIMEOUT) -> None:
	return self.sendMessage(msg,timeout)

def recv_message(self, timeout: float = READ_TIMEOUT) -> None:
	return self.recvMessage(timeout)

Connection.send_message = send_message
Connection.recv_message = recv_message
