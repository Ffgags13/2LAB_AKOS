import threading
import time
import pytest
from server_core import Server


class ServerHandle:
    def __init__(self, server: Server , thread: threading.Thread, name:str, filepath: str):
            self.server =  server
            self.thread = thread
            self.name = name
            self.filepath = filepath
    def stop(self) -> None:
            self.server.shutdown()
            self.thread.join(timeout=5.0)
@pytest.fixture
def exchange_file(tmp_path):
    path = tmp_path / "pingpong.bin"
    path.touch()
    return str(path)

@pytest.fixture
def server_factory(exchange_file):
    handles: list[ServerHandle] = []

    def _start(
        name: str = "9001",
        max_connections: int = 50,
        read_timeout: float = 2.0,
        send_timeout: float = 2.0,
        accept_timeout: float = 0.2,
    ) -> ServerHandle:
         server = Server(
             serverName=name,
             filepath=exchange_file,
             maxConnections=max_connections,
             readTimeout = read_timeout,
             sendTimeout = send_timeout,
             acceptTimeout = accept_timeout,
         )
         thread = threading.Thread(target=server.serveForever, daemon=True)
         thread.start()
         time.sleep(0.1)
         handle = ServerHandle(server, thread, name, exchange_file)
         handles.append(handle)
         return handle
    yield _start
    for h in handles:
        h.stop()

@pytest.fixture
def server(server_factory):
    return server_factory()













