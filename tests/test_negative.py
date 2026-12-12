import threading
import time
import pytest
from protocol import encode_frame, make_ping
from server_core import Server
from transport import Connection, Node

def _write_raw(path: str, data: bytes) -> None:
    with open(path, "wb") as f:
        f.write(data)

def test_garbage_file_cleared(exchange_file):
    _write_raw(exchange_file, b"\xde\xad\xbe\xef\xff\xff\xff\xff")
    with Connection.connect(exchange_file, Node.client("1"), Node.server("9001")) as conn:
        with pytest.raises(Exception):
            conn.recvMessage(timeout=0.2)
    assert open(exchange_file, "rb").read() == r""

def test_partial_frame_discarded(exchange_file):
    full = encode_frame("client:1", "server:9001", make_ping(), timestamp=1.0)
    _write_raw(exchange_file, full[:-3])
    with Connection.connect(exchange_file, Node.client("1"), Node.server("9001")) as conn:
        with pytest.raises(Exception):
            conn.recvMessage(timeout=0.2)

def test_server_busy(exchange_file):
    srv = Server(serverName="9001", filepath=exchange_file, maxConnections=1,
                 readTimeout=0.5, sendTimeout=0.5, acceptTimeout=0.1)
    t = threading.Thread(target=srv.serveForever, daemon=True)
    t.start()
    try:
        holder = Connection.connect(exchange_file, Node.client("h"), Node.server("9001"))
        holder.sendMessage(make_ping(), timeout=1.0)
        time.sleep(0.3)
        second = Connection.connect(exchange_file, Node.client("s"), Node.server("9001"))
        second.sendMessage(make_ping(), timeout=1.0)
        time.sleep(0.3)
        reply = second.recvMessage(timeout=1.0)
        assert "busy" in reply or reply.startwith("error:")
    finally:
        srv.shutdown()
        t.join(timeout=3.0)
