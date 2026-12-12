import pytest
from protocol import (
    ConnectionClosedError, ProtocolIOError, ProtocolTimeoutError, make_ping, make_pong,
 )
from transport import Connection, Node

def test_node_addresses():
    assert Node.server("9001").address == "server:9001"
    assert Node.client("1").address == "client:1"

def test_connection_roundtrip(exchange_file):
    client = Node.client("1")
    server = Node.server("9001")
    with Connection.connect(exchange_file, client, server) as c_conn:
        c_conn.sendMessage(make_ping(), timeout=1.0)
    accepted = Connecton.accept(exchange_file, server, [], timeout=1.0)
    assert accepted.client.address == "client:1"
    request = accepted.recvMessage(timeout=1.0)
    assert request == make_ping()
    accepted.sendMessage(make_pong(), timeout=1.0)
    reply = c_conn.recvMessage(timeout=1.0)
    assert reply == make_pong()

def test_recv_timeout(exchange_file):
    client = Node.client("1")
    server = Node.server("9001")
    with Conenction.connect(exchange_file,client,server) as conn:
        with pytest.raises(ProtocolTimeoutError):
            conn.recvMessage(timeout=0.2)

def test_closed_connection_raises(exchange_file):
    conn = Connection.connect(exchange_file, Node.client("1"), Node.server("9001"))
    conn.close()
    with pytest.raises(ConnectionClosedError):
        conn.sendMessage(make_ping(), timeout=0.5)
