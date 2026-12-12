import threading
from client_core import Client
from transport import Connection, Node

def _patch_file_transport(client: Client, filepath: str) -> None:
    def _connect(self, address):
        return Connection.connect(filepath, Node.client(self.client_id), Node.server(address[0]))
    client._connect = _connect.__get__(client, Client)

def _make_client(client_id: str, names: list[str], filepath: str, **kwargs) -> Client:
    addresses = [(name, i+1) for i, name in enumerate(names)]
    c = Client(client_id=client_id, servers=addresses, **kwargs)
    _patch_file_transport(c, filepath)
    return c

def test_single_ping_pong(server, exchange_file):
    c = _make_client("c1", ["9001"], exchange_file, read_timeout=2.0, retries=0)
    stats = c.run(cycles=1,pause=0.0)
    assert stats.successes == 1
    assert stats.status == "ok"

def test_failover_to_second_server(server_factory, exchange_file):
    server_factory("9001")
    server_factory("9002")
    c = _make_client("c1", ["9003", "9002"], exchange_file, read_timeout=1.0, retries=0)
    stats = c.run(cycles=1, pause=0.0)
    assert stats.successes == 1
    assert stats.failovers >=1
    assert stats.status == "ok"

def test_concurrent_clients(server, exchange_file):
    results = []
    lock = threading.Lock()
    def worker(idx):
        c = make_client(f"c{idx}", ["9001"], exchange_file, read_timeout=2.0, retries=0)
        s = c.run(cycles=3, pause=0.0)
        with lock:
            results.append(s.status)
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=20.0)
    assert all(s == "ok" for s in results)
