import threading
import pytest
from client_core import Client
from transport import Connection, Node

@pytest.mark.slow
def test_many_servers_many_clients(server_factory, exchange_file):
    names = ("9001","9002","9003")
    for name in names:
        server_factory(name)
    addresses = [(n,i+1) for i, n in enumerate(names)]
    results = []
    lock = threading.Lock()

    def worker(idx: int):
        c = Client(client_id = f"load-{idx}", servers=addresses, read_timeout=2.0, retries=1)
        def _connect(self,address):
            return Connection.connect(exchange_file, Node.client(self.client_id), Node.server(address[0]))
        c._connect = _connect.__get__(c, Client)
        s = c.run(cycles=3, pause=0.0)
        with lock:
            results.append(s.status)
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=30.0)
    assert len(results)==5
    assert all(s=="ok" for s in results)
