"""One in-memory node for the logical clocks lab. Only the standard library is needed."""
import json
import os
import threading
import time
import uuid
from collections import Counter
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import SimpleQueue
from urllib.parse import unquote, urlsplit


def sender(address, outbox, source):
    """One FIFO channel per destination. Retry the same sequence until acknowledged."""
    seq = 0
    while True:
        kind, data = outbox.get()
        seq += 1
        packet = json.dumps({"source": source, "seq": seq, "kind": kind, "data": data})
        while True:
            conn = HTTPConnection(address, timeout=0.7)
            try:
                conn.request("POST", "/peer", packet, {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass  # The peer may already have applied this packet and lost its reply.
            finally:
                conn.close()
            time.sleep(0.1)


def covered(clock, other):
    """Component-wise <=. A missing counter is zero."""
    return all(count <= other.get(node, 0) for node, count in clock.items())


class Snapshot:
    """A saved balance and the state of each incoming channel."""

    def __init__(self, balance, peers):
        self.balance = balance
        self.open_channels = set(peers)
        self.in_flight = {peer: [] for peer in peers}

    def result(self):
        return {"done": not self.open_channels, "balance": self.balance,
                "in_flight": {p: amounts.copy() for p, amounts in self.in_flight.items()}}


class Node:
    def __init__(self, name, peers):
        self.name = name
        self.lock = threading.Lock()
        self.queues = {peer: SimpleQueue() for peer in peers}
        self.received = Counter()
        self.lamport = 0
        self.vc = Counter()
        self.log = []
        self.seen = Counter()  # Counts delivered messages by author, not clock ticks.
        self.pending = []
        self.store = {}
        self.writes = Counter()  # Largest known local counter per key.
        self.balance = 1000
        self.snapshots = {}

    def broadcast(self, kind, data):
        for outbox in self.queues.values():
            outbox.put((kind, data))

    def say(self, text):
        if not isinstance(text, str):
            raise ValueError("text must be a string")
        self.lamport += 1
        self.vc[self.name] += 1
        message = {"from": self.name, "text": text,
                   "lamport": self.lamport, "vc": dict(self.vc)}
        self.broadcast("chat", {"seen": dict(self.seen), "message": message})
        self.log.append(message)
        self.seen[self.name] += 1
        self.deliver_ready()
        return message

    def deliver_ready(self):
        # A delivery may unblock messages from a different sender. Recheck until stable.
        while self.pending:
            for i, packet in enumerate(self.pending):
                if covered(packet["seen"], self.seen):
                    break
            else:
                return
            message = self.pending.pop(i)["message"]
            self.lamport = max(self.lamport, message["lamport"]) + 1
            for node, count in message["vc"].items():
                self.vc[node] = max(self.vc[node], count)
            self.vc[self.name] += 1
            self.log.append(message)
            self.seen[message["from"]] += 1

    def save_version(self, key, version):
        """Keep exactly the maximal versions. Replication never ticks a clock."""
        versions = self.store.get(key, [])
        vc = version["vc"]
        if any(covered(vc, old["vc"]) for old in versions):
            return  # An equal or later version is already here.
        self.writes[key] = max(self.writes[key], vc.get(self.name, 0))
        concurrent = [old for old in versions if not covered(old["vc"], vc)]
        self.store[key] = concurrent + [version]

    def put(self, key, value, context):
        if not isinstance(context, dict) or any(type(v) is not int or v < 0 for v in context.values()):
            raise ValueError("invalid context")
        # Use only the client's observations. A different local version may be concurrent.
        vc = dict(context)
        vc[self.name] = max(self.writes[key], vc.get(self.name, 0)) + 1
        version = {"value": value, "vc": vc}
        self.save_version(key, version)
        self.broadcast("write", {"key": key, "version": version})
        return version

    def transfer(self, target, amount):
        if target not in self.queues or type(amount) is not int or not 0 < amount <= self.balance:
            raise ValueError("invalid transfer")
        self.balance -= amount
        self.queues[target].put(("transfer", amount))
        return {"balance": self.balance}

    def record(self, sid, source=None):
        if sid not in self.snapshots:
            # Save and enqueue markers under the same lock as a transfer. Because
            # each channel is FIFO, no later transfer can overtake this marker.
            self.snapshots[sid] = Snapshot(self.balance, self.queues)
            self.broadcast("marker", sid)
        if source is not None:
            self.snapshots[sid].open_channels.discard(source)

    def credit(self, source, amount):
        if type(amount) is not int or amount <= 0:
            raise ValueError("invalid amount")
        self.balance += amount
        for snapshot in self.snapshots.values():
            if source in snapshot.open_channels:
                snapshot.in_flight[source].append(amount)

    def receive(self, packet):
        source, seq = packet["source"], packet["seq"]
        if source not in self.queues or type(seq) is not int or seq <= 0:
            raise ValueError("invalid source or sequence")
        if seq <= self.received[source]:
            return 200, {}  # Duplicate retry. No clock tick or other side effect.
        if seq != self.received[source] + 1:
            return 409, {"error": "missing earlier packet"}

        kind, data = packet["kind"], packet["data"]
        if kind == "chat":
            self.pending.append(data)
            self.deliver_ready()
        elif kind == "write":
            self.save_version(data["key"], data["version"])
        elif kind == "transfer":
            self.credit(source, data)
        elif kind == "marker":
            self.record(data, source)
        else:
            raise ValueError("unknown packet kind")
        self.received[source] = seq
        return 200, {}

    def handle(self, method, path, body):
        if method == "GET" and path == "/health":
            return 200, {"node": self.name}
        if method == "GET" and path == "/log":
            return 200, {"messages": self.log.copy()}
        if method == "POST" and path == "/say":
            return 200, self.say(body["text"])
        if path.startswith("/kv/") and len(path) > 4:
            key = path[4:]
            if method == "GET":
                return 200, {"versions": self.store.get(key, [])}
            if method == "PUT":
                return 200, self.put(key, body["value"], body.get("context", {}))
        if method == "GET" and path == "/balance":
            return 200, {"balance": self.balance}
        if method == "POST" and path == "/transfer":
            return 200, self.transfer(body["to"], body["amount"])
        if method == "POST" and path == "/snapshot":
            sid = uuid.uuid4().hex
            self.record(sid)
            return 200, {"id": sid}
        if method == "GET" and path.startswith("/snapshot/"):
            snapshot = self.snapshots.get(path[len("/snapshot/"):])
            if snapshot is None:
                return 404, {"error": "unknown snapshot"}
            return 200, snapshot.result()
        if method == "POST" and path == "/peer":
            return self.receive(body)
        return 404, {"error": "unknown route"}


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        try:
            length = int(self.headers.get("Content-Length", 0))
            if length < 0:
                raise ValueError("invalid length")
            body = json.loads(self.rfile.read(length)) if length else {}
            if not isinstance(body, dict):
                raise ValueError("expected a JSON object")
            path = unquote(urlsplit(self.path).path)
            node = self.server.node
            # State changes and enqueueing are atomic. All network I/O is outside this lock.
            with node.lock:
                status, answer = node.handle(self.command, path, body)
        except (ValueError, KeyError, TypeError):
            status, answer = 400, {"error": "invalid request"}

        data = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = handle_request

    def log_message(self, *args):
        pass


def main():
    name = os.environ["NODE_ID"]
    peers = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",") if addr}
    node = Node(name, peers)
    with ThreadingHTTPServer(("0.0.0.0", 8000), Handler) as server:
        server.node = node
        for peer, address in peers.items():
            thread = threading.Thread(target=sender, args=(address, node.queues[peer], name), daemon=True)
            thread.start()
        server.serve_forever()


if __name__ == "__main__":
    main()
