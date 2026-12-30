"""One in-memory node for the logical clocks lab. Only the standard library is needed."""
import json
import os
import threading
import time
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
