#!/usr/bin/env python3
"""Exploration only. Edge cases of letting SETs pipelined on one connection share
one sync, checked against a server binary with plain sockets.

    python3 proto_edges.py SERVER_BINARY LABEL

Each check prints PASS or FAIL. The refusal check loads the repository's own
sync shim (compiled as syncshim.so next to this file) to hold the writer inside
a sync, so the queue is deterministically busy.
"""
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import time

binary, label = sys.argv[1], sys.argv[2]
# "prototype" submits every SET already read; "original" submits one and waits for it.
variant = sys.argv[3]
here = pathlib.Path(__file__).resolve().parent
root = here / "data/edges"
shutil.rmtree(root, ignore_errors=True)


def request(*args: bytes) -> bytes:
    out = f"*{len(args)}\r\n".encode()
    for arg in args:
        out += f"${len(arg)}\r\n".encode() + arg + b"\r\n"
    return out


class Server:
    def __init__(self, data: pathlib.Path, args=(), env=None):
        data.mkdir(parents=True, exist_ok=True)
        full = dict(os.environ, **(env or {}))
        self.log = data.parent / f"{data.name}.shim.log"
        if env:
            full["SHIM_LOG"] = str(self.log)
        self.process = subprocess.Popen(
            [binary, "--data-dir", str(data), "--bind", "127.0.0.1:0", *args],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=full, text=True,
        )
        line = self.process.stdout.readline()
        assert line.startswith("LISTENING "), line
        self.address = ("127.0.0.1", int(line.split()[1].split(":")[1]))

    def connect(self):
        return Connection(self.address)

    def shutdown(self):
        self.process.stdin.write("shutdown\n")
        self.process.stdin.flush()
        status = self.process.wait(timeout=30)
        assert status == 0, f"server exited with {status}"

    def wait_for(self, call: str):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if self.log.exists() and call in self.log.read_text():
                return
            time.sleep(0.005)
        raise AssertionError(f"the shim never logged {call}")


class Connection:
    def __init__(self, address):
        self.socket = socket.create_connection(address, timeout=5)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buffer = b""

    def send(self, *parts: bytes):
        self.socket.sendall(b"".join(parts))

    def half_close(self):
        self.socket.shutdown(socket.SHUT_WR)

    def reply(self, seconds=3.0):
        """One RESP reply, or None when the peer closed the stream."""
        self.socket.settimeout(seconds)
        while True:
            end = self.buffer.find(b"\r\n")
            if end >= 0:
                head = self.buffer[: end + 2]
                if head.startswith(b"$") and not head.startswith(b"$-1"):
                    head = self.buffer[: end + 2 + int(head[1:-2]) + 2]
                self.buffer = self.buffer[len(head):]
                return head
            try:
                chunk = self.socket.recv(4096)
            except socket.timeout:
                return "<timeout>"
            if not chunk:
                return None
            self.buffer += chunk

    def close(self):
        self.socket.close()


results = []


def check(name: str, condition: bool, detail: str):
    results.append(condition)
    print(f"{'PASS' if condition else 'FAIL'} {name}: {detail}")


def show(replies):
    return [r if r is None else r.decode(errors="replace").replace("\r\n", "|") for r in replies]


# 1. Order and visibility inside one pipeline.
data = root / "order"
server = Server(data)
connection = server.connect()
connection.send(request(b"SET", b"a", b"1"), request(b"SET", b"a", b"2"), request(b"GET", b"a"))
replies = [connection.reply() for _ in range(3)]
check("order and visibility", replies == [b"+OK\r\n", b"+OK\r\n", b"$1\r\n2\r\n"], f"replies {show(replies)}")

# 2. A frame that arrives in two pieces must not delay the reply before it.
second = request(b"SET", b"c", b"3")
connection.send(request(b"SET", b"b", b"1"), second[:9])
early = connection.reply(seconds=1.0)
connection.send(second[9:])
later = connection.reply()
connection.send(request(b"GET", b"c"))
value = connection.reply()
check(
    "split frame",
    early == b"+OK\r\n" and later == b"+OK\r\n" and value == b"$1\r\n3\r\n",
    f"first reply before the rest arrived: {show([early])}, then {show([later, value])}",
)

# 3. An invalid frame after a SET: the SET is answered, then the error, then the connection works.
connection.send(request(b"SET", b"d", b"4"), b"*1\r\n$3\r\nGET\r\n", request(b"GET", b"d"))
replies = [connection.reply() for _ in range(3)]
check(
    "invalid frame after a SET",
    replies == [b"+OK\r\n", b"-ERR INVALID_REQUEST\r\n", b"$1\r\n4\r\n"],
    f"replies {show(replies)}",
)
connection.close()

# 4. A torn frame at end of stream after a SET.
connection = server.connect()
connection.send(request(b"SET", b"e", b"5"), request(b"GET", b"e")[:8])
connection.half_close()
replies = [connection.reply(), connection.reply()]
check(
    "torn frame at end of stream",
    replies == [b"+OK\r\n", b"-ERR INVALID_REQUEST\r\n"],
    f"replies {show(replies)}",
)
connection.close()
server.shutdown()

# 5. Shutdown that starts after a pipeline was read, while its first sync is still running.
#    The shim holds every sync for 200 ms, so the moment is fixed.
data = root / "pipeline-shutdown"
shim = here / "syncshim.so"
server = Server(data, [], {"LD_PRELOAD": str(shim), "SHIM_SYNC_HOLD_MS": "200"})
connection = server.connect()
connection.send(*[request(b"SET", f"p{i}".encode(), b"v") for i in range(16)])
server.wait_for("FDATASYNC_BEGIN")
server.process.stdin.write("shutdown\n")
server.process.stdin.flush()
replies = []
while True:
    reply = connection.reply()
    if reply is None or reply == "<timeout>":
        break
    replies.append(reply)
status = server.process.wait(timeout=30)
connection.close()
acknowledged = sum(reply == b"+OK\r\n" for reply in replies)
expected = 16 if variant == "prototype" else 1
check(
    "shutdown while a pipeline is in flight",
    status == 0 and replies == [b"+OK\r\n"] * expected,
    f"{variant}: exit {status}, {acknowledged} OK replies then end of stream",
)

server = Server(data)
connection = server.connect()
connection.send(*[request(b"GET", f"p{i}".encode()) for i in range(16)])
replies = [connection.reply() for _ in range(16)]
durable = sum(reply == b"$1\r\nv\r\n" for reply in replies)
check("acknowledged SETs durable after restart", durable == expected, f"{durable} of 16 values recovered")
connection.close()
server.shutdown()

# 6. A full queue while earlier SETs are still syncing.
data = root / "busy"
shim = here / "syncshim.so"
server = Server(data, ["--queue-capacity", "1"], {"LD_PRELOAD": str(shim), "SHIM_SYNC_HOLD_MS": "200"})
connection = server.connect()
connection.send(request(b"SET", b"f", b"6"))
server.wait_for("FDATASYNC_BEGIN")
connection.send(request(b"SET", b"g", b"7"), request(b"SET", b"h", b"8"))
replies = [connection.reply(), connection.reply(), connection.reply()]
expected = [b"+OK\r\n", b"+OK\r\n", b"-ERR BUSY\r\n"] if variant == "prototype" else [b"+OK\r\n"] * 3
check("replies to a pipeline while the queue is full", replies == expected, f"{variant} expects {show(expected)}, got {show(replies)}")
connection.close()
server.shutdown()
server = Server(data)
connection = server.connect()
connection.send(request(b"GET", b"f"), request(b"GET", b"g"), request(b"GET", b"h"))
replies = [connection.reply() for _ in range(3)]
h = b"$-1\r\n" if variant == "prototype" else b"$1\r\n8\r\n"
check(
    "after restart, refused SET absent and accepted SETs durable",
    replies == [b"$1\r\n6\r\n", b"$1\r\n7\r\n", h],
    f"f, g, h after restart: {show(replies)}",
)
connection.close()
server.shutdown()
shutil.rmtree(root, ignore_errors=True)
print(f"{label}: {sum(results)} of {len(results)} checks passed")
