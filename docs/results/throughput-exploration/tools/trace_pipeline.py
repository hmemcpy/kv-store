#!/usr/bin/env python3
"""Exploration only. Records what the server does when one client sends several
requests back to back and only then reads the replies.

    python3 trace_pipeline.py SERVER_BINARY SHIM_SO

The shim is the repository's own tests/validation/sync_shim.c, compiled as a
shared library. It logs every append, sync and reply with a timestamp.
"""
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import time

server_binary, shim = sys.argv[1], sys.argv[2]
here = pathlib.Path(__file__).resolve().parent
data = here / "data/trace"
log = here / "data/trace.log"
shutil.rmtree(here / "data", ignore_errors=True)
data.mkdir(parents=True)

env = dict(os.environ, LD_PRELOAD=shim, SHIM_LOG=str(log))
server = subprocess.Popen(
    [server_binary, "--data-dir", str(data), "--bind", "127.0.0.1:0"],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.DEVNULL,
    env=env,
    text=True,
)
line = server.stdout.readline()
assert line.startswith("LISTENING "), line
host, port = line.split()[1].split(":")

connection = socket.create_connection((host, int(port)))
connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def request(*args: bytes) -> bytes:
    out = f"*{len(args)}\r\n".encode()
    for arg in args:
        out += f"${len(arg)}\r\n".encode() + arg + b"\r\n"
    return out


def read_replies(count: int) -> list[tuple[bytes, float]]:
    """Returns each reply and the microseconds since the pipeline was sent."""
    seen = b""
    replies = []
    while len(replies) < count:
        chunk = connection.recv(4096)
        if not chunk:
            break
        seen += chunk
        while len(replies) < count:
            end = seen.find(b"\r\n")
            if end < 0:
                break
            head = seen[: end + 2]
            if head.startswith(b"$") and not head.startswith(b"$-1"):
                head = seen[: end + 2 + int(head[1:-2]) + 2]
            replies.append((head, (time.perf_counter_ns() - sent) / 1000))
            seen = seen[len(head) :]
    return replies


def log_length() -> int:
    return len(log.read_text().splitlines())


def describe(start: int) -> None:
    lines = log.read_text().splitlines()[start:]
    calls = []
    for entry in lines:
        parts = entry.split(" ")
        stamp = sum(float(part) * factor for part, factor in zip(parts[0].split("."), (1e6, 1e-3)))
        fields = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        calls.append((stamp, parts[1], fields))
    origin = calls[0][0]
    print("  server calls, microseconds after the first one:")
    for stamp, name, fields in calls:
        target = fields.get("path", "").rsplit("/", 1)[-1]
        note = ""
        if "data" in fields:
            raw = bytes.fromhex(fields["data"])
            if name == "WRITE":
                note = f"record with a {int.from_bytes(raw[8:12], 'little')} byte key and a {int.from_bytes(raw[12:16], 'little')} byte value"
            else:
                note = repr(raw)
        print(f"    {stamp - origin:6.0f} us  {name:<14} {note}")


# One plain SET first, so the GET pipeline has a value to return.
sent = time.perf_counter_ns()
connection.sendall(request(b"SET", b"warm", b"w"))
read_replies(1)
warm = log_length()

print("Pipeline 1: three GETs sent in one call")
sent = time.perf_counter_ns()
pipeline = request(b"GET", b"warm") * 3
connection.sendall(pipeline)
for reply, micros in read_replies(3):
    print(f"  reply after {micros:5.0f} us: {reply!r}")
describe(warm)

print("\nPipeline 2: SET pipe:a p1, SET pipe:a p2, GET pipe:a, sent in one call")
start = log_length()
sent = time.perf_counter_ns()
pipeline = request(b"SET", b"pipe:a", b"p1") + request(b"SET", b"pipe:a", b"p2") + request(b"GET", b"pipe:a")
connection.sendall(pipeline)
for reply, micros in read_replies(3):
    print(f"  reply after {micros:5.0f} us: {reply!r}")
describe(start)

server.stdin.write("shutdown\n")
server.stdin.flush()
server.wait(timeout=30)
connection.close()
