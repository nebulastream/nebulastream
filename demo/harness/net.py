# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The TCP streams between a workload and an engine. The workload listens on every port and the engine connects (NES's
TCP source, TCP sink and Video source are clients); a port serves one client at a time."""

from __future__ import annotations

import collections
import contextlib
import json
import socket
import threading
from typing import Any, Callable


from harness.clock import now_us
from harness.video import NutWriter


class DropQueue:
    """A bounded queue that drops its oldest item when full, so that a slow consumer never blocks the game loop."""

    def __init__(self, maxlen: int):
        self.items: collections.deque[Any] = collections.deque()
        self.maxlen = maxlen
        self.dropped = 0
        self.cond = threading.Condition()
        self.closed = False

    def put(self, item: Any) -> None:
        with self.cond:
            if len(self.items) >= self.maxlen:
                self.items.popleft()
                self.dropped += 1
            self.items.append(item)
            self.cond.notify()

    def get(self, timeout: float = 0.2) -> Any:
        with self.cond:
            if not self.items and not self.closed:
                self.cond.wait(timeout)
            return self.items.popleft() if self.items else None

    def close(self) -> None:
        with self.cond:
            self.closed = True
            self.cond.notify_all()


class TcpServer:
    """Listens on one port and keeps one client at a time: a new connection replaces the old one.

    NES's TCP source, TCP sink and Video source are clients, so the script listens and NES connects.
    """

    def __init__(self, name: str, port: int, bind: str = "0.0.0.0"):
        self.name, self.port, self.bind = name, port, bind
        self.sock: socket.socket | None = None
        self.conn: socket.socket | None = None
        self.connections = 0
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.thread: threading.Thread | None = None

    def start(self) -> TcpServer:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.bind, self.port))
        sock.listen(4)
        sock.settimeout(0.2)
        self.sock = sock
        self.port = sock.getsockname()[1]
        self.thread = threading.Thread(target=self._accept_loop, name=f"accept-{self.name}", daemon=True)
        self.thread.start()
        return self

    def _accept_loop(self) -> None:
        assert self.sock is not None
        while not self.stopping.is_set():
            try:
                conn, _ = self.sock.accept()
            except (TimeoutError, socket.timeout):
                continue
            except OSError:
                return
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn.settimeout(None)
            with self.lock:
                old, self.conn = self.conn, conn
                self.connections += 1
            if old is not None:
                self.on_disconnect(old)
                _close_socket(old)
            self.on_connect(conn)

    def on_connect(self, conn: socket.socket) -> None:
        raise NotImplementedError

    def on_disconnect(self, conn: socket.socket) -> None:
        pass

    @property
    def connected(self) -> bool:
        return self.conn is not None

    def close(self) -> None:
        self.stopping.set()
        if self.sock is not None:
            _close_socket(self.sock)
        with self.lock:
            conn, self.conn = self.conn, None
        if conn is not None:
            self.on_disconnect(conn)
            _close_socket(conn)


def _close_socket(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    with contextlib.suppress(OSError):
        sock.close()


class _Writer:
    def __init__(self, conn: socket.socket, maxlen: int):
        self.conn = conn
        self.queue = DropQueue(maxlen)
        self.alive = True


class OutStream(TcpServer):
    """An outgoing stream: a writer thread per connection drains a bounded queue (oldest items are dropped)."""

    def __init__(self, name: str, port: int, bind: str = "0.0.0.0", maxlen: int = 60):
        super().__init__(name, port, bind)
        self.maxlen = maxlen
        self.writer: _Writer | None = None
        self.dropped = 0
        self.sent = 0

    def on_connect(self, conn: socket.socket) -> None:
        w = _Writer(conn, self.maxlen)
        self.writer = w
        threading.Thread(target=self._run, args=(w,), name=f"write-{self.name}", daemon=True).start()

    def on_disconnect(self, conn: socket.socket) -> None:
        w = self.writer
        if w is not None and w.conn is conn:
            w.alive = False
            self.dropped += w.queue.dropped
            w.queue.close()

    def put(self, item: Any) -> None:
        w = self.writer
        if w is not None and w.alive:
            w.queue.put(item)

    def _run(self, w: _Writer) -> None:
        try:
            self.serve(w)
        except OSError:
            pass
        finally:
            w.alive = False
            w.queue.close()
            with self.lock:
                if self.conn is w.conn:
                    self.conn = None
            self.dropped += w.queue.dropped
            w.queue.dropped = 0
            _close_socket(w.conn)

    def serve(self, w: _Writer) -> None:
        while w.alive and not self.stopping.is_set():
            item = w.queue.get()
            if item is None:
                continue
            w.conn.sendall(item)
            self.sent += 1

    @property
    def total_dropped(self) -> int:
        w = self.writer
        return self.dropped + (w.queue.dropped if w is not None else 0)


class VideoOut(OutStream):
    """The video server (base+0): each connection gets its own NUT muxer and starts at the next keyframe."""

    def __init__(self, port: int, bind: str, codec: str, width: int, height: int, fps: int, pix_fmt: str, maxlen: int = 60):
        super().__init__("video", port, bind, maxlen)
        self.codec, self.width, self.height, self.fps, self.pix_fmt = codec, width, height, fps, pix_fmt
        self.first_frame: int | None = None

    def serve(self, w: _Writer) -> None:
        fileobj = w.conn.makefile("wb")
        nut = NutWriter(fileobj, self.codec, self.width, self.height, self.fps, self.pix_fmt)
        try:
            while w.alive and not self.stopping.is_set():
                ef = w.queue.get()
                if ef is None:
                    continue
                if nut.write(ef):
                    self.sent += 1
                    if self.first_frame is None:
                        self.first_frame = ef.frame
        finally:
            nut.close()


class InStream(TcpServer):
    """An incoming stream of JSON lines (NES sinks). Keys are lowercased, because NES uppercases unquoted names.

    Records go to `sink(stream_name, record, recv_ts_us)` from the reader thread.
    """

    def __init__(self, name: str, port: int, sink: Callable[[str, dict[str, Any], int], None], bind: str = "0.0.0.0"):
        super().__init__(name, port, bind)
        self.sink = sink
        self.received = 0
        self.bad_lines = 0

    def on_connect(self, conn: socket.socket) -> None:
        threading.Thread(target=self._read, args=(conn,), name=f"read-{self.name}", daemon=True).start()

    def _read(self, conn: socket.socket) -> None:
        with contextlib.suppress(OSError, ValueError):
            with conn.makefile("rb") as f:
                for line in f:
                    rec = parse_json_line(line)
                    if rec is None:
                        self.bad_lines += line.strip() != b""
                        continue
                    self.received += 1
                    self.sink(self.name, rec, now_us())
        with self.lock:
            if self.conn is conn:
                self.conn = None


def parse_json_line(line: bytes | str) -> dict[str, Any] | None:
    """Parses one JSON line into a flat record with lowercase keys; None for an empty or invalid line."""
    text = line.decode("utf-8", "replace") if isinstance(line, (bytes, bytearray)) else line
    text = text.strip()
    if not text:
        return None
    try:
        rec = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(rec, dict):
        return None
    return {str(k).lower(): v for k, v in rec.items()}


def json_line(rec: dict[str, Any]) -> bytes:
    return (json.dumps(rec, separators=(",", ":")) + "\n").encode()
