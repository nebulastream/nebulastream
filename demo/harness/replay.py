# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Serving a recorded run to an engine again: the video file, and JSON-line streams in step with it."""

from __future__ import annotations

import contextlib
import socket
import threading
import time
from pathlib import Path


from harness.net import TcpServer
from harness.video import add_nut_video_stream


class FileVideoServer(TcpServer):
    """Serves a recorded NUT file on the video port (replay). The NUT header and the first frame go out on connect, so
    that the Video source's open completes; the other frames wait for `go`, which replay sets once every query runs, so
    that every pipe consumer sees them (a consumer that joins a running pipe starts at its next buffer). Then the frames
    go out at the recorded rate (paced) or as fast as NES takes them (TCP backpressure)."""

    def __init__(self, path: Path, port: int, bind: str, paced: bool):
        super().__init__("video", port, bind)
        self.path, self.paced = path, paced
        self.go = threading.Event()
        self.sent = 0

    def on_connect(self, conn: socket.socket) -> None:
        threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        import av

        with contextlib.suppress(OSError, Exception):
            src = av.open(str(self.path))
            vs = src.streams.video[0]
            fileobj = conn.makefile("wb")
            out = av.open(fileobj, "w", format="nut", options={"flush_packets": "1"})
            cc = vs.codec_context
            st = add_nut_video_stream(out, cc.name, cc.width, cc.height, cc.pix_fmt, vs.time_base)
            start, first = 0.0, None
            for pkt in src.demux(vs):
                if pkt.size == 0 or pkt.pts is None:
                    continue
                # A recording whose header declares a decode delay comes without DTS for its first frames.
                # Neither codec reorders frames, so DTS = PTS; otherwise the muxer would shift every timestamp.
                pkt.dts = pkt.pts
                t = float(pkt.pts * vs.time_base)
                if self.sent == 1:
                    self.go.wait()
                    start, first = time.perf_counter(), t
                if self.paced and first is not None:
                    delay = start + (t - first) - time.perf_counter()
                    if delay > 0:
                        time.sleep(delay)
                pkt.stream = st
                out.mux(pkt)
                fileobj.flush()
                self.sent += 1
            out.close()
            src.close()


class LinesServer(TcpServer):
    """Serves a stream of JSON lines in a replay, frame by frame: `frames` holds each frame's lines (e.g. an object's
    location stream, derived from the recorded truth). A frame's lines go out once the video frame has gone out, so the
    stream keeps step with the video, paced or not. The connection stays open after the last frame, as a live stream's
    does."""

    def __init__(self, name: str, frames: list[bytes], port: int, bind: str, video: FileVideoServer):
        super().__init__(name, port, bind)
        self.frames, self.video = frames, video

    def on_connect(self, conn: socket.socket) -> None:
        threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        with contextlib.suppress(OSError):
            sent = 0
            while sent < len(self.frames) and not self.stopping.is_set():
                ready = min(self.video.sent, len(self.frames))
                if ready > sent:
                    conn.sendall(b"".join(self.frames[sent:ready]))
                    sent = ready
                else:
                    time.sleep(0.001)
