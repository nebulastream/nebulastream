# /// script
# requires-python = ">=3.12"
# dependencies = ["av"]
# ///
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Sends a video at its own frame rate to every client that connects, as a live camera does, for latency measurements. The video is not
# encoded again. All clients get a packet at the same time. The stream starts DELAY seconds after the first client connected, so that the
# query has loaded its models and no backlog arises. Ends when all clients that connected have got the whole video. Use the URL
# tcp://127.0.0.1:PORT as M4_VIDEO.
# Usage: serve_video_live.py VIDEO PORT [DELAY]
import socket, sys, threading, time
import av

video, port, delay = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]) if len(sys.argv) > 3 else 45.0
start = None


class Client:
    """The socket as the file that PyAV writes to."""

    def __init__(self, connection):
        self.connection = connection

    def write(self, data):
        self.connection.sendall(data)
        return len(data)


def serve(connection, number):
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    source = av.open(video)
    stream = source.streams.video[0]
    period = float(1 / stream.average_rate)
    sink = av.open(Client(connection), "w", format="matroska", options={"live": "1", "flush_packets": "1", "cluster_time_limit": "1"})
    output = sink.add_stream_from_template(stream)
    latest = 0.0
    count = 0
    try:
        for packet in source.demux(stream):
            if packet.dts is None:
                continue
            due = start + count * period
            now = time.monotonic()
            if now < due:
                time.sleep(due - now)
            packet.stream = output
            sink.mux(packet)
            # How late the query made the stream: the socket is full if it does not keep up
            latest = max(latest, time.monotonic() - due)
            count += 1
        sink.close()
    except OSError as error:
        print(f"client {number}: {error}", flush=True)
    print(f"client {number}: {count} frames at {1 / period:.2f} frames/s, at most {latest * 1e3:.0f} ms late", flush=True)
    connection.close()


server = socket.create_server(("127.0.0.1", port))
clients = []
server.settimeout(None)
while True:
    try:
        connection, _ = server.accept()
    except TimeoutError:
        if not any(client.is_alive() for client in clients):
            break
        continue
    if start is None:
        start = time.monotonic() + delay
        server.settimeout(1)
    clients.append(threading.Thread(target=serve, args=(connection, len(clients))))
    clients[-1].start()
