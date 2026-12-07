# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The wire contract (plan §4): port map, JSON lines, PNGV, servers, the score band."""

import json
import random
import socket
import threading
import time

import numpy as np
import pytest

from harness.net import DropQueue, InStream, json_line, OutStream, parse_json_line
from harness.video import decode_frame, EncodedFrame, pngv_iter, pngv_pack, VideoEncoder
from harness.viewer import draw_box
from pong.app import Config
from pong.evaluation import Evaluator, load_run
from pong.game import Ball, initial_state, read_seven_segment, Renderer
from pong.streams import BALL_COLOR, BAND_COLOR, DIGIT_COLOR, P1_COLOR, P2_COLOR, PORT_OFFSETS, Geometry


def test_port_map():
    cfg = Config()
    assert {k: cfg.port(k) for k in PORT_OFFSETS} == {
        "video": 27000, "input_p1": 27001, "input_p2": 27002, "loc_ball": 27003, "loc_p1": 27004, "loc_p2": 27005, "features": 27100, "events": 27101, "stats": 27102, "score": 27103, "reaction": 27104,
        "cmd_award": 27200, "cmd_p2": 27201,
    }


def test_json_lines_lowercase_keys():
    assert parse_json_line(b'{"FRAME": 3, "Ball_X": 1.5}\n') == {"frame": 3, "ball_x": 1.5}
    assert parse_json_line(b"\n") is None
    assert parse_json_line(b"{not json") is None
    assert parse_json_line(b"[1, 2]") is None
    rec = {"seq": 1, "frame": 2, "ts_us": 3, "action": -1, "source": "nes", "ref_frame": 2}
    line = json_line(rec)
    assert line.endswith(b"\n") and b"\n" not in line[:-1] and json.loads(line) == rec


def test_pngv_round_trip():
    frames = [EncodedFrame(i, 1_000 * i, True, bytes([i]) * (i + 3)) for i in range(5)]
    data = b"".join(pngv_pack(ef, "mjpeg") for ef in frames)
    assert data[4:8] == b"PNGV"
    out = list(pngv_iter(data))
    assert [(c, f, t, k, p) for c, f, t, k, p in out] == [(1, ef.frame, ef.ts_us, True, ef.payload) for ef in frames]
    with pytest.raises(ValueError):
        list(pngv_iter(data[:-1]))


def test_drop_queue_drops_oldest():
    q = DropQueue(3)
    for i in range(5):
        q.put(i)
    assert q.dropped == 2 and [q.get(), q.get(), q.get()] == [2, 3, 4]
    assert q.get(timeout=0.01) is None


def connect(port: int) -> socket.socket:
    return socket.create_connection(("127.0.0.1", port), timeout=5)


def wait_for(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


def test_instream_receives_lines_and_replaces_connections():
    got = []
    srv = InStream("features", 0, lambda name, rec, ts: got.append((name, rec)), "127.0.0.1").start()
    try:
        a = connect(srv.port)
        a.sendall(b'{"FRAME": 1}\n{"FRAME": 2}\ngarbage\n')
        assert wait_for(lambda: len(got) == 2)
        b = connect(srv.port)  # replaces a
        b.sendall(b'{"FRAME": 3}\n')
        assert wait_for(lambda: len(got) == 3)
        assert got == [("features", {"frame": 1}), ("features", {"frame": 2}), ("features", {"frame": 3})]
        assert srv.bad_lines == 1 and srv.connections == 2
        assert a.recv(1) == b""  # the old connection was closed
        b.close()
    finally:
        srv.close()


def test_outstream_sends_and_drops_without_client():
    out = OutStream("input_p1", 0, "127.0.0.1", maxlen=10).start()
    try:
        out.put(b"lost\n")  # no client yet: nothing to send to
        c = connect(out.port)
        assert wait_for(lambda: out.connected)
        for i in range(3):
            out.put(json_line({"seq": i}))
        buf = b""
        c.settimeout(5)
        while buf.count(b"\n") < 3:
            buf += c.recv(4096)
        assert [json.loads(x)["seq"] for x in buf.splitlines()] == [0, 1, 2]
        c.close()
    finally:
        out.close()


@pytest.mark.parametrize("quality", [None, 85])
def test_seven_segment_reads_every_score(quality):
    """The score band contract: the reference reader (the algorithm of IMAGE_READ_7SEG) reads 00-99 from the raw
    render and after an MJPEG q85 round trip."""
    geo = Geometry()
    renderer = Renderer(geo)
    enc = VideoEncoder("mjpeg", geo.width, geo.height, 30, quality) if quality else None
    s = initial_state(geo, random.Random(0))
    threshold = (sum(BAND_COLOR) + sum(DIGIT_COLOR)) // 6
    for v in range(100):
        s.score1, s.score2 = v, 99 - v
        img = renderer.render(s)
        if enc is not None:
            img = decode_frame(enc.encode(img, v, 0)[0].payload)
        assert read_seven_segment(img, geo.score_rect(1), 2, threshold) == v
        assert read_seven_segment(img, geo.score_rect(2), 2, threshold) == 99 - v


def test_score_band_layout(geo):
    assert geo.score_rect(1) == (260, 6, 300, 34)
    assert geo.score_rect(2) == (340, 6, 380, 34)
    img = Renderer(geo).render(initial_state(geo, random.Random(0)))
    assert tuple(img[0, 0]) == BAND_COLOR and tuple(img[40, 0]) == (0, 0, 0)
    assert tuple(img[6, 260]) == DIGIT_COLOR  # segment a of the leading zero
    assert tuple(img[6, 278]) == BAND_COLOR  # the gap between the digits
    assert tuple(img[34, 260]) == BAND_COLOR


def test_render_positions_and_colors(geo):
    s = initial_state(geo, random.Random(0))
    s.ball = Ball(100.0, 200.0, visible=True)
    s.p1.y, s.p2.y = 150.0, 300.0
    img = Renderer(geo).render(s)
    ys, xs = np.nonzero(np.all(img == BALL_COLOR, axis=2))
    assert (xs.min(), xs.max(), ys.min(), ys.max()) == (95, 104, 195, 204)
    ys, xs = np.nonzero(np.all(img == P1_COLOR, axis=2))
    assert (xs.min(), xs.max(), ys.min(), ys.max()) == (25, 34, 115, 184)
    ys, xs = np.nonzero(np.all(img == P2_COLOR, axis=2))
    assert (xs.min(), xs.max(), ys.min(), ys.max()) == (605, 614, 265, 334)
    s.ball.visible = False
    assert not np.all(Renderer(geo).render(s) == BALL_COLOR, axis=2).any()


def test_ball_drawn_on_top_of_paddle(geo):
    s = initial_state(geo, random.Random(0))
    s.ball = Ball(30.0, geo.center_y, visible=True)
    img = Renderer(geo).render(s)
    assert tuple(img[int(geo.center_y), 30]) == BALL_COLOR


def test_draw_box_clips():
    img = np.zeros((20, 20, 3), np.uint8)
    draw_box(img, -5, -5, 30, 10, (1, 2, 3))
    assert tuple(img[10, 5]) == (1, 2, 3) and tuple(img[5, 5]) == (0, 0, 0)


def test_tcp_round_trip_threads_do_not_leak():
    before = threading.active_count()
    srv = InStream("events", 0, lambda *a: None, "127.0.0.1").start()
    c = connect(srv.port)
    c.close()
    srv.close()
    assert wait_for(lambda: threading.active_count() <= before + 1)


def test_load_run_matches_every_nes_input(tmp_path):
    """eval on a run directory matches all of the NES player's inputs, not only the most recent ones that the live
    Evaluator keeps pending."""
    n = 2000
    (tmp_path / "meta.json").write_text("{}")
    with open(tmp_path / "truth.jsonl", "w") as f:
        for frame in range(n + 1):
            # The input that refers to frame r is applied on frame r + 1.
            f.write(json.dumps({"kind": "state", "frame": frame, "score1": 0, "score2": 0, "p2_input_seq": frame - 1, "ball_visible": False,
                                "ball_x": 320.0, "ball_y": 260.0, "p1_y": 260.0, "p2_y": 260.0}) + "\n")
    with open(tmp_path / "nes.jsonl", "w") as f:
        for ref in range(n):
            f.write(json.dumps({"stream": "cmd_p2", "rec": {"ref_frame": ref, "action": 1}}) + "\n")
    ev = Evaluator(Geometry())
    load_run(tmp_path, ev)
    assert len(ev.input_latency) == n and set(ev.input_latency) == {1}
