# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Video: the encoder, the NUT stream (pts = frame id) and the video server."""

import io
import random
import socket
import time

import av
import numpy as np
import pytest

from harness.net import VideoOut
from harness.replay import FileVideoServer
from harness.video import decode_frame, NutWriter, pngv_iter, VideoEncoder
from pong.app import App, Config
from pong.game import Ball, initial_state, Renderer


def frames(geo, n, start=0):
    r = Renderer(geo)
    s = initial_state(geo, random.Random(0))
    for i in range(start, start + n):
        s.ball = Ball(100.0 + 7 * i, 200.0, visible=True)
        yield i, r.render(s).copy()


def demux(data: bytes):
    c = av.open(io.BytesIO(data), format="nut")
    vs = c.streams.video[0]
    out = []
    for frame in c.decode(vs):
        out.append((round(frame.pts * vs.time_base * 30), frame.to_ndarray(format="bgr24")))
    return vs, out


def test_mjpeg_one_keyframe_packet_per_frame(geo):
    enc = VideoEncoder("mjpeg", geo.width, geo.height, 30, 85)
    for i, img in frames(geo, 5):
        (ef,) = enc.encode(img, i, 1000 * i)
        assert ef.frame == i and ef.keyframe and ef.ts_us == 1000 * i and 3_000 < len(ef.payload) < 60_000


def test_mjpeg_quality_changes_size(geo):
    img = np.random.default_rng(0).integers(0, 255, (geo.height, geo.width, 3), np.uint8)
    sizes = [len(VideoEncoder("mjpeg", geo.width, geo.height, 30, q).encode(img, 0, 0)[0].payload) for q in (95, 60, 20)]
    assert sizes[0] > sizes[1] > sizes[2]


def test_nut_stream_pts_is_frame_id(geo):
    enc = VideoEncoder("mjpeg", geo.width, geo.height, 30, 85)
    buf = io.BytesIO()
    nut = NutWriter(buf, "mjpeg", geo.width, geo.height, 30, enc.pix_fmt)
    imgs = {}
    for i, img in frames(geo, 8, start=1200):  # a stream may start at any frame
        imgs[i] = img
        assert nut.write(enc.encode(img, i, 0)[0])
    nut.close()
    vs, out = demux(buf.getvalue())
    assert [f for f, _ in out] == list(range(1200, 1208))
    # NUT keeps a finer time base than 1/fps, but the timestamps stay exact multiples of a frame.
    assert (vs.time_base * 30).denominator == 1 or (1 / (vs.time_base * 30)).denominator == 1
    for f, img in out:
        assert np.abs(img.astype(int) - imgs[f].astype(int)).mean() < 2.0


def test_ball_color_survives_mjpeg(geo):
    """The CV relies on hue: after MJPEG q85 the ball's pixels keep a hue near 30 (yellow) with high saturation."""
    enc = VideoEncoder("mjpeg", geo.width, geo.height, 30, 85)
    (i, img), = frames(geo, 1)
    dec = decode_frame(enc.encode(img, i, 0)[0].payload)
    patch = dec[197:203, 97:103].reshape(-1, 3).astype(float) / 255
    b, g, r = patch.mean(axis=0)
    assert r > 0.9 and g > 0.9 and b < 0.15


def test_video_server_streams_nut_from_the_next_frame(geo):
    enc = VideoEncoder("mjpeg", geo.width, geo.height, 30, 85)
    srv = VideoOut(0, "127.0.0.1", "mjpeg", geo.width, geo.height, 30, enc.pix_fmt).start()
    try:
        srv.put(enc.encode(next(frames(geo, 1))[1], 0, 0)[0])  # no client: dropped silently
        c = socket.create_connection(("127.0.0.1", srv.port), timeout=5)
        deadline = time.monotonic() + 5
        while not srv.connected and time.monotonic() < deadline:
            time.sleep(0.01)
        for i, img in frames(geo, 6, start=40):
            srv.put(enc.encode(img, i, 0)[0])
        deadline = time.monotonic() + 5
        while srv.sent < 6 and time.monotonic() < deadline:
            time.sleep(0.01)
        srv.close()
        data = b""
        while chunk := c.recv(1 << 16):
            data += chunk
    finally:
        srv.close()
    _, out = demux(data)
    assert [f for f, _ in out] == list(range(40, 46))


def test_recorder_writes_pngv_and_nut(tmp_path):
    cfg = Config(viewer=False, clock="fast", duration=2.0, record=tmp_path / "run", quiet=True)
    App(cfg, with_nes=False, with_net=False).run()
    run = tmp_path / "run"
    assert {p.name for p in run.iterdir()} >= {"meta.json", "video.pngv", "video.nut", "truth.jsonl", "nes.jsonl"}
    recs = list(pngv_iter((run / "video.pngv").read_bytes()))
    assert [f for _, f, _, _, _ in recs] == list(range(60))
    assert all(k for _, _, _, k, _ in recs)
    _, out = demux((run / "video.nut").read_bytes())
    assert [f for f, _ in out] == list(range(60))
    states = [line for line in (run / "truth.jsonl").read_text().splitlines() if '"kind":"state"' in line]
    assert len(states) == 60


needs_x264 = pytest.mark.skipif("libx264" not in av.codecs_available, reason="no libx264 in this PyAV build")


@needs_x264
def test_h264_keyframes_every_second(geo):
    enc = VideoEncoder("libx264", geo.width, geo.height, 30, 85)
    keys = [enc.encode(img, i, 0)[0].keyframe for i, img in frames(geo, 61)]
    assert keys[0] and keys[30] and keys[60] and sum(keys) == 3


def h264_nut(geo, n: int, declared_delay: bool = False) -> bytes:
    """A NUT stream of frames 0..n-1 in H.264. declared_delay gives the muxer stream libx264's default B-frames,
    so that the header declares a decode delay of 2 frames, although the frames are not reordered."""
    enc = VideoEncoder("libx264", geo.width, geo.height, 30, 85)
    buf = io.BytesIO()
    nut = NutWriter(buf, "libx264", geo.width, geo.height, 30, enc.pix_fmt)
    if declared_delay:
        nut.stream.codec_context.max_b_frames = 3
    for i, img in frames(geo, n):
        assert nut.write(enc.encode(img, i, 0)[0])
    nut.close()
    return buf.getvalue()


@needs_x264
def test_h264_nut_stream_declares_no_decode_delay(geo):
    """With a declared decode delay, the H.264 decoder of NES holds back 2 frames (2 frames more latency, live)."""
    c = av.open(io.BytesIO(h264_nut(geo, 8)), format="nut")
    vs = c.streams.video[0]
    assert not vs.codec_context.has_b_frames
    packets = [p for p in c.demux(vs) if p.size]
    assert [round(p.pts * vs.time_base * 30) for p in packets] == list(range(8))
    assert all(p.dts == p.pts for p in packets)


@needs_x264
def test_replay_keeps_the_pts_of_a_recording_with_a_decode_delay(geo, tmp_path):
    """The first frames of such a recording demux without DTS; re-muxing them as they come shifted every PTS."""
    path = tmp_path / "video.nut"
    path.write_bytes(h264_nut(geo, 8, declared_delay=True))
    srv = FileVideoServer(path, 0, "127.0.0.1", paced=False).start()
    try:
        srv.go.set()
        c = socket.create_connection(("127.0.0.1", srv.port), timeout=5)
        deadline = time.monotonic() + 5
        while srv.sent < 8 and time.monotonic() < deadline:
            time.sleep(0.01)
        srv.close()
        data = b""
        while chunk := c.recv(1 << 16):
            data += chunk
    finally:
        srv.close()
    _, out = demux(data)
    assert [f for f, _ in out] == list(range(8))
