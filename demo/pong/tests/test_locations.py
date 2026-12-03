# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""--nes-locations: the objects that NES gets as location streams are left out of its video (the window still shows
them), and the location records carry what the frame no longer shows."""

import argparse
import json
import random
import socket
import types

import numpy as np
import pytest

import pong


def colored(img, color):
    return int(np.all(img == color, axis=2).sum())


def near(img, color):
    """Pixels within JPEG's error of `color`."""
    return int((np.abs(img.astype(int) - color).max(axis=2) < 60).sum())


@pytest.fixture
def scene():
    geo = pong.Geometry()
    s = pong.initial_state(geo, random.Random(0))
    s.ball = pong.Ball(300.0, 200.0, visible=True)
    return geo, s


def test_parse_locations():
    assert pong.parse_locations("p2, ball") == ("ball", "p2")
    assert pong.parse_locations("p1,p1") == ("p1",)
    assert pong.parse_locations("") == ()
    with pytest.raises(argparse.ArgumentTypeError, match="paddle"):
        pong.parse_locations("paddle")
    args = pong.build_parser().parse_args(["demo", "--nes-locations", "p1,ball"])
    assert pong.config_from_args(args).nes_locations == ("ball", "p1")
    assert pong.config_from_args(pong.build_parser().parse_args(["demo"])).nes_locations == ()


@pytest.mark.parametrize("hidden", [(), ("ball",), ("p1",), ("p2",), pong.LOCATION_OBJECTS])
def test_hidden_objects_are_not_drawn(scene, hidden):
    geo, s = scene
    img = pong.Renderer(geo).render(s, hidden=hidden)
    for obj, color in (("ball", pong.BALL_COLOR), ("p1", pong.P1_COLOR), ("p2", pong.P2_COLOR)):
        assert (colored(img, color) == 0) == (obj in hidden), obj


def test_location_record_is_the_center_that_detection_reports(scene):
    geo, s = scene
    truth = pong.truth_record(s, 0)
    assert pong.location_record(truth, "ball", geo) == {"FRAME": s.frame, "FOUND": 1, "X": 300.0, "Y": 200.0}
    assert pong.location_record(truth, "p2", geo) == {"FRAME": s.frame, "FOUND": 1, "X": geo.paddle_x(2), "Y": s.p2.y}
    s.ball.visible = False
    assert pong.location_record(pong.truth_record(s, 0), "ball", geo)["FOUND"] == 0


def test_recording_leaves_located_objects_out_of_the_video(tmp_path):
    av = pytest.importorskip("av")
    cfg = pong.Config(viewer=False, clock="fast", duration=1.0, p1="ai", p2="ai", quiet=True, record=tmp_path, nes_locations=("ball", "p1"))
    pong.App(cfg, with_nes=False, with_net=False).run()
    assert json.loads((tmp_path / "meta.json").read_text())["nes_locations"] == ["ball", "p1"]
    with av.open(str(tmp_path / "video.nut")) as c:
        imgs = [frame.to_ndarray(format="bgr24") for frame in c.decode(c.streams.video[0])]
    assert len(imgs) == 30
    for img in imgs:
        assert near(img, pong.P1_COLOR) == 0 and near(img, pong.BALL_COLOR) == 0 and near(img, pong.P2_COLOR) > 100


def test_each_frame_is_followed_by_a_seal_line(scene):
    """The seal line moves the stream's watermark past the frame (Q1b: time = frame + seal), so that Q1b's ASOF join
    emits the frame at once; the join matches only SEAL 0, so the seal is never taken for the next frame."""
    geo, s = scene
    s.frame = 7
    record, seal = (json.loads(line) for line in pong.location_lines(pong.truth_record(s, 0), "ball", geo).splitlines())
    assert record == {"FRAME": 7, "SEAL": 0, "FOUND": 1, "X": 300.0, "Y": 200.0}
    assert seal == {**record, "SEAL": 1}


def test_replay_serves_locations_in_step_with_the_video():
    video = types.SimpleNamespace(sent=0)
    records = [{"FRAME": f, "FOUND": 1, "X": 1.0, "Y": float(f)} for f in range(5)]
    server = pong.FileLocationServer("ball", [pong.json_line(rec) for rec in records], 0, "127.0.0.1", video).start()
    try:
        conn = socket.create_connection(("127.0.0.1", server.port), timeout=5)
        conn.settimeout(0.3)

        def received():
            data = b""
            with pytest.raises(TimeoutError):
                while True:
                    data += conn.recv(4096)
            return [json.loads(line) for line in data.splitlines()]

        assert received() == []
        video.sent = 2
        assert received() == records[:2]
        video.sent = 9  # past the last record
        assert received() == records[2:]
        assert received() == []  # still open: no EOF
    finally:
        conn.close()
        server.close()
