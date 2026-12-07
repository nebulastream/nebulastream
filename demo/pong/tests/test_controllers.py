# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import random

import pytest
from conftest import playing_state

from pong.app import InputPublisher
from pong.game import AiController, Bot, clamp, LatestInput, PlayerControl
from pong.streams import Geometry


def make_ai(geo, player=1, **kw):
    kw.setdefault("aim_error_px", 0.0)
    return AiController(player, geo, 30, random.Random(0), **kw)


def test_ai_moves_toward_the_intercept(geo):
    ai = make_ai(geo, reaction_ms=0)
    s = playing_state(geo, 300, 100, -300, 0, p1=300)
    ai.observe(s, [])
    assert ai.target() == pytest.approx(100)
    assert ai.decide(s) == -1
    s.p1.y = 103
    assert ai.decide(s) == 0  # within the deadzone


def test_ai_sees_the_ball_late(geo):
    ai = make_ai(geo, reaction_ms=100)  # 3 frames at 30 fps
    s = playing_state(geo, 300, 100, 300, 0)  # moving away from P1
    for _ in range(4):
        ai.observe(s, [])
    s.ball.vx = -300  # the ball turned toward P1
    ai.observe(s, [])
    assert ai.target() == pytest.approx(geo.center_y)  # still sees it moving away
    for _ in range(3):
        ai.observe(s, [])
    assert ai.target() == pytest.approx(100)


def test_ai_returns_to_center_and_resamples_aim(geo):
    ai = AiController(2, geo, 30, random.Random(0), reaction_ms=0, aim_error_px=20)
    s = playing_state(geo, 300, 100, -300, 0)
    ai.observe(s, [])
    assert ai.target() == geo.center_y
    aims = set()
    for _ in range(5):
        ai.observe(s, [{"kind": "paddle_hit"}])
        aims.add(round(ai.aim, 6))
        assert -20 <= ai.aim <= 20
    assert len(aims) == 5


def test_latest_input_ignores_older_seq():
    li = LatestInput()
    assert li.set(1, 5, "nes", 100)
    assert not li.set(-1, 4, "nes", 200)
    assert li.snapshot().action == 1
    assert li.set(-1, 1, "keyboard", 300)  # another source starts its own sequence
    li.touch(400)
    snap = li.snapshot()
    assert (snap.action, snap.seq, snap.recv_ts_us, snap.source) == (-1, 1, 400, "keyboard")


def control(geo, mode):
    li = LatestInput()
    pc = PlayerControl(1, make_ai(geo, reaction_ms=0), li, external_stale_ms=1000, takeover_ms=500)
    s = playing_state(geo, 300, 100, -300, 0, p1=300)
    s.p1.mode = mode
    pc.ai.observe(s, [])
    return pc, li, s


def test_external_goes_stale(geo):
    pc, li, s = control(geo, "external")
    assert pc.decide(s, 0)[:3] == (0, "external", -1)  # no input yet
    li.set(1, 7, "keyboard", 1_000_000)
    assert pc.decide(s, 1_500_000)[:3] == (1, "external", 7)
    assert pc.decide(s, 2_000_000)[:3] == (1, "external", 7)
    assert pc.decide(s, 2_000_001)[:3] == (0, "external", 7)  # older than external_stale_ms


def test_auto_takeover_and_ai_resumes(geo):
    pc, li, s = control(geo, "auto")
    assert pc.decide(s, 0)[:2] == (-1, "ai")
    li.set(1, 1, "keyboard", 1_000_000)  # key pressed: takes over
    assert pc.decide(s, 1_000_000)[:3] == (1, "external", 1)
    li.touch(1_400_000)  # held
    assert pc.decide(s, 1_800_000)[:2] == (1, "external")
    li.set(0, 2, "keyboard", 1_900_000)  # released
    assert pc.decide(s, 2_000_000)[:2] == (0, "external")
    assert pc.decide(s, 2_399_999)[:2] == (0, "external")
    assert pc.decide(s, 2_400_000)[:3] == (-1, "ai", 2)  # the AI resumes takeover_ms after the release


def test_input_publisher_change_and_heartbeat():
    pub = InputPublisher(None, heartbeat_ms=100)
    assert pub.publish(0, 0, 0, "ai", -1)["seq"] == 1
    assert pub.publish(1, 33_000, 0, "ai", -1) is None
    rec = pub.publish(2, 66_000, 1, "keyboard", -1)
    assert rec == {"seq": 2, "frame": 2, "ts_us": 66_000, "action": 1, "source": "keyboard", "ref_frame": -1}
    assert pub.publish(3, 99_000, 1, "keyboard", -1) is None
    assert pub.publish(5, 166_000, 1, "keyboard", -1)["seq"] == 3  # heartbeat


@pytest.mark.parametrize("kind", Bot.KINDS)
def test_bots_publish_inputs(geo, kind):
    bot = Bot(kind, 1, geo, 30, random.Random(0))
    li = LatestInput()
    s = playing_state(geo, 300, 100, -300, 0, p1=300)
    actions = set()
    for i in range(120):
        bot.tick(s, li, i * 33_333)
        snap = li.snapshot()
        assert snap.source == "bot" and snap.recv_ts_us == i * 33_333
        actions.add(snap.action)
        s.p1.y = clamp(s.p1.y + snap.action * 12, geo.paddle_y_min, geo.paddle_y_max)
    assert actions & {-1, 1}


def test_unknown_bot():
    with pytest.raises(ValueError):
        Bot("cheater", 1, Geometry(), 30, random.Random(0))
