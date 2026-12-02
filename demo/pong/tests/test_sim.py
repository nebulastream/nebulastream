# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import math
import random

import pytest
from conftest import playing_state

import pong

DT = 1 / 30


def kinds(events):
    return [e["kind"] for e in events]


def test_step_is_pure(geo, rng):
    s = playing_state(geo, 300, 200, 300, 0)
    before = s.copy()
    s2, _ = pong.step(s, (1, -1), rng, geo, DT)
    assert s == before
    assert s2 is not s and s2.ball.x == pytest.approx(310)


def test_wall_reflection_top_and_bottom(geo, rng):
    s = playing_state(geo, 300, geo.ball_y_min + 2, 0.0, -300.0)
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)
    assert kinds(ev) == ["wall_bounce"] and ev[0]["wall"] == "top"
    assert s2.ball.vy == pytest.approx(300.0)
    assert s2.ball.y == pytest.approx(geo.ball_y_min + 8)  # 2 px to the wall, 10 px step: 8 px back
    s = playing_state(geo, 300, geo.ball_y_max - 1, 0.0, 300.0)
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)
    assert ev[0]["wall"] == "bottom" and s2.ball.vy < 0 and s2.ball.y <= geo.ball_y_max


def test_paddle_hit_center_reflects_and_speeds_up(geo, rng):
    face = geo.ball_face_x(1)
    s = playing_state(geo, face + 5, geo.center_y, -300.0, 0.0)
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)
    assert kinds(ev) == ["paddle_hit"]
    assert ev[0]["player"] == 1 and ev[0]["offset"] == pytest.approx(0, abs=1e-6)
    assert s2.ball.vx == pytest.approx(315.0) and s2.ball.vy == pytest.approx(0, abs=1e-9)
    assert s2.ball.x == pytest.approx(face + 0.5 * DT * 315.0)  # half the step to the face, half back
    assert s2.rally_hits == 1


def test_paddle_hit_offset_sets_angle(geo, rng):
    face = geo.ball_face_x(2)
    reach = geo.paddle_h / 2 + geo.ball / 2
    s = playing_state(geo, face - 5, geo.center_y + reach / 2, 300.0, 0.0)
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)
    assert ev[0]["player"] == 2 and ev[0]["offset"] == pytest.approx(0.5)
    angle = math.degrees(math.atan2(s2.ball.vy, -s2.ball.vx))
    assert angle == pytest.approx(30.0)


@pytest.mark.parametrize("player", [1, 2])
def test_no_tunneling_at_max_speed(geo, rng, player):
    """At 900 px/s (30 px/frame) the ball must hit a paddle wherever the step starts, also within one step of it."""
    face = geo.ball_face_x(player)
    direction = -1 if player == 1 else 1
    for start in range(1, 31):
        for dy in (-39, -20, 0, 20, 39):
            x = face - direction * start
            s = playing_state(geo, x, geo.center_y + dy, direction * geo.ball_speed_max, 0.0)
            hit = False
            for _ in range(3):
                s, ev = pong.step(s, (0, 0), rng, geo, DT)
                if "paddle_hit" in kinds(ev):
                    hit = True
                    break
                assert "goal_candidate" not in kinds(ev)
            assert hit, (start, dy)
            assert s.ball.vx * direction < 0


def test_miss_is_a_goal_candidate_for_the_opponent(geo, rng):
    s = playing_state(geo, 100, 60, -600.0, 0.0, p1=geo.paddle_y_max)
    events = []
    for _ in range(30):
        s, ev = pong.step(s, (0, 0), rng, geo, DT)
        events += ev
        if "goal_candidate" in kinds(ev):
            break
    goal = [e for e in events if e["kind"] == "goal_candidate"]
    assert goal == [{"kind": "goal_candidate", "scorer": 2}]
    assert not s.ball.visible and s.ball.x + geo.ball / 2 < 0
    assert s.score1 == s.score2 == 0  # the sim never changes the score


def test_goal_line_right(geo, rng):
    s = playing_state(geo, geo.width + 4, 200, 300.0, 0.0)
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)
    assert ev == [{"kind": "goal_candidate", "scorer": 1}]


def test_ball_partly_out_is_no_goal_yet(geo, rng):
    s = playing_state(geo, 2, 200, -30.0, 0.0, p1=geo.paddle_y_max)
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)  # x = 1: the ball still overlaps the field
    assert ev == [] and s2.ball.visible


def test_paused_returns_the_same_state(geo, rng):
    s = playing_state(geo, 300, 200, 300, 0)
    s.prev_phase, s.phase = s.phase, pong.Phase.PAUSED
    s2, ev = pong.step(s, (1, 1), rng, geo, DT)
    assert s2 is s and ev == []


def test_paddles_move_and_clamp(geo, rng):
    s = playing_state(geo, 300, 200, 0, 0, p1=geo.paddle_y_min + 3, p2=geo.center_y)
    s2, _ = pong.step(s, (-1, 1), rng, geo, DT)
    assert s2.p1.y == geo.paddle_y_min
    assert s2.p2.y == pytest.approx(geo.center_y + 12)
    assert (s2.p1.action, s2.p2.action) == (-1, 1)


def test_serve_sequence(geo):
    rng = random.Random(3)
    s = pong.initial_state(geo, rng)
    s.ball.visible = False
    s.serve_at = 1.0
    s.serve_to = 2
    visible_at = launched_at = None
    for i in range(1, 40):
        s, ev = pong.step(s, (0, 0), rng, geo, DT)
        if visible_at is None and s.ball.visible:
            visible_at = i
        if "serve" in kinds(ev):
            launched_at = i
            serve = next(e for e in ev if e["kind"] == "serve")
            assert serve["toward"] == 2 and serve["ball_vx"] > 0
            assert abs(math.degrees(math.atan2(serve["ball_vy"], serve["ball_vx"]))) <= 30 + 1e-6
            assert math.hypot(serve["ball_vx"], serve["ball_vy"]) == pytest.approx(geo.ball_speed, abs=0.01)
            assert s.phase is pong.Phase.PLAYING
            assert "phase_changed" in kinds(ev)
            break
    assert visible_at == 15 and launched_at == 30


def test_initial_state_shows_ball_for_one_second(geo):
    rng = random.Random(5)
    s = pong.initial_state(geo, rng)
    assert s.ball.visible and s.phase is pong.Phase.SERVING
    for i in range(1, 31):
        s, ev = pong.step(s, (0, 0), rng, geo, DT)
        assert s.ball.visible
        if i < 30:
            assert "serve" not in kinds(ev)
    assert "serve" in kinds(ev)
