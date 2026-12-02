# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Every transition of the referee state machine (plan §5.5) and every command (§4.7)."""

import random

import pytest
from conftest import playing_state

import pong

DT = 1 / 30


def score_goal(geo, referee):
    """A PLAYING state whose next step is a goal for P2, run through sim and referee."""
    rng = random.Random(0)
    s = playing_state(geo, 3, 200, -300.0, 0.0, p1=geo.paddle_y_max, referee=referee)
    s.frame = 100
    s2, ev = pong.step(s, (0, 0), rng, geo, DT)
    ev2 = pong.referee_process(s2, ev, geo)
    return s2, ev, ev2


def kinds(events):
    return [e["kind"] for e in events]


def cmd(name, **kw):
    return {"cmd": name, "cmd_id": "t", **kw}


def test_internal_referee_applies_the_point(geo):
    s, ev, ev2 = score_goal(geo, "internal")
    assert kinds(ev) == ["goal_candidate"]
    changed = next(e for e in ev2 if e["kind"] == "score_changed")
    assert changed == {"kind": "score_changed", "score1": 0, "score2": 1, "scorer": 2, "reason": "internal"}
    assert s.phase is pong.Phase.SERVING and s.serve_to == 1 and not s.ball.visible
    assert s.last_score_change_frame == 100
    assert s.serve_at == pytest.approx(s.t + 1.0)


def test_external_referee_waits(geo):
    s, _, ev2 = score_goal(geo, "external")
    assert s.phase is pong.Phase.AWAITING_REFEREE and s.pending_scorer == 2
    assert kinds(ev2) == ["phase_changed"] and s.score2 == 0
    rng = random.Random(1)
    for _ in range(300):  # no timeout: the game waits as long as it takes
        s, ev = pong.step(s, (0, 0), rng, geo, DT)
        assert ev == [] and not s.ball.visible
    assert s.phase is pong.Phase.AWAITING_REFEREE


def test_award_resolves_pending_goal(geo):
    s, _, _ = score_goal(geo, "external")
    s.frame = 105
    ev = pong.apply_command(s, cmd("award_point", player=2, ref_frame=101), geo, random.Random(0))
    assert kinds(ev) == ["score_changed", "phase_changed", "command_applied"]
    assert ev[0]["reason"] == "external" and s.score2 == 1
    assert ev[-1] == {"kind": "command_applied", "cmd": "award_point", "cmd_id": "t", "ref_frame": 101, "applied_frame": 105}
    assert s.phase is pong.Phase.SERVING and s.pending_scorer is None and s.last_score_change_frame == 105


def test_award_can_disagree_with_the_physics(geo):
    s, _, _ = score_goal(geo, "external")
    pong.apply_command(s, cmd("award_point", player=1, ref_frame=-1), geo, random.Random(0))
    assert (s.score1, s.score2) == (1, 0) and s.serve_to == 2


def test_reset_ball_while_awaiting_means_no_goal(geo):
    s, _, _ = score_goal(geo, "external")
    ev = pong.apply_command(s, cmd("reset_ball", serve_to=1), geo, random.Random(0))
    assert (s.score1, s.score2) == (0, 0) and s.phase is pong.Phase.SERVING and s.serve_to == 1
    assert kinds(ev) == ["phase_changed", "command_applied"]


def test_reset_ball_random_direction(geo):
    s = playing_state(geo, 300, 200, 300, 0)
    pong.apply_command(s, cmd("reset_ball", serve_to=0), geo, random.Random(0))
    assert s.serve_to in (1, 2) and s.phase is pong.Phase.SERVING


@pytest.mark.parametrize("phase", [pong.Phase.PLAYING, pong.Phase.SERVING])
def test_award_overrides_during_play(geo, phase):
    s = playing_state(geo, 300, 200, 300, 0)
    s.phase = phase
    s.frame = 50
    ev = pong.apply_command(s, cmd("award_point", player=1, ref_frame=-1), geo, random.Random(0))
    assert s.score1 == 1 and s.phase is pong.Phase.SERVING and not s.ball.visible
    assert ev[0]["reason"] == "external"


def test_stale_award_is_rejected(geo):
    s, _, _ = score_goal(geo, "external")
    s.frame = 105
    pong.apply_command(s, cmd("award_point", player=2, ref_frame=101), geo, random.Random(0))
    s.frame = 110
    ev = pong.apply_command(s, cmd("award_point", player=2, ref_frame=101), geo, random.Random(0))  # a resend
    assert ev == [{"kind": "command_rejected", "cmd": "award_point", "cmd_id": "t", "reason": "stale"}]
    assert s.score2 == 1
    ev = pong.apply_command(s, cmd("award_point", player=2, ref_frame=-1), geo, random.Random(0))  # manual: no check
    assert s.score2 == 2 and ev[-1]["kind"] == "command_applied"


def test_award_ref_frame_equal_to_last_change_is_not_stale(geo):
    s = playing_state(geo, 300, 200, 300, 0)
    s.last_score_change_frame = 40
    s.frame = 41
    ev = pong.apply_command(s, cmd("award_point", player=1, ref_frame=40), geo, random.Random(0))
    assert ev[-1]["kind"] == "command_applied"


def test_pause_resume_from_every_phase(geo):
    for phase in (pong.Phase.PLAYING, pong.Phase.SERVING, pong.Phase.AWAITING_REFEREE):
        s = playing_state(geo, 300, 200, 300, 0)
        s.phase = phase
        ev = pong.apply_command(s, cmd("pause"), geo, random.Random(0))
        assert s.phase is pong.Phase.PAUSED and s.prev_phase is phase
        assert ev[0] == {"kind": "phase_changed", "phase": "PAUSED", "prev_phase": phase.value}
        s2, ev = pong.step(s, (1, 1), random.Random(0), geo, DT)
        assert s2 is s and s.ball.x == 300  # frozen
        pong.apply_command(s, cmd("resume"), geo, random.Random(0))
        assert s.phase is phase and s.prev_phase is None


def test_point_while_paused_stays_paused(geo):
    s = playing_state(geo, 300, 200, 300, 0)
    pong.apply_command(s, cmd("pause"), geo, random.Random(0))
    pong.apply_command(s, cmd("award_point", player=2, ref_frame=-1), geo, random.Random(0))
    assert s.phase is pong.Phase.PAUSED and s.prev_phase is pong.Phase.SERVING and s.score2 == 1
    pong.apply_command(s, cmd("resume"), geo, random.Random(0))
    assert s.phase is pong.Phase.SERVING


def test_revoke_and_set_score(geo):
    s = playing_state(geo, 300, 200, 300, 0)
    s.frame = 7
    ev = pong.apply_command(s, cmd("revoke_point", player=1), geo, random.Random(0))
    assert s.score1 == 0 and ev[0]["reason"] == "revoke" and s.last_score_change_frame == 7
    pong.apply_command(s, cmd("set_score", score1=4, score2=9), geo, random.Random(0))
    assert (s.score1, s.score2) == (4, 9)
    pong.apply_command(s, cmd("revoke_point", player=2), geo, random.Random(0))
    assert s.score2 == 8
    assert s.phase is pong.Phase.PLAYING  # no change to the ball


def test_set_mode_and_referee(geo):
    s, _, _ = score_goal(geo, "external")
    ev = pong.apply_command(s, cmd("set_mode", player=2, mode="external"), geo, random.Random(0))
    assert s.p2.mode == "external" and ev[0] == {"kind": "mode_changed", "player": 2, "mode": "external"}
    ev = pong.apply_command(s, cmd("set_referee", mode="internal"), geo, random.Random(0))
    assert s.referee_mode == "internal" and s.score2 == 1 and s.phase is pong.Phase.SERVING  # the pending goal resolves


@pytest.mark.parametrize("bad, reason", [
    ({"cmd": "fly"}, "unknown"),
    ({"cmd": "award_point"}, "invalid: missing player"),
    ({"cmd": "award_point", "player": 3}, "invalid: player"),
    ({"cmd": "set_mode", "player": 1, "mode": "psychic"}, "invalid: mode"),
    ({"cmd": "set_referee", "mode": "var"}, "invalid: mode"),
])
def test_invalid_commands_are_rejected(geo, bad, reason):
    s = playing_state(geo, 300, 200, 300, 0)
    ev = pong.apply_command(s, bad, geo, random.Random(0))
    assert ev == [{"kind": "command_rejected", "cmd": bad["cmd"], "cmd_id": "", "reason": reason}]


def test_parse_command_text():
    assert pong.parse_command_text("award_point player=2") == {"cmd": "award_point", "player": 2}
    assert pong.parse_command_text("@300 set_referee mode=external") == {"at_frame": 300, "cmd": "set_referee", "mode": "external"}
    assert pong.parse_command_text('{"CMD": "pause"}') == {"cmd": "pause"}
    assert pong.parse_command_text("set_score score1=-1 score2=3") == {"cmd": "set_score", "score1": -1, "score2": 3}
