# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Q4, reaction times: the definition in Python (Reactions, the truth side of eval and the reference for the SQL), Q4's
shape, and how eval pairs NES's reactions with the truth's."""

from pong.evaluation import Evaluator, reactions
from pong.spe.nes import NesQueries
from pong.streams import Geometry, Params


def rows(ball, p1, p2=None):
    """Frames from per-frame lists: ball is an x or None (not found), p1/p2 the paddle centers."""
    p2 = p2 or [260.0] * len(ball)
    return [{"frame": f, "ball_found": x is not None, "ball_x": x if x is not None else 0.5, "p1_found": True, "p1_y": y1,
             "p2_found": True, "p2_y": y2} for f, (x, y1, y2) in enumerate(zip(ball, p1, p2))]


def rally(n=20, hit=8):
    """The ball moves right by 10 px a frame until frame `hit`, then back left: the turn toward P1 is frame hit + 1."""
    return [300.0 + 10 * f if f <= hit else 300.0 + 10 * hit - 10 * (f - hit) for f in range(n)]


def still(n=20, y=260.0):
    return [y] * n


def starts_at(frame, n=20, y=260.0):
    return [y if f < frame else y + 12 * (f - frame + 1) for f in range(n)]


def test_first_start_after_a_turn_is_the_reaction():
    assert reactions(rows(rally(), starts_at(12))) == [{"player": 1, "turn_frame": 9, "frame": 12, "frames": 3}]


def test_a_start_before_the_turn_is_no_reaction():
    assert reactions(rows(rally(), starts_at(5))) == []


def test_a_paddle_moving_at_the_turn_does_not_count():
    p1 = [260.0 + 12 * f for f in range(11)] + [380.0] * 5 + [380.0 + 12 * k for k in range(1, 5)]  # moving until frame 10
    assert reactions(rows(rally(), p1)) == []


def test_only_the_first_start_counts():
    p1 = [260.0] * 11 + [272.0, 284.0] + [284.0] * 3 + [296.0, 308.0, 320.0, 332.0]  # starts at 11, stops, starts at 16
    assert [r["frame"] for r in reactions(rows(rally(), p1))] == [11]


def test_a_turn_away_ends_the_chance():
    ball = rally(30, hit=8)[:15] + [rally(30, hit=8)[14] + 10 * k for k in range(1, 16)]  # back toward P2 from frame 15
    assert reactions(rows(ball, starts_at(20, 30))) == []


def test_the_ball_leaving_ends_the_chance():
    ball = rally()[:14] + [None] * 6
    assert reactions(rows(ball, starts_at(16))) == []


def test_a_start_in_the_turns_own_frame_is_no_reaction_and_ends_the_chance():
    """P2 hits a ball that it did not need to move for, and starts back to the center in the frame of the turn."""
    p2 = [260.0] * 9 + [260.0 + 12 * k for k in range(1, 12)]
    assert [r for r in reactions(rows(rally(), still(), p2)) if r["player"] == 2] == []


def test_a_serve_is_a_turn():
    ball = [None] * 5 + [320.0, 320.0] + [320.0 - 10 * k for k in range(1, 14)]  # shown at the center, then served left
    assert reactions(rows(ball, starts_at(10))) == [{"player": 1, "turn_frame": 7, "frame": 10, "frames": 3}]


def test_q4_asks_each_player_for_their_latest_event():
    q = NesQueries(Params(role="monitor"))
    sql = q.q4_reaction()
    part1, part2 = sql.removesuffix(" INTO reaction_out").split(" UNION ")
    for p, part in ((1, part1), (2, part2)):
        assert part.startswith(f"SELECT INT64({p}) AS player, e_frame AS turn_frame, frame, frame - e_frame AS frames FROM ")
        assert f"WHERE {q.rule_start(p)})" in part and "ON one = e_key TIME(t, e_t) WHERE e_counts = 1" in part
        assert f"Conditional({q.rule_toward(p)} AND NOT" in part
    hist = q.pipe_schemas()["hist"]
    for col in ("A_P1_Y", "A_P2_Y", "B_P1_Y", "B_P2_Y"):
        assert col in hist and f"AS {col.lower()}" in q.q2_history()


def test_eval_pairs_nes_reactions_with_the_truth():
    ev = Evaluator(Geometry(), fps=30)
    ev.truth_reactions = [{"player": 1, "turn_frame": 9, "frame": 12, "frames": 3}, {"player": 2, "turn_frame": 40, "frame": 44, "frames": 4}]
    ev.on_nes("reaction", {"player": 1, "turn_frame": 10, "frame": 12, "frames": 2}, recv_frame=13)
    ev.on_nes("reaction", {"player": 1, "turn_frame": 70, "frame": 73, "frames": 3}, recv_frame=74)
    r = ev.reaction_summary()
    assert (r["truth"], r["nes"], r["precision"], r["recall"]) == (2, 2, 0.5, 0.5)
    assert r["nes_minus_truth_frames"]["max"] == -1 and r["reported_after_start_frames"]["p50"] == 1
    assert r["truth_ms"]["max"] == 4 * 1000 / 30
