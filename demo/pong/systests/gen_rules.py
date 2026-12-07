# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Generates the systests for the Pong demo's rules: Q2 + Q2b (ASOF self-join history, event rules), Q8 (running goal
count with the shifted sliding window) and Q4 (reaction times), on crafted feature sequences. Expected values come from a
Python version of the rules (for Q4, Reactions), which also checks the scenes' intended results.

Run from the repository root: `uv run --no-project --with numpy --with av python demo/pong/systests/gen_rules.py`.
"""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "demo"))
from pong.evaluation import reactions  # noqa: E402
from pong.spe.nes import NesQueries  # noqa: E402
from pong.streams import Params  # noqa: E402

GAP = 4  # absent frames between scenes, so that no rule sees two scenes at once
FEAT_DDL = (
    "CREATE LOGICAL SOURCE feat(frame INT64 NOT NULL, ball_found UINT64 NOT NULL, ball_x FLOAT64 NOT NULL, ball_y FLOAT64 NOT NULL, "
    "p1_found UINT64 NOT NULL, p1_y FLOAT64 NOT NULL, p2_found UINT64 NOT NULL, p2_y FLOAT64 NOT NULL);"
)


def scenes():
    rows = []  # (frame, found, x, y)
    f = 0

    def add(found, x, y):
        nonlocal f
        rows.append((f, found, float(x), float(y)))
        f += 1

    def gap(n=GAP):
        for _ in range(n):
            add(0, 0, 0)

    # 1: the ball flies right and leaves past the right edge: a goal for P1, two frames after its last sighting.
    for i in range(32):
        add(1, 300 + 10 * i, 200)
    gap(8)
    # 2: the ball vanishes mid-field (reset_ball): no goal.
    for i in range(20):
        add(1, 320 - 8 * i, 240)
    gap(8)
    # 3: the ball turns at P1's paddle: a paddle hit.
    for x in list(range(150, 49, -10)) + list(range(60, 341, 10)):
        add(1, x, 300)
    gap()
    # 4: the ball turns at the top wall: a wall bounce.
    ys = list(range(150, 69, -10)) + list(range(80, 391, 10))
    for i, y in enumerate(ys):
        add(1, 400 + 5 * i, y)
    gap()
    # 5: the ball leaves past the left edge: a goal for P2.
    for i in range(18):
        add(1, 200 - 10 * i, 250)
    gap(8)
    return rows


def reference_events(rows, q):
    by = {r[0]: r for r in rows}
    w, x1, pw = q.edge_window, q.g.width, q.paddle_window
    f1, f2 = q.g.ball_face_x(1), q.g.ball_face_x(2)
    cx = q.g.center_x
    out = []
    for f, found, x, y in rows:
        if f < 3:
            continue  # the ASOF join has no earlier rows to pair them with
        _, af, ax, ay = by[f - 1]
        _, bf, bx, by_ = by[f - 2]
        _, df, dx, _ = by[f - 3]
        goal = found == 0 and af == 0 and bf == 1 and df == 1 and ((bx < w and bx < dx) or (bx > x1 - w and bx > dx))
        hit = found == 1 and af == 1 and bf == 1 and (x - ax) * (ax - bx) < 0 and (ax < f1 + pw or ax > f2 - pw)
        wall = found == 1 and af == 1 and bf == 1 and (y - ay) * (ay - by_) < 0 and (ay < q.g.ball_y_min + q.wall_window or ay > q.g.ball_y_max - q.wall_window)
        if goal:
            out.append((f, 1, 2 if bx < cx else 1, bx, by_))
        elif hit:
            out.append((f, 2, 1 if ax < cx else 2, ax, ay))
        elif wall:
            out.append((f, 3, 0, ax, ay))
    return out


def reaction_scenes():
    """Scenes for Q4, as feature rows. The ball moves 10 px a frame, a paddle 12 px; between scenes the ball is gone."""
    rows = []
    pad = {1: 240.0, 2: 240.0}

    def add(x, d1=0, d2=0):
        pad[1] += d1
        pad[2] += d2
        rows.append({"frame": len(rows), "ball_found": int(x is not None), "ball_x": float(x if x is not None else 0.5), "ball_y": 240.0,
                     "p1_found": 1, "p1_y": pad[1], "p2_found": 1, "p2_y": pad[2]})

    def gap(n=6):
        for _ in range(n):
            add(None)

    def rally(right, left, moves=None):
        """The ball moves right for `right` frames, then left for `left`: the turn toward P1 is the first left frame.
        `moves` maps a frame offset from that turn to (d1, d2)."""
        moves = moves or {}
        xs = [300 + 10 * i for i in range(right)] + [300 + 10 * (right - 1) - 10 * k for k in range(1, left + 1)]
        for i, x in enumerate(xs):
            add(x, *moves.get(i - right, (0, 0)))

    gap()
    # A: P1 starts 3 frames after the turn toward it: a reaction of 3.
    rally(8, 10, {k: (12, 0) for k in (3, 4, 5)})
    gap()
    # B: a serve toward P2 (shown for 3 frames, then moving right); P2 starts after 4 frames: a reaction of 4. P1 starts
    # too, but the ball moves away from it: no reaction.
    for i in range(14):
        add(320 + 10 * max(0, i - 2), -12 if i in (5, 6) else 0, 12 if i in (7, 8, 9) else 0)  # the turn is frame 3
    gap()
    # C: P1 is still moving at the turn toward it, stops, starts again: no reaction.
    rally(8, 12, {k: (-12, 0) for k in (-2, -1, 0, 6, 7)})
    gap()
    # D: P1 starts after 2 frames, stops and starts again: only the first start is a reaction (2).
    rally(8, 12, {k: (12, 0) for k in (2, 3, 7, 8)})
    gap()
    # E: the ball turns back toward P2 before P1 moves; P1 starts later: no reaction. P2 starts 5 frames after the turn
    # toward it: a reaction of 5.
    xs = [300 + 10 * i for i in range(8)] + [370 - 10 * k for k in range(1, 5)] + [330 + 10 * k for k in range(1, 12)]
    for i, x in enumerate(xs):
        turn_p2 = 12  # the first frame moving right again
        add(x, -12 if i in (14, 15) else 0, -12 if i in (turn_p2 + 5, turn_p2 + 6) else 0)
    gap()
    # F: the ball leaves the field before P1 moves; P1 starts after that: no reaction.
    rally(8, 4)
    add(None)
    add(None, 12)
    add(None, 12)
    gap()
    # G: P2 hits a ball it did not move for and starts back in the frame of the turn: no reaction for P2 (before the
    # fix it paired with the turn toward P2 at the scene's start). P1 reacts after 3 frames.
    rally(8, 10, {0: (0, -12), 1: (0, -12), 3: (-12, 0), 4: (-12, 0)})
    gap()
    assert all(60 <= r[f"p{p}_y"] <= 420 for r in rows for p in (1, 2))
    return rows


def feat_source(rows):
    lines = [
        FEAT_DDL,
        "CREATE PHYSICAL SOURCE FOR feat TYPE File;",
        "ATTACH INLINE",
    ]
    lines += [f"{f},{found},{x},{y},1,240.0,1,240.0" for f, found, x, y in rows]
    return "\n".join(lines)


def main():
    q = NesQueries(Params(role="monitor", score="count"))
    rows = scenes()
    events = reference_events(rows, q)
    kinds = [(f, k, p) for f, k, p, _, _ in events]
    # One event per scene, and none for the ball that vanishes mid-field.
    assert kinds == [(33, 1, 1), (79, 2, 1), (121, 3, 0), (176, 1, 2)], kinds

    q2 = q.q2_history().removesuffix(" INTO hist_pipe")
    q2b = q.q2b_events().replace("FROM hist ", f"FROM ({q2}) ").replace("INTO events_out", "INTO events")
    rules = "\n".join(
        [
            "# name: operator/join/AsOfJoinPongRules.test",
            "# description: The Pong demo's event rules (pong.py, queries Q2 and Q2b in one query): three ASOF self-joins give each",
            "# frame the ball of the three frames before it, and conditions on them detect goals, paddle hits and wall bounces.",
            "# Crafted scenes: a goal on the right, the ball vanishing mid-field (no goal), a paddle hit, a wall bounce, a goal on",
            "# the left. Generated, with a Python version of the rules as the reference.",
            "# groups: [Join, StreamTableJoin, Conditional]",
            "",
            feat_source(rows),
            "",
            "CREATE SINK events(frame INT64 NOT NULL, kind INT64 NOT NULL, player INT64 NOT NULL, x FLOAT64 NOT NULL, y FLOAT64 NOT NULL) TYPE File;",
            "",
            q2b + ";",
            "----",
            *[f"{f} {k} {p} {x} {y}" for f, k, p, x, y in events],
            "",
        ]
    )
    (REPO / "nes-systests/operator/join/AsOfJoinPongRules.test").write_text(rules)

    # Q8 with a short horizon, so that the count also drops goals that leave the window.
    horizon, advance = 100, q.Q8_ADVANCE_FRAMES
    default_h = q.Q8_HORIZON_S * q.fps
    q8 = q.q8_score_count()
    assert q8.count(f"{default_h}") == 3, q8
    q8 = q8.replace(f"{default_h}", str(horizon))
    q8 = q8.replace("FROM hist)", f"FROM ({q2}))").replace("INTO score_out", "INTO score")
    goals = [(f, p) for f, k, p, _, _ in events if k == 1]
    last = rows[-1][0]
    hist_frames = [r[0] for r in rows if r[0] >= 3]
    expected = []
    # A window's output frame F counts the goals in frames [F - horizon, F); NES emits the windows that hold a row.
    for frame_out in range(advance, last + horizon + advance + 1, advance):
        lo, hi = frame_out - horizon, frame_out
        if not any(lo <= h < hi for h in hist_frames):
            continue
        s1 = sum(1 for g, p in goals if lo <= g < hi and p == 1)
        s2 = sum(1 for g, p in goals if lo <= g < hi and p == 2)
        expected.append((frame_out, s1, s2))
    count = "\n".join(
        [
            "# name: windows/SlidingWindowRunningCount.test",
            "# description: The Pong demo's running goal count (pong.py, query Q8) over its event rules: a sliding window as long",
            "# as the horizon stands in for a cumulative window. NES opens sliding windows at time 0 at the earliest, so the query",
            "# shifts the time by the window size and back, to count from the first frame on. Same scenes as",
            "# operator/join/AsOfJoinPongRules.test, with a horizon of 100 frames, so that goals also drop out of the count.",
            "# groups: [WindowOperators, Aggregation, Join, Conditional]",
            "",
            feat_source(rows),
            "",
            "CREATE SINK score(frame UINT64 NOT NULL, score1 INT64 NOT NULL, score2 INT64 NOT NULL) TYPE File;",
            "",
            q8 + ";",
            "----",
            *[f"{f} {a} {b}" for f, a, b in expected],
            "",
        ]
    )
    (REPO / "nes-systests/windows/SlidingWindowRunningCount.test").write_text(count)
    print("q8 rows", len(expected))

    # Q4 over Q2, on its own scenes.
    rrows = reaction_scenes()
    expected = reactions(rrows)
    assert [(r["player"], r["frames"]) for r in expected] == [(1, 3), (2, 4), (1, 2), (2, 5), (1, 3)], expected
    q4 = q.q4_reaction().replace("FROM hist", f"FROM ({q2})").replace("INTO reaction_out", "INTO reaction")
    reaction = "\n".join(
        [
            "# name: operator/join/AsOfJoinPongReaction.test",
            "# description: The Pong demo's reaction times (pong.py, query Q4 over Q2's history): the frames from the ball turning",
            "# toward a player, while their paddle stands still, to the paddle's first start. Each start looks up its player's",
            "# latest event with an equality ASOF join, in a UNION of both players. Crafted scenes: reactions after a rally and",
            "# a serve, a paddle moving at the turn, a second start, a turn away, the ball leaving, a start in the turn's own frame.",
            "# Generated, with a Python version of the definition as the reference.",
            "# groups: [Join, StreamTableJoin, Union, Conditional]",
            "",
            FEAT_DDL,
            "CREATE PHYSICAL SOURCE FOR feat TYPE File;",
            "ATTACH INLINE",
            *[f"{r['frame']},{r['ball_found']},{r['ball_x']},{r['ball_y']},1,{r['p1_y']},1,{r['p2_y']}" for r in rrows],
            "",
            "CREATE SINK reaction(player INT64 NOT NULL, turn_frame INT64 NOT NULL, frame INT64 NOT NULL, frames INT64 NOT NULL) TYPE File;",
            "",
            q4 + ";",
            "----",
            *[f"{r['player']} {r['turn_frame']} {r['frame']} {r['frames']}" for r in expected],
            "",
        ]
    )
    (REPO / "nes-systests/operator/join/AsOfJoinPongReaction.test").write_text(reaction)
    print("q4 reactions", expected)


main()
