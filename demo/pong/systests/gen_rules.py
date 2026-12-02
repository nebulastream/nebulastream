# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Generates the systests for the Pong demo's rules: Q2 + Q2b (ASOF self-join history, event rules) and Q8 (running goal
count with the shifted sliding window), on a crafted feature sequence. Expected values come from a Python version of
the rules, which also checks the scenes' intended events.

Run from the repository root: `uv run --no-project --with numpy --with av python demo/pong/systests/gen_rules.py`.
"""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "demo" / "pong"))
import pong  # noqa: E402

GAP = 4  # absent frames between scenes, so that no rule sees two scenes at once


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


def feat_source(rows):
    lines = [
        "CREATE LOGICAL SOURCE feat(frame INT64 NOT NULL, ball_found UINT64 NOT NULL, ball_x FLOAT64 NOT NULL, ball_y FLOAT64 NOT NULL, "
        "p1_found UINT64 NOT NULL, p1_y FLOAT64 NOT NULL, p2_found UINT64 NOT NULL, p2_y FLOAT64 NOT NULL);",
        "CREATE PHYSICAL SOURCE FOR feat TYPE File;",
        "ATTACH INLINE",
    ]
    lines += [f"{f},{found},{x},{y},1,240.0,1,240.0" for f, found, x, y in rows]
    return "\n".join(lines)


def main():
    q = pong.NesQueries(pong.Config(nes="monitor", nes_score="count"))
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


main()
