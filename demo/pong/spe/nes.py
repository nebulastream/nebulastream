# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""What NebulaStream runs for Pong: the SQL queries, sources and sinks that make NES watch, referee and play Pong.

Pong-specific knowledge (colors, regions, rules) exists on the NES side only here, as constants in the SQL; everything
NES runs is general functionality. The run reaches this module only through the contract (pong.streams): its
parameters and its streams. demo/spes/nes.py deploys what deployment() returns."""

from __future__ import annotations

from typing import Any


from harness.spe import Run
from pong.streams import BAND_COLOR, DIGIT_COLOR, HUE_RANGES, LOCATION_OBJECTS, REACTION_MOVE_PX, Params
from spes.nes import NesDeployment


def I1(value: int) -> str:
    """An INT64 literal: bare integer literals get the smallest type that holds them (e.g. UINT8)."""
    return f"INT64({int(value)})"


def F1(value: float) -> str:
    return f"FLOAT64({float(value)})"


class NesQueries:
    """The SQL, sources and sinks for a run with these parameters.

    The frame id is the event time, so a window of "SIZE 300 MS" spans 300 frames.
    """

    VIDEO_OPTIONS = "probesize=32;analyzeduration=0"  # fflags=nobuffer drops the first frame (N1 spike)

    SINK_NAMES = {
        "features": "features_out",
        "events": "events_out",
        "stats": "stats_out",
        "score": "score_out",
        "reaction": "reaction_out",
        "cmd_award": "cmd_award",
        "cmd_p2": "cmd_p2",
    }
    """The TCP sink that writes each output stream."""

    def __init__(self, p: Params):
        self.p = p
        g = p.geo
        self.g = g
        self.fps = p.fps
        step = g.max_step(p.fps)
        self.edge_window = step + g.ball  # the goal rule's window: max step plus the ball size (40 px at 30 fps)
        self.wall_window = step + g.ball // 2  # center of a bouncing ball, at most one step from the wall
        self.paddle_window = step + g.ball // 2

    # --- catalog -------------------------------------------------------------------------------------------------

    def video_source(self, url: str) -> dict[str, Any]:
        g = self.g
        config = {
            "URL": url,
            "PIXEL_FORMAT": "bgr24",
            "WIDTH": g.width,
            "HEIGHT": g.height,
            "DECODER_THREADS": 1,
            "PTS_TIME_BASE": f"1/{self.fps}",
        }
        if url.startswith("tcp://"):
            config["FORMAT"] = "nut"
            config["OPTIONS"] = self.VIDEO_OPTIONS
        return {
            "name": "video",
            "schema": {"PTS": "INT64", "WIDTH": "UINT32", "HEIGHT": "UINT32", "IMAGE": "VARSIZED"},
            "type": "Video",
            "parser": {"TYPE": "NATIVE"},
            "config": config,
        }

    def location_sources(self, run: Run) -> list[dict[str, Any]]:
        """One TCP source per located object, reading the game's location stream (location_lines) as JSON lines.
        FLUSH_INTERVAL_MS 0 hands every line on as it arrives; the default holds a partial buffer for 100 ms, and Q1b's
        join would wait for it."""
        return [
            {
                "name": f"loc_{obj}",
                "schema": {"FRAME": "INT64", "SEAL": "INT64", "FOUND": "UINT64", "X": "FLOAT64", "Y": "FLOAT64"},
                "type": "TCP",
                "parser": {"TYPE": "JSON"},
                "config": {"SOCKET_HOST": run.host, "SOCKET_PORT": run.streams[f"loc_{obj}"].port, "FLUSH_INTERVAL_MS": 0},
            }
            for obj in self.p.locations
        ]

    def sink_schemas(self) -> dict[str, dict[str, str]]:
        """The NES schema of each output stream: the contract's fields, in its order, with NES types."""
        # Q7 passes the frame through (INT64); Q8 reports the end of its window (UINT64).
        return {
            "features": self.feature_schema(),
            "events": {"FRAME": "INT64", "KIND": "INT64", "PLAYER": "INT64", "X": "FLOAT64", "Y": "FLOAT64"},
            "stats": {
                "WINDOW_START": "UINT64", "WINDOW_END": "UINT64", "HITS1": "INT64", "HITS2": "INT64", "GOALS1": "INT64",
                "GOALS2": "INT64", "SPEED_SUM": "FLOAT64", "SPEED_N": "INT64", "SPEED_MAX": "FLOAT64"},
            "score": {"FRAME": "UINT64" if self.p.score == "count" else "INT64", "SCORE1": "INT64", "SCORE2": "INT64"},
            "reaction": {"PLAYER": "INT64", "TURN_FRAME": "INT64", "FRAME": "INT64", "FRAMES": "INT64"},
            "cmd_award": {"REF_FRAME": "INT64", "PLAYER": "INT64"},
            "cmd_p2": {"REF_FRAME": "INT64", "ACTION": "INT64"},
        }

    def sinks(self, run: Run) -> list[dict[str, Any]]:
        """A TCP sink per output stream of the run, then the pipes' sinks."""
        schemas = self.sink_schemas()
        tcp = [
            {
                "name": self.SINK_NAMES[s.name],
                "type": "TCP",
                "schema": schemas[s.name],
                "config": {"SOCKET_HOST": run.host, "SOCKET_PORT": s.port},
                "parser": {"TYPE": "JSON"},
            }
            for s in run.streams.values()
            if s.direction == "out"
        ]
        # NATIVE: the pipe carries the tuple buffers themselves, and its sources read them with the NATIVE format.
        pipes = [
            {"name": f"{name}_pipe", "type": "Pipe", "schema": schema, "config": {"PIPE_NAME": name}, "parser": {"TYPE": "NATIVE"}}
            for name, schema in self.pipe_schemas().items()
        ]
        return tcp + pipes

    def pipe_schemas(self) -> dict[str, dict[str, str]]:
        """The inter-query pipes (the Pipe plugin): each is a Pipe sink `<name>_pipe` that one query writes and a Pipe
        source `<name>` that later queries read. Both sides must declare the same fields, in the same order."""
        score = {"S1": "INT64", "S2": "INT64"} if self.p.score == "read" else {}
        feat = self.feature_schema()
        hist = {
            **feat,
            "A_T": "INT64", "A_FOUND": "UINT64", "A_X": "FLOAT64", "A_Y": "FLOAT64", "A_P1_Y": "FLOAT64", "A_P2_Y": "FLOAT64",
            **({"A_S1": "INT64", "A_S2": "INT64"} if score else {}),
            "B_T": "INT64", "B_FOUND": "UINT64", "B_X": "FLOAT64", "B_Y": "FLOAT64", "B_P1_Y": "FLOAT64", "B_P2_Y": "FLOAT64",
            "D_T": "INT64", "D_FOUND": "UINT64", "D_X": "FLOAT64",
        }
        blobs = {"FRAME": "INT64", **{obj.upper(): "UINT64" for obj in self.detected()}, **score}
        return {"blobs": blobs, "feat": feat, "hist": hist}

    def pipe_sources(self) -> list[dict[str, Any]]:
        return [
            {"name": name, "schema": schema, "type": "Pipe", "parser": {"TYPE": "NATIVE"}, "config": {"PIPE_NAME": name}}
            for name, schema in self.pipe_schemas().items()
        ]

    def feature_schema(self) -> dict[str, str]:
        cols = {
            "FRAME": "INT64", "BALL_FOUND": "UINT64", "BALL_X": "FLOAT64", "BALL_Y": "FLOAT64",
            "P1_FOUND": "UINT64", "P1_Y": "FLOAT64", "P2_FOUND": "UINT64", "P2_Y": "FLOAT64",
        }
        if self.p.score == "read":
            cols |= {"S1": "INT64", "S2": "INT64"}
        return cols

    # --- queries ---------------------------------------------------------------------------------------------------

    def blob_params(self) -> dict[str, dict[str, Any]]:
        """The parameters of Q1a's IMAGE_* chain per object (also written to the golden frames for the NES gtest)."""
        g = self.g
        pad = lambda p: (int(g.paddle_x(p)) - 15, g.band_h, int(g.paddle_x(p)) + 15, g.height)  # noqa: E731
        ball_area = g.ball * g.ball
        pad_area = g.paddle_w * g.paddle_h
        params = {
            "ball": ((0, g.band_h, g.width, g.height), (ball_area // 5, ball_area * 4)),
            "p1": (pad(1), (pad_area * 2 // 7, pad_area * 2)),
            "p2": (pad(2), (pad_area * 2 // 7, pad_area * 2)),
        }
        return {
            obj: {"crop": crop, "low": (HUE_RANGES[obj][0], 100, 100), "high": (HUE_RANGES[obj][1], 255, 255), "kernel": 3, "area": area}
            for obj, (crop, area) in params.items()
        }

    @staticmethod
    def score_threshold() -> int:
        return (sum(BAND_COLOR) + sum(DIGIT_COLOR)) // 6

    def _blob(self, obj: str, p: dict[str, Any]) -> str:
        x0, y0, x1, y1 = p["crop"]
        lo, hi = p["low"], p["high"]
        return (
            f"IMAGE_LARGEST_BLOB(IMAGE_MORPH_OPEN(IMAGE_IN_RANGE(IMAGE_BGR2HSV(IMAGE_CROP(img, {x0}, {y0}, {x1}, {y1})), "
            f"{lo[0]}, {lo[1]}, {lo[2]}, {hi[0]}, {hi[1]}, {hi[2]}), {p['kernel']}), {p['area'][0]}, {p['area'][1]}) AS {obj}"
        )

    def detected(self) -> list[str]:
        """The objects that NES finds in the video: all but those it gets as location streams."""
        return [obj for obj in LOCATION_OBJECTS if obj not in self.p.locations]

    def q1a_ingest(self) -> str:
        g = self.g
        params = self.blob_params()
        cols = ["frame", *(self._blob(obj, params[obj]) for obj in self.detected())]
        if self.p.score == "read":
            for p in (1, 2):
                x0, y0, x1, y1 = g.score_rect(p)
                cols.append(f"IMAGE_READ_7SEG(img, {x0}, {y0}, {x1}, {y1}, 2, {self.score_threshold()}) AS s{p}")
        if cols == ["frame"]:
            # Everything comes from location streams: the video only carries the frame ids that the rest joins on.
            return "SELECT PTS AS frame FROM video INTO blobs_pipe"
        return (
            f"SELECT {', '.join(cols)} "
            f"FROM (SELECT PTS AS frame, IMAGE_FROM_RAW(IMAGE, WIDTH, HEIGHT, 1) AS img FROM video) "
            f"INTO blobs_pipe"
        )

    def q1b_unpack(self) -> str:
        """Unpacks the blobs that Q1a found into features. The objects that NES gets as location streams are joined
        in instead: an ASOF join on the frame picks the location record of the same frame, and the seal lines
        (location_lines) only move the join's watermark, because the join matches SEAL 0 only. The time stays the
        frame: the pipe hands the join's watermark on to every query that reads feat."""
        # Blob centroids are pixel indices; +0.5 moves them to the script's coordinates (pixel i spans [i, i+1)).
        unpack = {
            "ball": ["BITS(ball, 0, 1) AS ball_found", "BITS(ball, 1, 16) / 4.0 + 0.5 AS ball_x", "BITS(ball, 17, 16) / 4.0 + 0.5 AS ball_y"],
            "p1": ["BITS(p1, 0, 1) AS p1_found", "BITS(p1, 17, 16) / 4.0 + 0.5 AS p1_y"],
            "p2": ["BITS(p2, 0, 1) AS p2_found", "BITS(p2, 17, 16) / 4.0 + 0.5 AS p2_y"],
        }
        cols = ["frame", *(c for obj in self.detected() for c in unpack[obj])]
        if self.p.score == "read":
            cols += ["s1", "s2"]
        if not self.p.locations:
            return f"SELECT {', '.join(cols)} FROM blobs INTO feat_pipe"
        located = {
            "ball": "found AS ball_found, x AS ball_x, y AS ball_y",
            "p1": "found AS p1_found, y AS p1_y",
            "p2": "found AS p2_found, y AS p2_y",
        }
        joins = "".join(
            f"ASOF JOIN (SELECT frame + seal AS {obj}_t, seal AS {obj}_seal, {located[obj]} FROM loc_{obj}) "
            f"ON seal = {obj}_seal TIME(frame, {obj}_t) "
            for obj in self.p.locations
        )
        feat = ", ".join(name.lower() for name in self.feature_schema())
        return f"SELECT {feat} FROM (SELECT {', '.join(cols)}, INT64(0) AS seal FROM blobs) {joins}INTO feat_pipe"

    def q1c_features(self) -> str:
        return "SELECT * FROM feat INTO features_out"

    def q2_history(self) -> str:
        """The current frame with the ball of the three frames before it, and the paddles of the two before it: ASOF picks the right row with the greatest
        time <= the left time, so shifting the right side by +k pairs frame f with frame f-k. The columns are listed so
        that they match the hist pipe's schema."""
        score = self.p.score == "read"
        a_cols = "frame + 1 AS a_t, ball_found AS a_found, ball_x AS a_x, ball_y AS a_y, p1_y AS a_p1_y, p2_y AS a_p2_y" + (
            ", s1 AS a_s1, s2 AS a_s2" if score else ""
        )
        cols = ", ".join(name.lower() for name in self.pipe_schemas()["hist"])
        return (
            f"SELECT {cols} FROM (SELECT * FROM feat) "
            f"ASOF JOIN (SELECT {a_cols} FROM feat) TIME(frame, a_t) "
            "ASOF JOIN (SELECT frame + 2 AS b_t, ball_found AS b_found, ball_x AS b_x, ball_y AS b_y, p1_y AS b_p1_y, p2_y AS b_p2_y FROM feat) "
            "TIME(frame, b_t) "
            "ASOF JOIN (SELECT frame + 3 AS d_t, ball_found AS d_found, ball_x AS d_x FROM feat) TIME(frame, d_t) "
            "INTO hist_pipe"
        )

    # Rules over a hist row (frame f = c, a = f-1, b = f-2, d = f-3).

    def rule_goal(self) -> str:
        w, x1 = self.edge_window, self.g.width
        return (
            f"(ball_found = 0 AND a_found = 0 AND b_found = 1 AND d_found = 1 AND "
            f"((b_x < {w} AND b_x < d_x) OR (b_x > {x1 - w} AND b_x > d_x)))"
        )

    def rule_paddle_hit(self) -> str:
        w = self.paddle_window
        f1, f2 = self.g.ball_face_x(1), self.g.ball_face_x(2)
        return (
            "(ball_found = 1 AND a_found = 1 AND b_found = 1 AND (ball_x - a_x) * (a_x - b_x) < 0 AND "
            f"(a_x < {f1 + w} OR a_x > {f2 - w}))"
        )

    def rule_wall(self) -> str:
        w = self.wall_window
        y0, y1 = self.g.ball_y_min, self.g.ball_y_max
        return (
            "(ball_found = 1 AND a_found = 1 AND b_found = 1 AND (ball_y - a_y) * (a_y - b_y) < 0 AND "
            f"(a_y < {y0 + w} OR a_y > {y1 - w}))"
        )

    def q2b_events(self) -> str:
        goal, hit, wall = self.rule_goal(), self.rule_paddle_hit(), self.rule_wall()
        cx = self.g.center_x
        player = f"Conditional({goal}, Conditional(b_x < {cx}, {I1(2)}, {I1(1)}), Conditional({hit}, Conditional(a_x < {cx}, {I1(1)}, {I1(2)}), {I1(0)}))"
        x = f"Conditional({goal}, b_x, a_x)"
        y = f"Conditional({goal}, b_y, a_y)"
        return (
            f"SELECT frame, Conditional({goal}, {I1(1)}, Conditional({hit}, {I1(2)}, {I1(3)})) AS kind, {player} AS player, {x} AS x, {y} AS y "
            f"FROM hist WHERE {goal} OR {hit} OR {wall} INTO events_out"
        )

    def q3_stats(self) -> str:
        goal, hit = self.rule_goal(), self.rule_paddle_hit()
        cx = self.g.center_x
        moving = "(ball_found = 1 AND a_found = 1)"
        speed = f"SQRT((ball_x - a_x) * (ball_x - a_x) + (ball_y - a_y) * (ball_y - a_y)) * {F1(self.fps)}"
        return (
            "SELECT start AS window_start, end AS window_end, "
            f"SUM(Conditional({hit} AND a_x < {cx}, {I1(1)}, {I1(0)})) AS hits1, SUM(Conditional({hit} AND a_x >= {cx}, {I1(1)}, {I1(0)})) AS hits2, "
            f"SUM(Conditional({goal} AND b_x >= {cx}, {I1(1)}, {I1(0)})) AS goals1, SUM(Conditional({goal} AND b_x < {cx}, {I1(1)}, {I1(0)})) AS goals2, "
            f"SUM(Conditional({moving}, {speed}, {F1(0)})) AS speed_sum, SUM(Conditional({moving}, {I1(1)}, {I1(0)})) AS speed_n, "
            f"MAX(Conditional({moving}, {speed}, {F1(0)})) AS speed_max "
            f"FROM hist WINDOW TUMBLING(frame, SIZE {10 * self.fps} MS) INTO stats_out"
        )

    # Q4's rules over a hist row, as in reactions().

    def rule_toward(self, player: int) -> str:
        """The first frame that shows the ball moving toward `player` again (after the other paddle's hit, or a serve)."""
        closer, back = ("<", ">=") if player == 1 else (">", "<=")
        return f"(ball_found = 1 AND a_found = 1 AND ball_x {closer} a_x AND (b_found = 0 OR a_x {back} b_x))"

    def rule_moving(self, player: int, frame: str = "") -> str:
        """The paddle moved into this frame, or with frame="a_", into the frame before."""
        before = {"": "a_", "a_": "b_"}[frame]
        return f"ABS({frame}p{player}_y - {before}p{player}_y) > {F1(REACTION_MOVE_PX)}"

    def rule_start(self, player: int) -> str:
        return f"(p{player}_found = 1 AND {self.rule_moving(player)} AND NOT ({self.rule_moving(player, 'a_')}))"

    def q4_reaction(self) -> str:
        """Reaction times (reactions()): the frames from a turn toward a player, at which their paddle stood still, to
        the paddle's first start after it. A start looks up the player's latest event with an ASOF join on the time in
        half frames: a turn of either direction or the ball leaving the field at 2 * frame, a start at 2 * frame + 1, so
        that a start does not see itself and does see a turn of its own frame. Every hist row is on the join's right
        side, so that the watermark passes each frame, but only events have the key that a start asks for (ON one = e_key);
        the other rows can never match. The doubled time stays in Q4, which writes no pipe."""
        event = f"({self.rule_toward(1)} OR {self.rule_toward(2)} OR (ball_found = 0 AND a_found = 1))"

        def part(p: int) -> str:
            start = self.rule_start(p)
            events = (
                f"SELECT frame * {I1(2)} + Conditional({event}, {I1(0)}, {I1(1)}) AS e_t, "
                f"Conditional({event} OR {start}, {I1(1)}, {I1(0)}) AS e_key, frame AS e_frame, "
                f"Conditional({self.rule_toward(p)} AND NOT ({self.rule_moving(p)}), {I1(1)}, {I1(0)}) AS e_counts FROM hist"
            )
            return (
                f"SELECT {I1(p)} AS player, e_frame AS turn_frame, frame, frame - e_frame AS frames "
                f"FROM (SELECT frame, frame * {I1(2)} AS t, {I1(1)} AS one FROM hist WHERE {start}) "
                f"ASOF JOIN ({events}) ON one = e_key TIME(t, e_t) WHERE e_counts = 1"
            )

        return f"{part(1)} UNION {part(2)} INTO reaction_out"

    def q5_referee(self) -> str:
        return (
            f"SELECT frame AS ref_frame, Conditional(b_x < {self.g.center_x}, {I1(2)}, {I1(1)}) AS player "
            f"FROM hist WHERE {self.rule_goal()} INTO cmd_award"
        )

    def q6_player(self) -> str:
        """NES as player 2: predict_intercept in SQL, with velocities in px/frame."""
        g = self.g
        face = g.ball_face_x(2)
        dead = self.p.deadzone_px
        target = (
            f"Conditional(ball_found = 1 AND a_found = 1 AND ball_x > a_x, "
            f"REFLECT(ball_y + (ball_y - a_y) * ({face} - ball_x) / (ball_x - a_x), {g.ball_y_min}, {g.ball_y_max}), {F1(g.center_y)})"
        )
        return (
            f"SELECT frame AS ref_frame, Conditional(target > p2_y + {dead}, {I1(1)}, Conditional(target < p2_y - {dead}, {I1(-1)}, {I1(0)})) AS action "
            f"FROM (SELECT frame, p2_y, {target} AS target FROM hist) INTO cmd_p2"
        )

    def q7_score_read(self) -> str:
        return "SELECT frame, s1 AS score1, s2 AS score2 FROM hist WHERE s1 >= 0 AND s2 >= 0 AND (s1 <> a_s1 OR s2 <> a_s2) INTO score_out"

    # Q8's stand-in for a cumulative window: a sliding window as long as the longest game it counts. NES opens sliding
    # windows at time 0 at the earliest, so the first one that covers frame 0 would end only after the whole horizon;
    # shifting the time by the horizon makes the window that ends `advance` frames after any frame start before frame 0.
    # The slice store keeps every open window's slice list ((horizon / advance)^2 pointers, about 50 MB for 10 min at 10
    # frames), so the horizon is bounded: in a longer game, goals older than the horizon drop out of the count.
    Q8_HORIZON_S = 600
    Q8_ADVANCE_FRAMES = 10

    def q8_score_count(self) -> str:
        """NES's own running goal count. NES has no cumulative window yet, so a sliding window over the game's horizon
        stands in for one (see Q8_HORIZON_S). Every hist row goes in, so that the watermark advances every frame."""
        goal = self.rule_goal()
        cx = self.g.center_x
        h = self.Q8_HORIZON_S * self.fps
        goals = (
            f"SELECT frame + {I1(h)} AS t, Conditional({goal} AND b_x >= {cx}, {I1(1)}, {I1(0)}) AS g1, "
            f"Conditional({goal} AND b_x < {cx}, {I1(1)}, {I1(0)}) AS g2 FROM hist"
        )
        counts = f"SELECT end, SUM(g1) AS score1, SUM(g2) AS score2 FROM ({goals}) WINDOW SLIDING(t, SIZE {h} MS, ADVANCE BY {self.Q8_ADVANCE_FRAMES} MS)"
        return f"SELECT end - UINT64({h}) AS frame, score1, score2 FROM ({counts}) INTO score_out"

    def plan(self) -> list[list[tuple[str, str]]]:
        """The queries to start, in stages: every query of a stage must be Running before the next stage starts,
        because a pipe consumer that starts before its producer fails."""
        stages: list[list[tuple[str, str]]] = [
            [("Q1a", self.q1a_ingest())],
            [("Q1b", self.q1b_unpack())],
            [("Q1c", self.q1c_features()), ("Q2", self.q2_history())],
        ]
        last = [("Q2b", self.q2b_events()), ("Q3", self.q3_stats()), ("Q4", self.q4_reaction())]
        if self.p.role in ("referee", "both"):
            last.append(("Q5", self.q5_referee()))
        if self.p.role in ("player", "both"):
            last.append(("Q6", self.q6_player()))
        if self.p.score == "read":
            last.append(("Q7", self.q7_score_read()))
        elif self.p.score == "count":
            last.append(("Q8", self.q8_score_count()))
        stages.append(last)
        return stages


def deployment(run: Run) -> NesDeployment:
    """What NES runs for this run: the video and location sources, a TCP sink per output stream, the pipes between the
    queries, and the queries in their start order."""
    q = NesQueries(Params.from_json(run.params))
    video = run.streams["video"]
    return NesDeployment(
        sources=[q.video_source(f"tcp://{run.host}:{video.port}"), *q.location_sources(run), *q.pipe_sources()],
        sinks=q.sinks(run),
        stages=q.plan(),
    )
