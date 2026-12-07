# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The contract between Pong and an engine: what the engine is told about a run, and the streams it reads and writes.

An engine's implementation of Pong (spe/<engine>.py) knows the run only through this module: the parameters (Params,
saved as "params" in run.json) and the streams (streams(), "streams" in run.json). It never imports the game.

The game listens on every port, and the engine connects. The engine reads the video, every frame as the game renders
it, and the locations of the objects that the video leaves out (Params.locations). Which streams it writes depends on
the parameters:

    features   always                where the ball and the paddles are in every frame (with score read, also the score)
    events     always                goals (kind 1), paddle hits (2) and wall bounces (3)
    stats      always                hits, goals and ball speeds per 10 s of frames
    reaction   always                reaction times: from the ball turning toward a player to their paddle's start
    score      score read or count   the score: read from the frame's digits, or counted from goals
    cmd_award  role referee or both  award_point decisions: with an external referee, the game waits for them
    cmd_p2     role player or both   the actions of the right paddle: the engine plays it
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any


from harness.net import json_line
from harness.spe import Stream


PORT_OFFSETS = {
    "video": 0,
    "input_p1": 1,
    "input_p2": 2,
    "loc_ball": 3,
    "loc_p1": 4,
    "loc_p2": 5,
    "features": 100,
    "events": 101,
    "stats": 102,
    "score": 103,
    "reaction": 104,
    "cmd_award": 200,
    "cmd_p2": 201,
}
"""The wire contract's port map (plan §4.2): port = --port-base + offset. The script listens on all of them."""

LOCATION_OBJECTS = ("ball", "p1", "p2")
"""The objects that the video can leave out (Params.locations); the engine then gets their locations as streams. p1 is
the left paddle, p2 the right one."""

ROLES = ("monitor", "referee", "player", "both")
"""What the engine does beyond watching: as the referee it awards the points (cmd_award), as the player it plays the right
paddle (cmd_p2)."""

SCORE_MODES = ("off", "read", "count")
"""Whether the engine reports the score: off, read from the digits in the frame, or count from the goals it sees."""

# BGR colors. OpenCV hues: ball 30 (yellow), P1 90 (cyan), P2 150 (magenta). Gray and black have zero saturation.
BALL_COLOR = (0, 255, 255)
P1_COLOR = (255, 255, 0)
P2_COLOR = (255, 0, 255)
BAND_COLOR = (40, 40, 40)
DIGIT_COLOR = (128, 128, 128)
NET_COLOR = (60, 60, 60)
HUE_RANGES = {"ball": (20, 40), "p1": (80, 100), "p2": (140, 160)}

# The score band layout is part of the contract (`--nes-score read`): two digits per player with a leading zero; a
# digit is DIGIT_W x DIGIT_H with segments DIGIT_T thick; the two digits are DIGIT_T apart. A general reader that knows
# only the rectangle and the number of digits recovers this as: segment thickness = height / 7, gap = thickness.
DIGIT_W, DIGIT_H, DIGIT_T = 18, 28, 4
SCORE_Y0 = 6


@dataclass(frozen=True)
class Geometry:
    """Frame geometry and physics. Positions are object centers in pixels, origin top-left, y down."""

    width: int = 640
    height: int = 480
    band_h: int = 40
    ball: int = 10
    paddle_w: int = 10
    paddle_h: int = 70
    paddle_inset: int = 30
    paddle_speed: float = 360.0
    ball_speed: float = 300.0
    speedup: float = 1.05
    ball_speed_max: float = 900.0
    bounce_deg: float = 60.0
    serve_deg: float = 30.0
    serve_hidden_s: float = 0.5
    serve_show_s: float = 0.5
    start_show_s: float = 1.0

    @property
    def field_x0(self) -> float:
        return 0.0

    @property
    def field_x1(self) -> float:
        return float(self.width)

    @property
    def field_y0(self) -> float:
        return float(self.band_h)

    @property
    def field_y1(self) -> float:
        return float(self.height)

    @property
    def center_x(self) -> float:
        return self.width / 2

    @property
    def center_y(self) -> float:
        return (self.field_y0 + self.field_y1) / 2

    def paddle_x(self, player: int) -> float:
        return float(self.paddle_inset if player == 1 else self.width - self.paddle_inset)

    def ball_face_x(self, player: int) -> float:
        """The ball center's x when the ball touches the paddle's face."""
        half = (self.paddle_w + self.ball) / 2
        return self.paddle_x(player) + half if player == 1 else self.paddle_x(player) - half

    @property
    def ball_y_min(self) -> float:
        return self.field_y0 + self.ball / 2

    @property
    def ball_y_max(self) -> float:
        return self.field_y1 - self.ball / 2

    @property
    def paddle_y_min(self) -> float:
        return self.field_y0 + self.paddle_h / 2

    @property
    def paddle_y_max(self) -> float:
        return self.field_y1 - self.paddle_h / 2

    def score_rect(self, player: int) -> tuple[int, int, int, int]:
        """(x0, y0, x1, y1) of a player's two score digits; 640 wide: P1 [260, 300), P2 [340, 380), y [6, 34)."""
        w = 2 * DIGIT_W + DIGIT_T
        cx = self.width // 2
        x0 = cx - 20 - w if player == 1 else cx + 20
        return x0, SCORE_Y0, x0 + w, SCORE_Y0 + DIGIT_H

    def max_step(self, fps: int) -> int:
        """The most a ball moves along one axis per frame."""
        return math.ceil(self.ball_speed_max / fps)


def location_record(truth: dict[str, Any], obj: str, geo: Geometry) -> dict[str, Any]:
    """Where `obj` is in a frame, for its location stream (--nes-locations): its center in the frame's pixel
    coordinates, as NES's detection reports it, and whether it is on the field (FOUND). It is derived from the frame's
    truth record, so that a replay sends the same records as the live game."""
    if obj == "ball":
        return {"FRAME": truth["frame"], "FOUND": int(truth["ball_visible"]), "X": truth["ball_x"], "Y": truth["ball_y"]}
    p = int(obj[1])
    return {"FRAME": truth["frame"], "FOUND": 1, "X": geo.paddle_x(p), "Y": truth[f"{obj}_y"]}


def location_lines(truth: dict[str, Any], obj: str, geo: Geometry) -> bytes:
    """What a location stream sends per frame, with the source's field names as keys: the frame's location_record
    (SEAL 0), then a seal line (SEAL 1). Q1b's ASOF join emits a frame only once the stream's watermark, the latest time
    it has seen, is past the frame; with the record alone, each frame would wait for the next frame's record. The seal
    line's time is the next frame's (Q1b: frame + seal), which moves the watermark past the frame at once. The join only
    matches lines with SEAL 0, so a seal line is never taken for the next frame's location."""
    rec = location_record(truth, obj, geo)
    return json_line({**rec, "SEAL": 0}) + json_line({**rec, "SEAL": 1})


REACTION_MOVE_PX = 2.0
"""A paddle moves between two frames if its center moves more than this (it moves 12 px a frame at 360 px/s and 30 fps;
detection noise stays below 1 px). The definition of a reaction (pong.evaluation.Reactions) uses it."""


@dataclass(frozen=True)
class Params:
    """What the engine is told about a Pong run, saved as "params" in run.json: the scene and the task."""

    geo: Geometry = field(default_factory=Geometry)
    fps: int = 30
    role: str = "monitor"  # ROLES
    score: str = "off"  # SCORE_MODES
    locations: tuple[str, ...] = ()  # in LOCATION_OBJECTS order: left out of the video, sent as location streams
    deadzone_px: float = 6.0  # the game's AI keeps its paddle still while the target is this close to its center

    def to_json(self) -> dict[str, Any]:
        g = self.geo
        return {
            "geometry": asdict(g),
            "fps": self.fps,
            "role": self.role,
            "score": self.score,
            "locations": list(self.locations),
            "deadzone_px": self.deadzone_px,
            # The scene's constants, for engines whose implementation cannot import this module.
            "colors_bgr": {"ball": BALL_COLOR, "p1": P1_COLOR, "p2": P2_COLOR, "band": BAND_COLOR, "digits": DIGIT_COLOR},
            "hue_ranges": HUE_RANGES,
            "score_rects": {"p1": g.score_rect(1), "p2": g.score_rect(2)},
            "reaction_move_px": REACTION_MOVE_PX,
        }

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> Params:
        return cls(Geometry(**d["geometry"]), d["fps"], d["role"], d["score"], tuple(d["locations"]), d["deadzone_px"])


INT, FLOAT, STR = "int", "float", "str"
LOCATION_FIELDS = {"FRAME": INT, "SEAL": INT, "FOUND": INT, "X": FLOAT, "Y": FLOAT}


def feature_fields(score: str) -> dict[str, str]:
    fields = {"frame": INT, "ball_found": INT, "ball_x": FLOAT, "ball_y": FLOAT, "p1_found": INT, "p1_y": FLOAT, "p2_found": INT, "p2_y": FLOAT}
    return fields | ({"s1": INT, "s2": INT} if score == "read" else {})


def streams(p: Params, port_base: int, codec: str) -> dict[str, Stream]:
    """The streams of a run with these parameters: what the engine reads, and what it must write."""

    def s(name: str, direction: str, fmt: str, fields: dict[str, str], doc: str) -> Stream:
        return Stream(name, direction, port_base + PORT_OFFSETS[name], fmt, fields, doc)

    out = [
        s("video", "in", "nut/" + ("h264" if codec == "libx264" else codec), {},
          "every frame as the game renders it, BGR at geometry.width x geometry.height; PTS is the frame id in 1/fps"),
        *(s(f"loc_{obj}", "in", "jsonl", LOCATION_FIELDS,
            f"where {obj} is in every frame, which the video leaves out: SEAL 0 (FOUND, X, Y), then SEAL 1 (ends the frame)")
          for obj in p.locations),
        *(s(f"input_p{n}", "in", "jsonl", {"seq": INT, "frame": INT, "ts_us": INT, "action": INT, "source": STR, "ref_frame": INT},
            f"the action that paddle {n} applied, on every change and every 100 ms (for reference; Pong needs no engine to read it)")
          for n in (1, 2)),
        s("features", "out", "jsonl", feature_fields(p.score),
          "per frame: where the ball and the paddles are (centers in pixels), and with score read the score digits"),
        s("events", "out", "jsonl", {"frame": INT, "kind": INT, "player": INT, "x": FLOAT, "y": FLOAT},
          "goals (kind 1, player scored), paddle hits (2) and wall bounces (3), with where the ball was"),
        s("stats", "out", "jsonl",
          {"window_start": INT, "window_end": INT, "hits1": INT, "hits2": INT, "goals1": INT, "goals2": INT, "speed_sum": FLOAT, "speed_n": INT,
           "speed_max": FLOAT},
          "per 10 s of frames (tumbling): paddle hits and goals per player, the ball's speeds in px/s"),
    ]
    if p.score != "off":
        out.append(s("score", "out", "jsonl", {"frame": INT, "score1": INT, "score2": INT},
                     "the score: read from the frame's digits whenever they change (score read), or counted from goals, every 10 frames (score count)"))
    out.append(s("reaction", "out", "jsonl", {"player": INT, "turn_frame": INT, "frame": INT, "frames": INT},
                 "reaction times (pong.evaluation.Reactions): frames from the ball turning toward a player to their paddle's start"))
    if p.role in ("referee", "both"):
        out.append(s("cmd_award", "out", "jsonl", {"ref_frame": INT, "player": INT},
                     "award_point for the player who scored, per goal; the game waits for it (external referee)"))
    if p.role in ("player", "both"):
        out.append(s("cmd_p2", "out", "jsonl", {"ref_frame": INT, "action": INT},
                     "the right paddle's action (-1 up, 0 stay, 1 down) per frame: the engine plays it"))
    return {x.name: x for x in out}
