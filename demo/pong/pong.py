# /// script
# requires-python = ">=3.11"
# dependencies = ["numpy", "av", "pygame-ce", "nebulastream==0.1.0.dev1"]
#
# [[tool.uv.index]]
# name = "testpypi"
# url = "https://test.pypi.org/simple/"
# explicit = true
#
# [tool.uv.sources]
# nebulastream = { index = "testpypi" }
# ///

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Pong as a video source for NebulaStream, with NebulaStream closing the loop.

`uv run pong.py` starts the game, NebulaStream (a Docker container driven through the `nebulastream` SDK) and a window
that shows the game next to a NES panel. The game renders every frame into a BGR array, encodes it (MJPEG) and serves it
as a NUT stream over TCP. NebulaStream reads the stream with its Video source, finds the ball and the paddles with image
functions, derives events with ASOF self-joins, and sends results and commands back over TCP: features, events, stats,
a score, `award_point` decisions (NES as the referee) and paddle actions (NES as player 2).

The script holds only the game and the glue. Everything on the NES side is general NES functionality; Pong exists there
only in the SQL that this script sends (see `NesQueries`).

Subcommands:
    demo    (default) game + NES + viewer         uv run pong.py demo --nes both --nes-score count
    play    game only, keyboard                   uv run pong.py play
    record  write a run directory (no NES)        uv run pong.py record --out runs/x --clock fast --duration 300
    replay  NES reads a recording, then eval      uv run pong.py replay runs/x
    eval    truth vs. NES metrics of a run        uv run pong.py eval runs/x
    golden  golden frames for the NES CV tests    uv run pong.py golden --out testdata

Keys (window): W/S and Up/Down move P1/P2 (in `auto` mode a key takes over from the AI; release it and the AI resumes),
1/2 award a point to P1/P2, 9/0 revoke a point, R reset the ball (no goal), P or Space pause/resume, F1/F2 cycle the
P1/P2 mode (ai, external, auto), E toggle the referee (internal/external), N toggle the NES panel, Esc/Q quit.

Sections, in this order: config, model, sim, predict, controllers, referee, commands, render, video, net, nes, viewer,
eval, record/replay, main.
"""

from __future__ import annotations

import argparse
import collections
import contextlib
import copy
import enum
import fractions
import hashlib
import json
import math
import os
import queue
import random
import shlex
import socket
import struct
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Collection, Iterable, Iterator, Sequence

import numpy as np

# ======================================================================================================================
# config
# ======================================================================================================================

DEFAULT_IMAGE = "nebulastream/pong:0.1.0"
"""The published NES image (linux/arm64 and linux/amd64): the worker and nes-cli in the SDK layout (docker/pong). A
locally built image is selected with --image or NES_IMAGE, e.g. nebulastream/pong:dev."""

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

NES_STREAMS = ("features", "events", "stats", "score", "reaction", "cmd_award", "cmd_p2")
"""What NES sends the script, one TCP sink each."""

LOCATION_OBJECTS = ("ball", "p1", "p2")
"""The objects that --nes-locations can take out of the video for NES; p1 is the left paddle, p2 the right one."""

NES_ROLES = ("off", "monitor", "referee", "player", "both")
SCORE_MODES = ("off", "read", "count")
MODES = ("ai", "external", "auto")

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


@dataclass
class Config:
    """Every option is a command-line flag (no config file, so that the script stays one file)."""

    geo: Geometry = field(default_factory=Geometry)
    fps: int = 30
    codec: str = "mjpeg"
    jpeg_quality: int = 85
    port_base: int = 27000  # not 7000: the macOS AirPlay receiver listens there
    bind: str = "0.0.0.0"
    seed: int = 42
    nes: str = "off"
    nes_score: str = "off"
    nes_locations: tuple[str, ...] = ()  # in LOCATION_OBJECTS order: left out of NES's video, sent as location streams
    image: str = DEFAULT_IMAGE
    p1: str = "auto"
    p2: str = "auto"
    referee: str = "internal"
    viewer: bool = True
    nes_panel: bool = True
    net: bool = False
    record: Path | None = None
    duration: float | None = None
    clock: str = "real"
    reaction_ms: int = 100
    aim_error_px: float = 45.0
    deadzone_px: float = 6.0
    external_stale_ms: int = 1000
    takeover_ms: int = 500
    video_queue: int = 60
    wait_nes: bool = True
    nes_host: str = "host.docker.internal"
    nes_workdir: Path | None = None
    commands: list[str] = field(default_factory=list)
    quiet: bool = False

    def port(self, stream: str) -> int:
        return self.port_base + PORT_OFFSETS[stream]

    @property
    def dt(self) -> float:
        return 1.0 / self.fps


def log(*parts: object) -> None:
    print("[pong]", *parts, file=sys.stderr, flush=True)


def clamp(v: float, lo: float, hi: float) -> float:
    return lo if v < lo else hi if v > hi else v


def sign(v: float) -> int:
    return (v > 0) - (v < 0)


# ======================================================================================================================
# model
# ======================================================================================================================


class Phase(str, enum.Enum):
    SERVING = "SERVING"
    PLAYING = "PLAYING"
    AWAITING_REFEREE = "AWAITING_REFEREE"
    PAUSED = "PAUSED"


@dataclass
class Ball:
    x: float
    y: float
    vx: float = 0.0
    vy: float = 0.0
    visible: bool = True


@dataclass
class Paddle:
    y: float
    action: int = 0
    mode: str = "ai"
    source: str = "ai"
    input_seq: int = -1


@dataclass
class GameState:
    frame: int
    t: float
    """Simulation time in seconds: ticks * dt."""
    phase: Phase
    prev_phase: Phase | None
    ball: Ball
    p1: Paddle
    p2: Paddle
    score1: int = 0
    score2: int = 0
    rally_hits: int = 0
    serve_at: float | None = None
    """Simulation time at which the ball is launched (SERVING)."""
    serve_to: int = 1
    """The player the next serve goes toward."""
    pending_scorer: int | None = None
    """The scorer of the goal that waits for the referee (AWAITING_REFEREE)."""
    last_score_change_frame: int = -1
    referee_mode: str = "internal"
    ticks: int = 0
    """Ticks that were not paused. t is derived from it, so that it does not drift."""

    def paddle(self, player: int) -> Paddle:
        return self.p1 if player == 1 else self.p2

    def copy(self) -> GameState:
        return copy.deepcopy(self)

    @property
    def effective_phase(self) -> Phase:
        """The phase that the game returns to when it is paused."""
        return self.prev_phase if self.phase is Phase.PAUSED and self.prev_phase is not None else self.phase


def initial_state(geo: Geometry, rng: random.Random, p1_mode: str = "ai", p2_mode: str = "ai", referee: str = "internal") -> GameState:
    """At game start the ball is shown centered for start_show_s, then served toward a random player."""
    return GameState(
        frame=0,
        t=0.0,
        phase=Phase.SERVING,
        prev_phase=None,
        ball=Ball(geo.center_x, geo.center_y, visible=True),
        p1=Paddle(geo.center_y, mode=p1_mode),
        p2=Paddle(geo.center_y, mode=p2_mode),
        serve_at=geo.start_show_s,
        serve_to=rng.choice((1, 2)),
        referee_mode=referee,
    )


def truth_record(state: GameState, ts_us: int) -> dict[str, Any]:
    """The per-frame truth record (plan §4.4)."""
    return {
        "frame": state.frame,
        "ts_us": ts_us,
        "phase": state.phase.value,
        "ball_visible": state.ball.visible,
        "ball_x": round(state.ball.x, 3),
        "ball_y": round(state.ball.y, 3),
        "ball_vx": round(state.ball.vx, 3),
        "ball_vy": round(state.ball.vy, 3),
        "p1_y": round(state.p1.y, 3),
        "p2_y": round(state.p2.y, 3),
        "p1_action": state.p1.action,
        "p2_action": state.p2.action,
        "p1_mode": state.p1.mode,
        "p2_mode": state.p2.mode,
        "p1_source": state.p1.source,
        "p2_source": state.p2.source,
        "p1_input_seq": state.p1.input_seq,
        "p2_input_seq": state.p2.input_seq,
        "score1": state.score1,
        "score2": state.score2,
        "rally_hits": state.rally_hits,
        "referee_mode": state.referee_mode,
    }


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


def event(kind: str, **fields: Any) -> dict[str, Any]:
    """A truth event (plan §4.5). The game stamps `frame` and `ts_us` when it emits it."""
    return {"kind": kind, **fields}


# ======================================================================================================================
# sim
# ======================================================================================================================


def _set_phase(s: GameState, phase: Phase, events: list[dict[str, Any]]) -> None:
    if s.phase is Phase.PAUSED and phase is not Phase.PAUSED:
        # Paused: the change takes effect when the game resumes.
        s.prev_phase = phase
        return
    if s.phase is not phase:
        events.append(event("phase_changed", phase=phase.value, prev_phase=s.phase.value))
        s.phase = phase


def step(state: GameState, actions: Sequence[int], rng: random.Random, geo: Geometry, dt: float) -> tuple[GameState, list[dict[str, Any]]]:
    """Advances the simulation by one tick. A pure function of its arguments (no wall clock); returns a new state.

    The sim never changes the score: a goal is a `goal_candidate` event that the referee resolves.
    """
    if state.phase is Phase.PAUSED:
        return state, []
    s = state.copy()
    events: list[dict[str, Any]] = []
    for player, action in ((1, actions[0]), (2, actions[1])):
        pad = s.paddle(player)
        pad.action = int(action)
        pad.y = clamp(pad.y + action * geo.paddle_speed * dt, geo.paddle_y_min, geo.paddle_y_max)
    s.ticks += 1
    s.t = s.ticks * dt

    if s.phase is Phase.SERVING and s.serve_at is not None:
        if s.t >= s.serve_at - geo.serve_show_s - 1e-9 and not s.ball.visible:
            s.ball = Ball(geo.center_x, geo.center_y, visible=True)
        if s.t >= s.serve_at - 1e-9:
            angle = math.radians(rng.uniform(-geo.serve_deg, geo.serve_deg))
            direction = -1.0 if s.serve_to == 1 else 1.0
            s.ball = Ball(geo.center_x, geo.center_y, direction * geo.ball_speed * math.cos(angle), geo.ball_speed * math.sin(angle), True)
            s.serve_at = None
            s.rally_hits = 0
            events.append(event("serve", toward=s.serve_to, ball_vx=round(s.ball.vx, 3), ball_vy=round(s.ball.vy, 3)))
            _set_phase(s, Phase.PLAYING, events)
    elif s.phase is Phase.PLAYING:
        events.extend(_move_ball(s, geo, dt))
    return s, events


def _reflect_walls(y: float, vy: float, geo: Geometry, events: list[dict[str, Any]], x: float) -> tuple[float, float]:
    if y < geo.ball_y_min:
        events.append(event("wall_bounce", wall="top", ball_x=round(x, 3)))
        return 2 * geo.ball_y_min - y, -vy
    if y > geo.ball_y_max:
        events.append(event("wall_bounce", wall="bottom", ball_x=round(x, 3)))
        return 2 * geo.ball_y_max - y, -vy
    return y, vy


def _move_ball(s: GameState, geo: Geometry, dt: float) -> list[dict[str, Any]]:
    """Moves the ball with swept collision: a paddle hit is decided where the ball crosses the face plane during the
    step, so that a fast ball can not tunnel through a paddle."""
    events: list[dict[str, Any]] = []
    b = s.ball
    x0, y0 = b.x, b.y
    x1 = x0 + b.vx * dt
    y1, vy = _reflect_walls(y0 + b.vy * dt, b.vy, geo, events, x0 + b.vx * dt)
    vx = b.vx
    for player in (1, 2):
        plane = geo.ball_face_x(player)
        approaching = vx < 0 if player == 1 else vx > 0
        crossed = (x0 >= plane > x1) if player == 1 else (x0 <= plane < x1)
        if not (approaching and crossed):
            continue
        tau = (x0 - plane) / (x0 - x1)
        y_at = y0 + tau * (y1 - y0)
        pad = s.paddle(player)
        reach = geo.paddle_h / 2 + geo.ball / 2
        if abs(y_at - pad.y) > reach:
            continue
        offset = clamp((y_at - pad.y) / reach, -1.0, 1.0)
        speed = min(math.hypot(vx, vy) * geo.speedup, geo.ball_speed_max)
        angle = math.radians(offset * geo.bounce_deg)
        vx = speed * math.cos(angle) * (1.0 if player == 1 else -1.0)
        vy = speed * math.sin(angle)
        rest = (1.0 - tau) * dt
        x1 = plane + vx * rest
        y1, vy = _reflect_walls(y_at + vy * rest, vy, geo, events, x1)
        s.rally_hits += 1
        events.append(event("paddle_hit", player=player, offset=round(offset, 4), speed=round(speed, 3)))
        break
    b.x, b.y, b.vx, b.vy = x1, y1, vx, vy
    r = geo.ball / 2
    if b.x + r < geo.field_x0 or b.x - r > geo.field_x1:
        b.visible = False
        events.append(event("goal_candidate", scorer=2 if b.x < geo.center_x else 1))
    return events


# ======================================================================================================================
# predict
# ======================================================================================================================


def predict_intercept(x: float, y: float, vx: float, vy: float, x_target: float, y_min: float, y_max: float) -> float | None:
    """The ball center's y when it reaches x_target, with wall reflections unfolded; None if it moves away.

    y_min/y_max is the allowed range of the ball center (field edges +- half the ball). NES computes the same in SQL
    with the general REFLECT function (Q6).
    """
    if vx == 0 or (x_target - x) / vx < 0:
        return None
    t = (x_target - x) / vx
    h = y_max - y_min
    m = (y - y_min + vy * t) % (2 * h)
    return y_min + (m if m <= h else 2 * h - m)


# ======================================================================================================================
# controllers
# ======================================================================================================================


@dataclass(frozen=True)
class InputSnapshot:
    action: int
    seq: int
    recv_ts_us: int | None
    source: str
    ref_frame: int


class LatestInput:
    """The latest external input for one player. The keyboard, a bot or the NES command server writes it; the game
    loop reads it. Thread-safe."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._snap = InputSnapshot(0, -1, None, "none", -1)

    def set(self, action: int, seq: int, source: str, recv_ts_us: int, ref_frame: int = -1) -> bool:
        """Stores an input. An input with an older seq from the same source is stale and ignored."""
        with self._lock:
            if source == self._snap.source and seq < self._snap.seq:
                return False
            self._snap = InputSnapshot(int(clamp(int(action), -1, 1)), int(seq), recv_ts_us, source, int(ref_frame))
            return True

    def touch(self, recv_ts_us: int) -> None:
        """Marks the current input as fresh (a key that is still held down)."""
        with self._lock:
            s = self._snap
            self._snap = InputSnapshot(s.action, s.seq, recv_ts_us, s.source, s.ref_frame)

    def snapshot(self) -> InputSnapshot:
        with self._lock:
            return self._snap


@dataclass(frozen=True)
class BallSnapshot:
    x: float
    y: float
    vx: float
    vy: float
    visible: bool
    playing: bool


class AiController:
    """A beatable AI: it sees the ball reaction_ms late, aims with a random error and ignores small differences.

    The target is the predicted intercept (plus the aim error) while the ball approaches, and the field center
    otherwise (return_to_center). The aim error is uniform in +-aim_error_px, resampled on every paddle hit and serve.
    It is what makes goals happen: the paddle reaches every ball, so only an aim beyond the paddle's reach
    (paddle_h/2 + ball/2 = 40 px) misses. With 45 px, AI vs. AI scores about every 20 s (29 goals in 10 min); with
    40 px every 50 s; with 35 px or less a rally practically never ends.
    """

    def __init__(self, player: int, geo: Geometry, fps: int, rng: random.Random, *, reaction_ms: int = 100, aim_error_px: float = 45.0,
                 deadzone_px: float = 6.0, return_to_center: bool = True):
        self.player = player
        self.geo = geo
        self.rng = rng
        self.delay = max(0, round(reaction_ms / 1000 * fps))
        self.history: collections.deque[BallSnapshot] = collections.deque(maxlen=self.delay + 1)
        self.aim_error_px = aim_error_px
        self.deadzone_px = deadzone_px
        self.return_to_center = return_to_center
        self.aim = rng.uniform(-aim_error_px, aim_error_px)

    def observe(self, state: GameState, events: Iterable[dict[str, Any]]) -> None:
        """Called once per tick with the state after the tick."""
        b = state.ball
        self.history.append(BallSnapshot(b.x, b.y, b.vx, b.vy, b.visible, state.effective_phase is Phase.PLAYING))
        for ev in events:
            if ev["kind"] in ("paddle_hit", "serve"):
                self.aim = self.rng.uniform(-self.aim_error_px, self.aim_error_px)

    def target(self) -> float | None:
        if not self.history:
            return self.geo.center_y if self.return_to_center else None
        seen = self.history[0]
        face = self.geo.ball_face_x(self.player)
        approaching = seen.playing and seen.visible and (seen.vx < 0 if self.player == 1 else seen.vx > 0)
        if approaching:
            y = predict_intercept(seen.x, seen.y, seen.vx, seen.vy, face, self.geo.ball_y_min, self.geo.ball_y_max)
            if y is not None:
                return y + self.aim
        return self.geo.center_y if self.return_to_center else None

    def decide(self, state: GameState) -> int:
        target = self.target()
        if target is None:
            return 0
        diff = target - state.paddle(self.player).y
        return 0 if abs(diff) < self.deadzone_px else sign(diff)


class PlayerControl:
    """Chooses the action of one paddle according to its mode.

    ai        the AI decides.
    external  the latest external input decides; 0 if there has been none for external_stale_ms, so that a crashed
              controller does not leave the paddle running.
    auto      an external input younger than takeover_ms decides, the AI otherwise: press a key to take over, release
              it and the AI resumes.
    """

    def __init__(self, player: int, ai: AiController, latest: LatestInput, *, external_stale_ms: int = 1000, takeover_ms: int = 500):
        self.player = player
        self.ai = ai
        self.latest = latest
        self.stale_us = external_stale_ms * 1000
        self.takeover_us = takeover_ms * 1000
        self.last_seq = -1

    def decide(self, state: GameState, now_us: int) -> tuple[int, str, int, InputSnapshot]:
        """Returns (action, effective source `ai`|`external`, seq of the last external input applied, the input)."""
        mode = state.paddle(self.player).mode
        inp = self.latest.snapshot()
        age = None if inp.recv_ts_us is None else now_us - inp.recv_ts_us
        if mode == "ai" or (mode == "auto" and (age is None or age >= self.takeover_us)):
            return self.ai.decide(state), "ai", self.last_seq, inp
        fresh = age is not None and age <= self.stale_us
        if fresh:
            self.last_seq = max(self.last_seq, inp.seq)
        return (inp.action if fresh else 0), "external", self.last_seq, inp


class Bot:
    """A scripted input publisher (`--p1 bot:<kind>`): its inputs go through LatestInput like the keyboard's.

    random   a random action, changed every 0.5 s
    sine     follows a sine wave across the field (period 4 s)
    tracker  follows the truth with predict_intercept, without delay
    """

    KINDS = ("random", "sine", "tracker")

    def __init__(self, kind: str, player: int, geo: Geometry, fps: int, rng: random.Random):
        if kind not in self.KINDS:
            raise ValueError(f"unknown bot '{kind}', expected one of {self.KINDS}")
        self.kind, self.player, self.geo, self.fps, self.rng = kind, player, geo, fps, rng
        self.seq = 0
        self.action = 0
        self.ticks = 0

    def tick(self, state: GameState, latest: LatestInput, now_us: int) -> None:
        y = state.paddle(self.player).y
        if self.kind == "random":
            action = self.action if self.ticks % max(1, self.fps // 2) else self.rng.choice((-1, 0, 1))
        elif self.kind == "sine":
            amplitude = (self.geo.paddle_y_max - self.geo.paddle_y_min) / 2
            target = self.geo.center_y + amplitude * math.sin(2 * math.pi * self.ticks / (4 * self.fps))
            action = 0 if abs(target - y) < 6 else sign(target - y)
        else:
            b = state.ball
            target = self.geo.center_y
            if state.phase is Phase.PLAYING and b.visible:
                hit = predict_intercept(b.x, b.y, b.vx, b.vy, self.geo.ball_face_x(self.player), self.geo.ball_y_min, self.geo.ball_y_max)
                target = hit if hit is not None else target
            action = 0 if abs(target - y) < 6 else sign(target - y)
        self.ticks += 1
        if action != self.action or self.seq == 0:
            self.seq += 1
            self.action = action
            latest.set(action, self.seq, "bot", now_us)
        else:
            latest.touch(now_us)


# ======================================================================================================================
# referee
# ======================================================================================================================


def schedule_serve(s: GameState, toward: int, geo: Geometry, events: list[dict[str, Any]]) -> None:
    """Ends the rally: the ball is hidden for serve_hidden_s, shown centered for serve_show_s, then launched toward
    `toward`. The hidden gap makes the ball visibly leave the field in every referee mode (the NES goal rule needs it)."""
    s.ball = Ball(geo.center_x, geo.center_y, visible=False)
    s.serve_at = s.t + geo.serve_hidden_s + geo.serve_show_s
    s.serve_to = toward
    s.pending_scorer = None
    _set_phase(s, Phase.SERVING, events)


def apply_point(s: GameState, player: int, reason: str, geo: Geometry, events: list[dict[str, Any]]) -> None:
    if player == 1:
        s.score1 += 1
    else:
        s.score2 += 1
    s.last_score_change_frame = s.frame
    events.append(event("score_changed", score1=s.score1, score2=s.score2, scorer=player, reason=reason))
    schedule_serve(s, 3 - player, geo, events)


def referee_process(s: GameState, sim_events: Sequence[dict[str, Any]], geo: Geometry) -> list[dict[str, Any]]:
    """Resolves goal candidates (mutates `s`, which is the copy that `step` returned).

    internal  the point is applied at once.
    external  the game waits in AWAITING_REFEREE until an award_point or reset_ball command decides, as long as it takes.
    """
    events: list[dict[str, Any]] = []
    for ev in sim_events:
        if ev["kind"] != "goal_candidate":
            continue
        if s.referee_mode == "internal":
            apply_point(s, ev["scorer"], "internal", geo, events)
        else:
            s.pending_scorer = ev["scorer"]
            s.ball.visible = False
            _set_phase(s, Phase.AWAITING_REFEREE, events)
    return events


# ======================================================================================================================
# commands
# ======================================================================================================================

COMMAND_FIELDS: dict[str, tuple[str, ...]] = {
    "award_point": ("player",),
    "revoke_point": ("player",),
    "set_score": ("score1", "score2"),
    "reset_ball": (),
    "pause": (),
    "resume": (),
    "set_mode": ("player", "mode"),
    "set_referee": ("mode",),
}


def parse_command_text(text: str) -> dict[str, Any]:
    """Parses `name key=value ...` or a JSON object into a command; `@FRAME name ...` schedules it (key `at_frame`)."""
    text = text.strip()
    if text.startswith("{"):
        return {str(k).lower(): v for k, v in json.loads(text).items()}
    parts = shlex.split(text)
    cmd: dict[str, Any] = {}
    if parts and parts[0].startswith("@"):
        cmd["at_frame"] = int(parts.pop(0)[1:])
    if not parts:
        raise ValueError(f"empty command: {text!r}")
    cmd["cmd"] = parts[0]
    for kv in parts[1:]:
        key, _, value = kv.partition("=")
        cmd[key] = int(value) if value.lstrip("-").isdigit() else value
    return cmd


def apply_command(s: GameState, cmd: dict[str, Any], geo: Geometry, rng: random.Random) -> list[dict[str, Any]]:
    """Applies one command at the start of a tick (mutates `s`). Every command ends in command_applied or
    command_rejected; `applied_frame` is the frame produced in this tick."""
    events: list[dict[str, Any]] = []
    name = str(cmd.get("cmd", ""))
    cmd_id = str(cmd.get("cmd_id", ""))
    ref_frame = int(cmd.get("ref_frame", -1))

    def reject(reason: str) -> list[dict[str, Any]]:
        return [event("command_rejected", cmd=name, cmd_id=cmd_id, reason=reason)]

    if name not in COMMAND_FIELDS:
        return reject("unknown")
    try:
        args = {k: cmd[k] for k in COMMAND_FIELDS[name]}
    except KeyError as missing:
        return reject(f"invalid: missing {missing.args[0]}")
    player = args.get("player")
    if player is not None and int(player) not in (1, 2):
        return reject("invalid: player")

    if name == "award_point":
        if 0 <= ref_frame < s.last_score_change_frame:
            return reject("stale")
        apply_point(s, int(player), "external", geo, events)
    elif name == "revoke_point":
        if int(player) == 1:
            s.score1 = max(0, s.score1 - 1)
        else:
            s.score2 = max(0, s.score2 - 1)
        s.last_score_change_frame = s.frame
        events.append(event("score_changed", score1=s.score1, score2=s.score2, scorer=0, reason="revoke"))
    elif name == "set_score":
        s.score1, s.score2 = max(0, int(args["score1"])), max(0, int(args["score2"]))
        s.last_score_change_frame = s.frame
        events.append(event("score_changed", score1=s.score1, score2=s.score2, scorer=0, reason="set_score"))
    elif name == "reset_ball":
        toward = int(cmd.get("serve_to", 0))
        schedule_serve(s, toward if toward in (1, 2) else rng.choice((1, 2)), geo, events)
    elif name == "pause":
        if s.phase is not Phase.PAUSED:
            s.prev_phase = s.phase
            events.append(event("phase_changed", phase=Phase.PAUSED.value, prev_phase=s.phase.value))
            s.phase = Phase.PAUSED
    elif name == "resume":
        if s.phase is Phase.PAUSED:
            restored = s.prev_phase or Phase.SERVING
            events.append(event("phase_changed", phase=restored.value, prev_phase=Phase.PAUSED.value))
            s.phase, s.prev_phase = restored, None
    elif name == "set_mode":
        mode = str(args["mode"])
        if mode not in MODES:
            return reject("invalid: mode")
        s.paddle(int(player)).mode = mode
        events.append(event("mode_changed", player=int(player), mode=mode))
    elif name == "set_referee":
        mode = str(args["mode"])
        if mode not in ("internal", "external"):
            return reject("invalid: mode")
        s.referee_mode = mode
        if mode == "internal" and s.effective_phase is Phase.AWAITING_REFEREE and s.pending_scorer:
            apply_point(s, s.pending_scorer, "internal", geo, events)
    events.append(event("command_applied", cmd=name, cmd_id=cmd_id, ref_frame=ref_frame, applied_frame=s.frame))
    return events


# ======================================================================================================================
# render
# ======================================================================================================================

SEVEN_SEGMENT = {
    0: "abcdef", 1: "bc", 2: "abdeg", 3: "abcdg", 4: "bcfg", 5: "acdfg", 6: "acdefg", 7: "abc", 8: "abcdefg", 9: "abcdfg",
}


def segment_rects(w: int, h: int, t: int) -> dict[str, tuple[int, int, int, int]]:
    """The 7 segments of a w x h digit with thickness t, as (x0, y0, x1, y1) relative to the digit."""
    mid0, mid1 = (h - t) // 2, (h + t) // 2
    return {
        "a": (0, 0, w, t),
        "b": (w - t, 0, w, mid1),
        "c": (w - t, mid0, w, h),
        "d": (0, h - t, w, h),
        "e": (0, mid0, t, h),
        "f": (0, 0, t, mid1),
        "g": (0, mid0, w, mid1),
    }


def read_seven_segment(img: np.ndarray, rect: tuple[int, int, int, int], digits: int, threshold: float) -> int:
    """Reference reader for the score band (the same algorithm as the NES function IMAGE_READ_7SEG): segment thickness
    = height / 7, digits are one thickness apart, each segment is sampled at its center. -1 if a cell is no digit."""
    x0, y0, x1, y1 = rect
    h = y1 - y0
    t = h / 7
    w = ((x1 - x0) - (digits - 1) * t) / digits
    lum = img[..., 0] * 0.114 + img[..., 1] * 0.587 + img[..., 2] * 0.299 if img.ndim == 3 else img.astype(float)
    centers = {
        "a": (w / 2, t / 2), "d": (w / 2, h - t / 2), "g": (w / 2, h / 2),
        "b": (w - t / 2, h / 4 + t / 4), "c": (w - t / 2, 3 * h / 4 - t / 4),
        "f": (t / 2, h / 4 + t / 4), "e": (t / 2, 3 * h / 4 - t / 4),
    }
    value = 0
    lookup = {frozenset(v): k for k, v in SEVEN_SEGMENT.items()}
    for i in range(digits):
        cx0 = x0 + i * (w + t)
        lit = set()
        for seg, (sx, sy) in centers.items():
            px, py = cx0 + sx, y0 + sy
            r = max(1, int(t / 4))
            patch = lum[int(py) - r + 1:int(py) + r, int(px) - r + 1:int(px) + r]
            if patch.size and patch.mean() >= threshold:
                lit.add(seg)
        d = lookup.get(frozenset(lit))
        if d is None:
            return -1
        value = value * 10 + d
    return value


class Renderer:
    """Draws a frame into a preallocated (H, W, 3) uint8 BGR array with numpy slicing. No OpenCV."""

    def __init__(self, geo: Geometry, net: bool = False):
        self.geo = geo
        self.base = np.zeros((geo.height, geo.width, 3), np.uint8)
        self.base[: geo.band_h] = BAND_COLOR
        if net:
            x = geo.width // 2 - 1
            for y in range(geo.band_h, geo.height, 20):
                self.base[y:y + 10, x:x + 2] = NET_COLOR
        self.img = np.empty_like(self.base)
        self.segments = segment_rects(DIGIT_W, DIGIT_H, DIGIT_T)

    def _rect(self, cx: float, cy: float, w: int, h: int, color: tuple[int, int, int]) -> None:
        x0, y0 = int(round(cx - w / 2)), int(round(cy - h / 2))
        x0c, y0c = max(0, x0), max(0, y0)
        x1c, y1c = min(self.geo.width, x0 + w), min(self.geo.height, y0 + h)
        if x1c > x0c and y1c > y0c:
            self.img[y0c:y1c, x0c:x1c] = color

    def _digits(self, value: int, rect: tuple[int, int, int, int]) -> None:
        x0, y0, _, _ = rect
        text = f"{clamp(value, 0, 99):02d}"
        for i, ch in enumerate(text):
            dx = x0 + i * (DIGIT_W + DIGIT_T)
            for seg in SEVEN_SEGMENT[int(ch)]:
                sx0, sy0, sx1, sy1 = self.segments[seg]
                self.img[y0 + sy0:y0 + sy1, dx + sx0:dx + sx1] = DIGIT_COLOR

    def render(self, state: GameState, score: tuple[int, int] | None = None, hidden: Collection[str] = ()) -> np.ndarray:
        """Returns the internal buffer; it is overwritten by the next call (copy it to keep it). The objects in `hidden`
        (LOCATION_OBJECTS) are left out, so the frame shows the field behind them."""
        g = self.geo
        np.copyto(self.img, self.base)
        s1, s2 = score if score is not None else (state.score1, state.score2)
        self._digits(int(s1), g.score_rect(1))
        self._digits(int(s2), g.score_rect(2))
        if "p1" not in hidden:
            self._rect(g.paddle_x(1), state.p1.y, g.paddle_w, g.paddle_h, P1_COLOR)
        if "p2" not in hidden:
            self._rect(g.paddle_x(2), state.p2.y, g.paddle_w, g.paddle_h, P2_COLOR)
        if state.ball.visible and "ball" not in hidden:
            # The ball never covers the score band: it is clipped to the field like everything else that moves.
            self._rect(state.ball.x, state.ball.y, g.ball, g.ball, BALL_COLOR)
        return self.img


# ======================================================================================================================
# video
# ======================================================================================================================

PNGV_HEADER = struct.Struct("<4sBBBBQq")
PNGV_CODECS = {"mjpeg": 1, "libx264": 2}


@dataclass
class EncodedFrame:
    frame: int
    ts_us: int
    keyframe: bool
    payload: bytes


def mjpeg_qscale(quality: int) -> int:
    """Maps a JPEG quality (1-100, as in libjpeg) to ffmpeg's MJPEG quantizer scale (2-31), approximately."""
    return int(clamp(round((100 - quality) / 3), 2, 31))


class VideoEncoder:
    """Encodes BGR frames with PyAV. pts = frame id, time base 1/fps, exactly one packet per frame.

    mjpeg    every frame is a keyframe, so a stream can start at any frame; yuvj444p avoids chroma smearing.
    libx264  zerolatency, no B-frames, a keyframe every second, SPS/PPS repeated before every IDR.
    """

    def __init__(self, codec: str, width: int, height: int, fps: int, quality: int = 85):
        import av

        self.codec = codec
        self.fps = fps
        self.time_base = fractions.Fraction(1, fps)
        ctx = av.CodecContext.create(codec, "w")
        ctx.width, ctx.height, ctx.time_base = width, height, self.time_base
        if codec == "mjpeg":
            ctx.pix_fmt = "yuvj444p"
            ctx.qmin = ctx.qmax = mjpeg_qscale(quality)
        elif codec == "libx264":
            ctx.pix_fmt = "yuv420p"
            ctx.gop_size = fps
            ctx.max_b_frames = 0
            ctx.options = {"preset": "veryfast", "tune": "zerolatency", "x264-params": "repeat-headers=1"}
        else:
            raise ValueError(f"unsupported codec {codec}")
        ctx.open()
        self.ctx = ctx
        self.pix_fmt = ctx.pix_fmt

    def encode(self, img: np.ndarray, frame_id: int, ts_us: int) -> list[EncodedFrame]:
        import av

        vf = av.VideoFrame.from_ndarray(img, format="bgr24").reformat(format=self.pix_fmt)
        vf.pts = frame_id
        vf.time_base = self.time_base
        out = []
        for pkt in self.ctx.encode(vf):
            out.append(EncodedFrame(int(pkt.pts) if pkt.pts is not None else frame_id, ts_us, bool(pkt.is_keyframe), bytes(pkt)))
        if len(out) != 1:
            raise RuntimeError(f"{self.codec} produced {len(out)} packets for frame {frame_id}; expected exactly one")
        return out


def add_nut_video_stream(
    container: Any, codec_name: str, width: int, height: int, pix_fmt: str, time_base: fractions.Fraction
) -> Any:
    """Adds the video stream (codec_name "mjpeg" or "h264") of already encoded frames to a NUT container."""
    stream = container.add_stream(codec_name)
    stream.width, stream.height, stream.pix_fmt = width, height, pix_fmt
    stream.time_base = time_base
    # PyAV opens an encoder for the stream, and the NUT header takes its decode delay from that encoder.
    # With libx264's default B-frames, the header would declare a delay of 2 frames, although no frame is reordered.
    # The H.264 decoder in NES then holds back 2 frames (2 frames more latency, live),
    # and a re-muxer that takes the DTS from the demuxer shifts every PTS (replay).
    stream.codec_context.max_b_frames = 0
    return stream


class NutWriter:
    """Muxes encoded frames into a NUT stream on a file object (a socket or a file). pts = dts = frame id.

    NUT stores the stream with a finer time base than 1/fps (at least 1/48000; 1/61440 at 30 fps), but timestamps
    stay exact: the NES Video source rescales them back to frames with PTS_TIME_BASE "1/<fps>".
    """

    def __init__(self, fileobj: Any, codec: str, width: int, height: int, fps: int, pix_fmt: str):
        import av

        self.fileobj = fileobj
        self.time_base = fractions.Fraction(1, fps)
        self.container = av.open(fileobj, "w", format="nut", options={"flush_packets": "1"})
        stream_codec = "mjpeg" if codec == "mjpeg" else "h264"
        self.stream = add_nut_video_stream(self.container, stream_codec, width, height, pix_fmt, self.time_base)
        self.started = False

    def write(self, ef: EncodedFrame) -> bool:
        """Writes one frame; returns False while waiting for the first keyframe."""
        import av

        if not self.started and not ef.keyframe:
            return False
        self.started = True
        pkt = av.Packet(ef.payload)
        pkt.stream = self.stream
        pkt.time_base = self.time_base
        pkt.pts = pkt.dts = ef.frame
        pkt.is_keyframe = ef.keyframe
        self.container.mux(pkt)
        with contextlib.suppress(Exception):
            self.fileobj.flush()
        return True

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.container.close()
        with contextlib.suppress(Exception):
            self.fileobj.flush()


def pngv_pack(ef: EncodedFrame, codec: str) -> bytes:
    """One PNGV record (plan §4.3b): u32 length of header + payload, then the header and the payload."""
    header = PNGV_HEADER.pack(b"PNGV", 1, PNGV_CODECS[codec], 1 if ef.keyframe else 0, 0, ef.frame, ef.ts_us)
    return struct.pack("<I", len(header) + len(ef.payload)) + header + ef.payload


def pngv_iter(data: bytes | Any) -> Iterator[tuple[int, int, int, bool, bytes]]:
    """Yields (codec, frame, ts_us, keyframe, payload) from PNGV bytes or a binary file object."""
    stream = io_bytes(data)
    while True:
        prefix = stream.read(4)
        if len(prefix) < 4:
            return
        (length,) = struct.unpack("<I", prefix)
        body = stream.read(length)
        if len(body) < length:
            raise ValueError("truncated PNGV record")
        magic, version, codec, flags, _, frame, ts_us = PNGV_HEADER.unpack_from(body)
        if magic != b"PNGV" or version != 1:
            raise ValueError(f"not a PNGV v1 record: {magic!r} v{version}")
        yield codec, frame, ts_us, bool(flags & 1), body[PNGV_HEADER.size:]


def io_bytes(data: bytes | Any) -> Any:
    import io

    return io.BytesIO(data) if isinstance(data, (bytes, bytearray)) else data


def decode_frame(payload: bytes, codec: str = "mjpeg") -> np.ndarray:
    """Decodes one MJPEG frame to BGR (tests and golden frames)."""
    import av

    ctx = av.CodecContext.create("mjpeg" if codec == "mjpeg" else "h264", "r")
    frames = ctx.decode(av.Packet(payload))
    return frames[0].to_ndarray(format="bgr24")


# ======================================================================================================================
# net
# ======================================================================================================================


def now_us() -> int:
    return time.time_ns() // 1000


class DropQueue:
    """A bounded queue that drops its oldest item when full, so that a slow consumer never blocks the game loop."""

    def __init__(self, maxlen: int):
        self.items: collections.deque[Any] = collections.deque()
        self.maxlen = maxlen
        self.dropped = 0
        self.cond = threading.Condition()
        self.closed = False

    def put(self, item: Any) -> None:
        with self.cond:
            if len(self.items) >= self.maxlen:
                self.items.popleft()
                self.dropped += 1
            self.items.append(item)
            self.cond.notify()

    def get(self, timeout: float = 0.2) -> Any:
        with self.cond:
            if not self.items and not self.closed:
                self.cond.wait(timeout)
            return self.items.popleft() if self.items else None

    def close(self) -> None:
        with self.cond:
            self.closed = True
            self.cond.notify_all()


class TcpServer:
    """Listens on one port and keeps one client at a time: a new connection replaces the old one.

    NES's TCP source, TCP sink and Video source are clients, so the script listens and NES connects.
    """

    def __init__(self, name: str, port: int, bind: str = "0.0.0.0"):
        self.name, self.port, self.bind = name, port, bind
        self.sock: socket.socket | None = None
        self.conn: socket.socket | None = None
        self.connections = 0
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.thread: threading.Thread | None = None

    def start(self) -> TcpServer:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.bind, self.port))
        sock.listen(4)
        sock.settimeout(0.2)
        self.sock = sock
        self.port = sock.getsockname()[1]
        self.thread = threading.Thread(target=self._accept_loop, name=f"accept-{self.name}", daemon=True)
        self.thread.start()
        return self

    def _accept_loop(self) -> None:
        assert self.sock is not None
        while not self.stopping.is_set():
            try:
                conn, _ = self.sock.accept()
            except (TimeoutError, socket.timeout):
                continue
            except OSError:
                return
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn.settimeout(None)
            with self.lock:
                old, self.conn = self.conn, conn
                self.connections += 1
            if old is not None:
                self.on_disconnect(old)
                _close_socket(old)
            self.on_connect(conn)

    def on_connect(self, conn: socket.socket) -> None:
        raise NotImplementedError

    def on_disconnect(self, conn: socket.socket) -> None:
        pass

    @property
    def connected(self) -> bool:
        return self.conn is not None

    def close(self) -> None:
        self.stopping.set()
        if self.sock is not None:
            _close_socket(self.sock)
        with self.lock:
            conn, self.conn = self.conn, None
        if conn is not None:
            self.on_disconnect(conn)
            _close_socket(conn)


def _close_socket(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    with contextlib.suppress(OSError):
        sock.close()


class _Writer:
    def __init__(self, conn: socket.socket, maxlen: int):
        self.conn = conn
        self.queue = DropQueue(maxlen)
        self.alive = True


class OutStream(TcpServer):
    """An outgoing stream: a writer thread per connection drains a bounded queue (oldest items are dropped)."""

    def __init__(self, name: str, port: int, bind: str = "0.0.0.0", maxlen: int = 60):
        super().__init__(name, port, bind)
        self.maxlen = maxlen
        self.writer: _Writer | None = None
        self.dropped = 0
        self.sent = 0

    def on_connect(self, conn: socket.socket) -> None:
        w = _Writer(conn, self.maxlen)
        self.writer = w
        threading.Thread(target=self._run, args=(w,), name=f"write-{self.name}", daemon=True).start()

    def on_disconnect(self, conn: socket.socket) -> None:
        w = self.writer
        if w is not None and w.conn is conn:
            w.alive = False
            self.dropped += w.queue.dropped
            w.queue.close()

    def put(self, item: Any) -> None:
        w = self.writer
        if w is not None and w.alive:
            w.queue.put(item)

    def _run(self, w: _Writer) -> None:
        try:
            self.serve(w)
        except OSError:
            pass
        finally:
            w.alive = False
            w.queue.close()
            with self.lock:
                if self.conn is w.conn:
                    self.conn = None
            self.dropped += w.queue.dropped
            w.queue.dropped = 0
            _close_socket(w.conn)

    def serve(self, w: _Writer) -> None:
        while w.alive and not self.stopping.is_set():
            item = w.queue.get()
            if item is None:
                continue
            w.conn.sendall(item)
            self.sent += 1

    @property
    def total_dropped(self) -> int:
        w = self.writer
        return self.dropped + (w.queue.dropped if w is not None else 0)


class VideoOut(OutStream):
    """The video server (base+0): each connection gets its own NUT muxer and starts at the next keyframe."""

    def __init__(self, port: int, bind: str, codec: str, width: int, height: int, fps: int, pix_fmt: str, maxlen: int = 60):
        super().__init__("video", port, bind, maxlen)
        self.codec, self.width, self.height, self.fps, self.pix_fmt = codec, width, height, fps, pix_fmt
        self.first_frame: int | None = None

    def serve(self, w: _Writer) -> None:
        fileobj = w.conn.makefile("wb")
        nut = NutWriter(fileobj, self.codec, self.width, self.height, self.fps, self.pix_fmt)
        try:
            while w.alive and not self.stopping.is_set():
                ef = w.queue.get()
                if ef is None:
                    continue
                if nut.write(ef):
                    self.sent += 1
                    if self.first_frame is None:
                        self.first_frame = ef.frame
        finally:
            nut.close()


class InStream(TcpServer):
    """An incoming stream of JSON lines (NES sinks). Keys are lowercased, because NES uppercases unquoted names.

    Records go to `sink(stream_name, record, recv_ts_us)` from the reader thread.
    """

    def __init__(self, name: str, port: int, sink: Callable[[str, dict[str, Any], int], None], bind: str = "0.0.0.0"):
        super().__init__(name, port, bind)
        self.sink = sink
        self.received = 0
        self.bad_lines = 0

    def on_connect(self, conn: socket.socket) -> None:
        threading.Thread(target=self._read, args=(conn,), name=f"read-{self.name}", daemon=True).start()

    def _read(self, conn: socket.socket) -> None:
        with contextlib.suppress(OSError, ValueError):
            with conn.makefile("rb") as f:
                for line in f:
                    rec = parse_json_line(line)
                    if rec is None:
                        self.bad_lines += line.strip() != b""
                        continue
                    self.received += 1
                    self.sink(self.name, rec, now_us())
        with self.lock:
            if self.conn is conn:
                self.conn = None


def parse_json_line(line: bytes | str) -> dict[str, Any] | None:
    """Parses one JSON line into a flat record with lowercase keys; None for an empty or invalid line."""
    text = line.decode("utf-8", "replace") if isinstance(line, (bytes, bytearray)) else line
    text = text.strip()
    if not text:
        return None
    try:
        rec = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(rec, dict):
        return None
    return {str(k).lower(): v for k, v in rec.items()}


def json_line(rec: dict[str, Any]) -> bytes:
    return (json.dumps(rec, separators=(",", ":")) + "\n").encode()


class InputPublisher:
    """Publishes the action a player's paddle applied (plan §4.6): on every change, plus a heartbeat every 100 ms.

    These streams are copies of what the game applies; the game itself reads its inputs in the process.
    """

    def __init__(self, out: OutStream | None, heartbeat_ms: int = 100):
        self.out = out
        self.heartbeat_us = heartbeat_ms * 1000
        self.seq = 0
        self.last: tuple[int, str] | None = None
        self.last_ts = 0

    def publish(self, frame: int, ts_us: int, action: int, source: str, ref_frame: int) -> dict[str, Any] | None:
        key = (action, source)
        if key == self.last and ts_us - self.last_ts < self.heartbeat_us:
            return None
        self.seq += 1
        self.last, self.last_ts = key, ts_us
        rec = {"seq": self.seq, "frame": frame, "ts_us": ts_us, "action": action, "source": source, "ref_frame": ref_frame}
        if self.out is not None:
            self.out.put(json_line(rec))
        return rec


# ======================================================================================================================
# nes
# ======================================================================================================================


def I1(value: int) -> str:
    """An INT64 literal: bare integer literals get the smallest type that holds them (e.g. UINT8)."""
    return f"INT64({int(value)})"


def F1(value: float) -> str:
    return f"FLOAT64({float(value)})"


class NesQueries:
    """The SQL, sources and sinks that make NES watch, referee and play Pong. Pong-specific knowledge (colors,
    regions, rules) exists only here, as constants in the SQL; everything NES runs is general functionality.

    The frame id is the event time, so a window of "SIZE 300 MS" spans 300 frames.
    """

    VIDEO_OPTIONS = "probesize=32;analyzeduration=0"  # fflags=nobuffer drops the first frame (N1 spike)

    def __init__(self, cfg: Config):
        self.cfg = cfg
        g = cfg.geo
        self.g = g
        self.fps = cfg.fps
        step = g.max_step(cfg.fps)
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

    def location_sources(self, host: str) -> list[dict[str, Any]]:
        """One TCP source per --nes-locations object, reading the script's location stream (location_lines) as JSON
        lines. FLUSH_INTERVAL_MS 0 hands every line on as it arrives; the default holds a partial buffer for 100 ms,
        and Q1b's join would wait for it."""
        return [
            {
                "name": f"loc_{obj}",
                "schema": {"FRAME": "INT64", "SEAL": "INT64", "FOUND": "UINT64", "X": "FLOAT64", "Y": "FLOAT64"},
                "type": "TCP",
                "parser": {"TYPE": "JSON"},
                "config": {"SOCKET_HOST": host, "SOCKET_PORT": self.cfg.port(f"loc_{obj}"), "FLUSH_INTERVAL_MS": 0},
            }
            for obj in self.cfg.nes_locations
        ]

    def sinks(self, host: str) -> list[dict[str, Any]]:
        def tcp(name: str, stream: str, schema: dict[str, str]) -> dict[str, Any]:
            return {
                "name": name,
                "type": "TCP",
                "schema": schema,
                "config": {"SOCKET_HOST": host, "SOCKET_PORT": self.cfg.port(stream)},
                "parser": {"TYPE": "JSON"},
            }

        # Q7 passes the frame through (INT64); Q8 reports the end of its window (UINT64).
        score_cols = {"FRAME": "UINT64" if self.cfg.nes_score == "count" else "INT64", "SCORE1": "INT64", "SCORE2": "INT64"}
        return [
            tcp("features_out", "features", self.feature_schema()),
            tcp("events_out", "events", {"FRAME": "INT64", "KIND": "INT64", "PLAYER": "INT64", "X": "FLOAT64", "Y": "FLOAT64"}),
            tcp("stats_out", "stats", {
                "WINDOW_START": "UINT64", "WINDOW_END": "UINT64", "HITS1": "INT64", "HITS2": "INT64", "GOALS1": "INT64",
                "GOALS2": "INT64", "SPEED_SUM": "FLOAT64", "SPEED_N": "INT64", "SPEED_MAX": "FLOAT64"}),
            tcp("score_out", "score", score_cols),
            tcp("reaction_out", "reaction", {"PLAYER": "INT64", "TURN_FRAME": "INT64", "FRAME": "INT64", "FRAMES": "INT64"}),
            tcp("cmd_award", "cmd_award", {"REF_FRAME": "INT64", "PLAYER": "INT64"}),
            tcp("cmd_p2", "cmd_p2", {"REF_FRAME": "INT64", "ACTION": "INT64"}),
            # NATIVE: the pipe carries the tuple buffers themselves, and its sources read them with the NATIVE format.
            *({"name": f"{name}_pipe", "type": "Pipe", "schema": schema, "config": {"PIPE_NAME": name}, "parser": {"TYPE": "NATIVE"}}
              for name, schema in self.pipe_schemas().items()),
        ]

    def pipe_schemas(self) -> dict[str, dict[str, str]]:
        """The inter-query pipes (the Pipe plugin): each is a Pipe sink `<name>_pipe` that one query writes and a Pipe
        source `<name>` that later queries read. Both sides must declare the same fields, in the same order."""
        score = {"S1": "INT64", "S2": "INT64"} if self.cfg.nes_score == "read" else {}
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
        if self.cfg.nes_score == "read":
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
        return [obj for obj in LOCATION_OBJECTS if obj not in self.cfg.nes_locations]

    def q1a_ingest(self) -> str:
        g = self.g
        params = self.blob_params()
        cols = ["frame", *(self._blob(obj, params[obj]) for obj in self.detected())]
        if self.cfg.nes_score == "read":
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
        if self.cfg.nes_score == "read":
            cols += ["s1", "s2"]
        if not self.cfg.nes_locations:
            return f"SELECT {', '.join(cols)} FROM blobs INTO feat_pipe"
        located = {
            "ball": "found AS ball_found, x AS ball_x, y AS ball_y",
            "p1": "found AS p1_found, y AS p1_y",
            "p2": "found AS p2_found, y AS p2_y",
        }
        joins = "".join(
            f"ASOF JOIN (SELECT frame + seal AS {obj}_t, seal AS {obj}_seal, {located[obj]} FROM loc_{obj}) "
            f"ON seal = {obj}_seal TIME(frame, {obj}_t) "
            for obj in self.cfg.nes_locations
        )
        feat = ", ".join(name.lower() for name in self.feature_schema())
        return f"SELECT {feat} FROM (SELECT {', '.join(cols)}, INT64(0) AS seal FROM blobs) {joins}INTO feat_pipe"

    def q1c_features(self) -> str:
        return "SELECT * FROM feat INTO features_out"

    def q2_history(self) -> str:
        """The current frame with the ball of the three frames before it, and the paddles of the two before it: ASOF picks the right row with the greatest
        time <= the left time, so shifting the right side by +k pairs frame f with frame f-k. The columns are listed so
        that they match the hist pipe's schema."""
        score = self.cfg.nes_score == "read"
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
        dead = self.cfg.deadzone_px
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

    def plan(self, role: str, score: str) -> list[list[tuple[str, str]]]:
        """The queries to start, in stages: every query of a stage must be Running before the next stage starts,
        because a pipe consumer that starts before its producer fails."""
        stages: list[list[tuple[str, str]]] = [
            [("Q1a", self.q1a_ingest())],
            [("Q1b", self.q1b_unpack())],
            [("Q1c", self.q1c_features()), ("Q2", self.q2_history())],
        ]
        last = [("Q2b", self.q2b_events()), ("Q3", self.q3_stats()), ("Q4", self.q4_reaction())]
        if role in ("referee", "both"):
            last.append(("Q5", self.q5_referee()))
        if role in ("player", "both"):
            last.append(("Q6", self.q6_player()))
        if score == "read":
            last.append(("Q7", self.q7_score_read()))
        elif score == "count":
            last.append(("Q8", self.q8_score_count()))
        stages.append(last)
        return stages


def role_settings(role: str, score: str) -> dict[str, Any]:
    """How the game is configured for a NES role (plan §4.9)."""
    return {
        "referee": "external" if role in ("referee", "both") else None,
        "p2_from_nes": role in ("player", "both"),
        "display_nes_score": score == "count" and role in ("referee", "player", "both"),
        "start_nes": role != "off",
    }


class NesDriver:
    """Starts NES in a background thread: the container, then the queries stage by stage (plan §6.4 start order).

    The game keeps producing frames meanwhile; the Video source's open blocks until frames arrive.
    """

    def __init__(self, cfg: Config, video_url: str, *, workdir: Path | None = None, sdk: Any = None):
        self.cfg = cfg
        self.queries = NesQueries(cfg)
        self.video_url = video_url
        self.workdir = workdir
        self.sdk = sdk
        self.nes: Any = None
        self.handles: dict[str, Any] = {}
        self.status = "not started"
        self.error: str | None = None
        self.ready = threading.Event()
        self.failed = threading.Event()
        self.thread = threading.Thread(target=self._run, name="nes-driver", daemon=True)

    def start(self) -> NesDriver:
        self.thread.start()
        return self

    def _sdk(self) -> Any:
        if self.sdk is None:
            import nebulastream

            self.sdk = nebulastream
        return self.sdk

    def _run(self) -> None:
        try:
            self._start()
            self.status = "running"
            self.ready.set()
        except Exception as e:  # noqa: BLE001 — every failure ends up in the panel and the log
            self.error = f"{type(e).__name__}: {e}"
            self.status = "failed"
            self.failed.set()
            log("NES failed:", self.error)

    def _start(self) -> None:
        sdk = self._sdk()
        cfg = self.cfg
        self.status = f"starting container {cfg.image}"
        log(self.status)
        _patch_sdk_host_gateway(sdk)
        self.nes = sdk.NES.embedded(image=cfg.image, workdir=self.workdir)
        src = self.queries.video_source(self.video_url)
        self.nes.source(src["name"], src["schema"], src["type"], parser=src["parser"], config=src["config"])
        for loc in self.queries.location_sources(cfg.nes_host):
            self.nes.source(loc["name"], loc["schema"], loc["type"], parser=loc["parser"], config=loc["config"])
        for pipe in self.queries.pipe_sources():
            self.nes.source(pipe["name"], pipe["schema"], pipe["type"], parser=pipe["parser"], config=pipe["config"])
        for sink in self.queries.sinks(cfg.nes_host):
            add_sink(self.nes, sdk, sink)
        for stage in self.queries.plan(cfg.nes, cfg.nes_score):
            started = []
            for name, sql in stage:
                self.status = f"starting {name}"
                log(self.status)
                q = self.nes.query(sql)
                self.handles[name] = q
                started.append((name, q))
            for name, q in started:
                self.status = f"waiting for {name}"
                wait_running(q, timeout=120)
        log("NES queries running:", ", ".join(f"{n}={q.id}" for n, q in self.handles.items()))

    def query_states(self) -> dict[str, str]:
        out = {}
        for name, q in self.handles.items():
            try:
                out[name] = q.status().state
            except Exception as e:  # noqa: BLE001
                out[name] = f"? {e}"
        return out

    def save_logs(self, path: Path, tail: int = 2000) -> None:
        """The worker container's log (the SDK removes the container on close)."""
        with contextlib.suppress(Exception):
            runtime = self.nes._runtime
            path.write_text(runtime.docker.logs(runtime.container, tail=tail))

    def close(self) -> None:
        if self.nes is not None:
            if self.workdir is not None:
                self.save_logs(self.workdir / "worker.log")
            with contextlib.suppress(Exception):
                self.nes.close()
            self.nes = None


def add_sink(nes: Any, sdk: Any, sink: dict[str, Any]) -> None:
    """Adds a sink with an output format. NES.sink() of SDK 0.1.0.dev1 has no `parser` argument, but its Sink model
    serializes `parser_config`, which current nes-cli requires (the output formatter TYPE)."""
    try:
        nes.sink(sink["name"], sink["type"], sink["schema"], config=sink["config"], parser=sink["parser"])
        return
    except TypeError:
        pass
    s = nes.sink(sink["name"], sink["type"], sink["schema"], config=sink["config"])
    if sink["parser"]:
        target = next(x for x in nes._cluster.sinks if x.name == s.name)
        target.parser_config = {str(k): str(v) for k, v in sink["parser"].items()}


def wait_running(query: Any, timeout: float) -> None:
    """Waits until the query runs on its worker. The query's state says Running as soon as the worker has accepted it
    (its local state is then Started); only the local state Running means that its pipelines are compiled and its
    sources started. A pipe consumer receives data only from when its source started on, so a replay whose video
    starts earlier loses the first frames in the consumers that compile slowest."""
    deadline = time.monotonic() + timeout
    while True:
        status = query.wait(until={"Running"}, timeout=max(deadline - time.monotonic(), 0.0))
        local = [row.get("query_status") for row in status.local]
        if local and all(state == "Running" for state in local):
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"query {query.id} is not yet running on its worker after {timeout}s: {local}")
        time.sleep(0.1)


def _patch_sdk_host_gateway(sdk: Any) -> None:
    """On Linux, `host.docker.internal` does not resolve inside a container unless it is mapped to the host gateway.
    Docker Desktop and Colima resolve it already. (Belongs into NES.embedded(); plan §6.6.)"""
    if not sys.platform.startswith("linux"):
        return
    docker_mod = sys.modules.get("nebulastream._docker")
    if docker_mod is None or getattr(docker_mod.Docker, "_pong_patched", False):
        return
    original = docker_mod.Docker._run

    def _run(self: Any, args: Sequence[str], **kw: Any) -> Any:
        args = list(args)
        if args and args[0] == "run" and "--add-host" not in args:
            args[1:1] = ["--add-host", "host.docker.internal:host-gateway"]
        return original(self, args, **kw)

    docker_mod.Docker._run = _run
    docker_mod.Docker._pong_patched = True


# ======================================================================================================================
# viewer
# ======================================================================================================================


def draw_box(img: np.ndarray, x0: float, y0: float, x1: float, y1: float, color: tuple[int, int, int], thickness: int = 1) -> None:
    """A rectangle outline, clipped to the image."""
    h, w = img.shape[:2]
    xa, ya, xb, yb = int(round(x0)), int(round(y0)), int(round(x1)), int(round(y1))
    for t in range(thickness):
        xa_, ya_, xb_, yb_ = xa - t, ya - t, xb + t, yb + t
        if 0 <= ya_ < h:
            img[ya_, max(0, xa_):min(w, xb_ + 1)] = color
        if 0 <= yb_ < h:
            img[yb_, max(0, xa_):min(w, xb_ + 1)] = color
        if 0 <= xa_ < w:
            img[max(0, ya_):min(h, yb_ + 1), xa_] = color
        if 0 <= xb_ < w:
            img[max(0, ya_):min(h, yb_ + 1), xb_] = color


class NesPanel:
    """What NES found, beside the game (plan §5.13): the frame NES analyzed most recently with only NES's detections
    drawn on it (red boxes; green for the objects that NES gets as location streams, which its frame leaves out), NES's latest events, NES's score next to the truth score, and live metrics. NES output never appears in the game area itself (except NES's score with --nes-score count in an
    interactive role)."""

    def __init__(self, cfg: Config, keep_frames: int = 90):
        self.cfg = cfg
        self.frames: collections.OrderedDict[int, np.ndarray] = collections.OrderedDict()
        self.keep = keep_frames
        self.last_features: dict[str, Any] | None = None
        self.events: collections.deque[str] = collections.deque(maxlen=6)
        self.img = np.zeros((cfg.geo.height, cfg.geo.width, 3), np.uint8)

    def keep_frame(self, frame: int, img: np.ndarray) -> None:
        self.frames[frame] = img.copy()
        while len(self.frames) > self.keep:
            self.frames.popitem(last=False)

    def compose(self, ev: Evaluator, status: str) -> tuple[np.ndarray, list[str]]:
        g = self.cfg.geo
        f = ev.latest_feature_frame
        feat = ev.features.get(f) if f is not None else None
        if feat is not None and f in self.frames:
            np.copyto(self.img, self.frames[f])
            color = {obj: (0, 200, 0) if obj in self.cfg.nes_locations else (0, 0, 255) for obj in LOCATION_OBJECTS}
            if feat.get("ball_found"):
                r = g.ball / 2 + 6
                draw_box(self.img, feat["ball_x"] - r, feat["ball_y"] - r, feat["ball_x"] + r, feat["ball_y"] + r, color["ball"], 2)
            for p in (1, 2):
                if feat.get(f"p{p}_found"):
                    y, x = feat[f"p{p}_y"], g.paddle_x(p)
                    draw_box(self.img, x - 11, y - g.paddle_h / 2 - 6, x + 11, y + g.paddle_h / 2 + 6, color[f"p{p}"], 2)
        else:
            self.img[:] = 20
        lines = [status]
        if f is not None:
            lines.append(f"NES frame {f}  (game is {ev.last_truth_frame - f} frames ahead)  red: what NES found")
        lines.extend(ev.panel_lines())
        return self.img, lines


class Viewer:
    """The pygame window: the game (exactly the frame that is encoded and sent) and the NES panel beside it."""

    TEXT_H = 150

    def __init__(self, geo: Geometry, show_panel: bool, title: str = "Pong x NebulaStream"):
        os.environ.setdefault("PYGAME_HIDE_SUPPORT_PROMPT", "1")
        import pygame

        self.pg = pygame
        pygame.init()
        pygame.display.set_caption(title)
        self.geo = geo
        self.show_panel = show_panel
        self.font = pygame.font.Font(None, 20)
        self.screen = None
        self._resize()

    def _resize(self) -> None:
        w = self.geo.width * (2 if self.show_panel else 1)
        self.screen = self.pg.display.set_mode((w, self.geo.height + self.TEXT_H))

    def toggle_panel(self) -> None:
        self.show_panel = not self.show_panel
        self._resize()

    def events(self) -> list[Any]:
        return self.pg.event.get()

    def _blit(self, img: np.ndarray, x: int) -> None:
        rgb = np.ascontiguousarray(img[:, :, ::-1])
        surf = self.pg.image.frombuffer(rgb.tobytes(), (img.shape[1], img.shape[0]), "RGB")
        self.screen.blit(surf, (x, 0))

    def show(self, game: np.ndarray, panel: np.ndarray | None, lines: Sequence[str], help_line: str) -> None:
        self.screen.fill((12, 12, 12))
        self._blit(game, 0)
        if self.show_panel and panel is not None:
            self._blit(panel, self.geo.width)
        y = self.geo.height + 6
        for line in [help_line, *lines][: self.TEXT_H // 18]:
            self.screen.blit(self.font.render(line, True, (220, 220, 220)), (8, y))
            y += 18
        self.pg.display.flip()

    def close(self) -> None:
        self.pg.quit()


# ======================================================================================================================
# eval
# ======================================================================================================================


def percentile(values: Sequence[float], q: float) -> float | None:
    return float(np.percentile(np.asarray(values, dtype=float), q)) if values else None


REACTION_MOVE_PX = 2.0
"""A paddle moves between two frames if its center moves more than this (it moves 12 px a frame at 360 px/s and 30 fps;
detection noise stays below 1 px)."""


class Reactions:
    """Q4's definition of a reaction, in Python, fed one frame at a time: the truth side of eval, and the reference for
    Q4's SQL. A row is a frame with frame, ball_found, ball_x, p1_found, p1_y, p2_found, p2_y.

    A turn toward a player is the first frame that shows the ball moving toward them again: after the other player's
    paddle hit, or on a serve. A start is the first frame that shows a paddle moving after a frame in which it did not
    move. A reaction is the first start after a turn toward its player at which their paddle did not move: the frames
    from the turn to the start. Any other event in between ends the turn's chance: an earlier start, a turn away from
    the player, or the ball leaving the field. A turn in the same frame as a start comes first, and does not count,
    because the paddle moves in that frame."""

    def __init__(self) -> None:
        self.last: dict[int, tuple[str, int, bool]] = {}  # player -> (kind, frame, the turn counts)
        self.a: dict[str, Any] | None = None
        self.b: dict[str, Any] | None = None

    def feed(self, row: dict[str, Any]) -> list[dict[str, int]]:
        out = []
        a, b = self.a, self.b
        if a is not None and b is not None:
            f = row["frame"]
            seen = row["ball_found"] and a["ball_found"]
            back = not b["ball_found"]
            toward = {1: seen and row["ball_x"] < a["ball_x"] and (back or a["ball_x"] >= b["ball_x"]),
                      2: seen and row["ball_x"] > a["ball_x"] and (back or a["ball_x"] <= b["ball_x"])}
            event = toward[1] or toward[2] or (a["ball_found"] and not row["ball_found"])
            for p in (1, 2):
                y = f"p{p}_y"
                moving = abs(row[y] - a[y]) > REACTION_MOVE_PX
                if event:
                    self.last[p] = ("turn", f, toward[p] and not moving)
                if row[f"p{p}_found"] and moving and abs(a[y] - b[y]) <= REACTION_MOVE_PX:
                    kind, turn, counts = self.last.get(p, ("", -1, False))
                    if kind == "turn" and counts:
                        out.append({"player": p, "turn_frame": turn, "frame": f, "frames": f - turn})
                    self.last[p] = ("start", f, False)
        self.a, self.b = row, a
        return out


def reactions(rows: Iterable[dict[str, Any]]) -> list[dict[str, int]]:
    tracker = Reactions()
    return [r for row in rows for r in tracker.feed(row)]


def truth_row(state: dict[str, Any]) -> dict[str, Any]:
    """A truth state as a row that Reactions reads."""
    return {"frame": state["frame"], "ball_found": state["ball_visible"], "ball_x": state["ball_x"], "p1_found": True,
            "p1_y": state["p1_y"], "p2_found": True, "p2_y": state["p2_y"]}


class Evaluator:
    """Compares NES with the truth (plan §9), live (demo) or from a recording (eval).

    positions   error p50/p99 of ball, P1, P2 on frames where the truth object is fully visible; the ball's false
                positive rate on frames where the truth ball is invisible
    goals       NES goal events matched to truth goal_candidate by scorer within +-5 frames: precision, recall, delay
    loop        goal_candidate -> score_changed(reason=external); applied_frame - ref_frame of NES commands
    input       the NES player's ref_frame -> the first frame whose p2_input_seq >= that ref_frame
    transport   video_dropped, late_ticks, duplicates received from NES sinks
    score       frames where NES's score differs from the truth, and the delay to NES's matching change
    """

    GOAL_WINDOW = 5

    def __init__(self, geo: Geometry, keep: int | None = None, fps: int = 30):
        self.geo = geo
        self.keep = keep
        self.fps = fps
        self.truth: dict[int, dict[str, Any]] = {}
        self.features: dict[int, dict[str, Any]] = {}
        self.last_truth_frame = -1
        self.latest_feature_frame: int | None = None
        self.err: dict[str, list[float]] = {"ball": [], "p1": [], "p2": []}
        self.located: tuple[str, ...] = ()  # the objects NES got as location streams instead of finding them
        self.ball_invisible_frames = 0
        self.ball_false_positives = 0
        self.ball_visible_frames = 0
        self.ball_missed = 0
        self.truth_goals: list[tuple[int, int]] = []
        self.nes_goals: dict[int, int] = {}
        self.nes_events: collections.Counter[int] = collections.Counter()
        self.event_keys: set[tuple[int, int]] = set()
        self.loop_latency: list[int] = []
        self.cmd_latency: list[int] = []
        self.pending_goal: int | None = None
        self.input_latency: list[int] = []
        self.pending_inputs: collections.deque[int] = collections.deque()
        self.duplicates: collections.Counter[str] = collections.Counter()
        self.nes_score: list[tuple[int, int, int]] = []
        self.score_keys: set[int] = set()
        self.truth_scores: list[tuple[int, int, int]] = []
        self.video_dropped = 0
        self.late_ticks = 0
        self.stats: list[dict[str, Any]] = []
        self.truth_reactor = Reactions()
        self.truth_reactions: list[dict[str, int]] = []
        self.nes_reactions: list[dict[str, int]] = []  # with recv_frame: the frame the game was at when it arrived
        self.received: collections.Counter[str] = collections.Counter()
        self._goal_cache: tuple[float | None, float | None, list[int]] | None = None

    # --- truth ---------------------------------------------------------------------------------------------------

    def on_truth(self, rec: dict[str, Any], events: Sequence[dict[str, Any]] = ()) -> None:
        f = rec["frame"]
        self.truth[f] = rec
        self.last_truth_frame = f
        self.truth_reactions += self.truth_reactor.feed(truth_row(rec))
        if not self.truth_scores or self.truth_scores[-1][1:] != (rec["score1"], rec["score2"]):
            self.truth_scores.append((f, rec["score1"], rec["score2"]))
        while self.pending_inputs and rec["p2_input_seq"] >= self.pending_inputs[0]:
            self.input_latency.append(f - self.pending_inputs.popleft())
        for ev in events:
            self.on_truth_event(ev)
        if f in self.features:
            self._score_features(f)
        if self.keep is not None and len(self.truth) > self.keep:
            for old in list(self.truth)[: len(self.truth) - self.keep]:
                del self.truth[old]

    def on_truth_event(self, ev: dict[str, Any]) -> None:
        kind = ev["kind"]
        if kind == "goal_candidate":
            self.truth_goals.append((ev["frame"], ev["scorer"]))
            self.pending_goal = ev["frame"]
            self._goal_cache = None
        elif kind == "score_changed" and ev.get("reason") == "external" and self.pending_goal is not None:
            self.loop_latency.append(ev["frame"] - self.pending_goal)
            self.pending_goal = None
        elif kind == "score_changed":
            self.pending_goal = None
        elif kind == "command_applied" and str(ev.get("cmd_id", "")).startswith("nes-") and ev.get("ref_frame", -1) >= 0:
            self.cmd_latency.append(ev["applied_frame"] - ev["ref_frame"])

    def on_nes_input(self, ref_frame: int) -> None:
        if not self.pending_inputs or ref_frame > self.pending_inputs[-1]:
            self.pending_inputs.append(ref_frame)
            while len(self.pending_inputs) > 600:
                self.pending_inputs.popleft()

    # --- NES -----------------------------------------------------------------------------------------------------

    def on_nes(self, stream: str, rec: dict[str, Any], recv_frame: int | None = None) -> None:
        self.received[stream] += 1
        if stream == "features":
            f = int(rec["frame"])
            if f in self.features:
                self.duplicates[stream] += 1
                return
            self.features[f] = rec
            if self.latest_feature_frame is None or f > self.latest_feature_frame:
                self.latest_feature_frame = f
            if f in self.truth:
                self._score_features(f)
            if self.keep is not None and len(self.features) > self.keep:
                for old in sorted(self.features)[: len(self.features) - self.keep]:
                    del self.features[old]
        elif stream == "events":
            key = (int(rec["frame"]), int(rec["kind"]))
            if key in self.event_keys:
                self.duplicates[stream] += 1
                return
            self.event_keys.add(key)
            self.nes_events[int(rec["kind"])] += 1
            if int(rec["kind"]) == 1:
                self.nes_goals[int(rec["frame"])] = int(rec["player"])
                self._goal_cache = None
        elif stream == "score":
            f = int(rec["frame"])
            if f in self.score_keys:
                self.duplicates[stream] += 1
                return
            self.score_keys.add(f)
            self.nes_score.append((f, int(rec["score1"]), int(rec["score2"])))
        elif stream == "stats":
            self.stats.append(rec)
        elif stream == "reaction":
            r = {k: int(rec[k]) for k in ("player", "turn_frame", "frame", "frames")}
            self.nes_reactions.append({**r, "recv_frame": recv_frame if recv_frame is not None else -1})

    def reaction_match(self) -> tuple[list[tuple[dict[str, int], dict[str, int]]], int, int]:
        """Pairs NES's reactions with the truth's: same player, and turns at most two frames apart (NES sees a turn
        a frame late when the ball has barely moved). Returns the pairs (NES, truth) and both counts."""
        free = {(r["player"], r["turn_frame"]): r for r in self.truth_reactions}
        pairs = []
        for n in self.nes_reactions:
            for d in (0, -1, 1, -2, 2):
                t = free.pop((n["player"], n["turn_frame"] + d), None)
                if t is not None:
                    pairs.append((n, t))
                    break
        return pairs, len(self.nes_reactions), len(self.truth_reactions)

    def _score_features(self, f: int) -> None:
        t, n = self.truth[f], self.features[f]
        g = self.geo
        r = g.ball / 2
        fully_visible = t["ball_visible"] and r <= t["ball_x"] <= g.width - r and g.field_y0 + r <= t["ball_y"] <= g.height - r
        if fully_visible:
            self.ball_visible_frames += 1
            if n.get("ball_found"):
                self.err["ball"].append(math.hypot(n["ball_x"] - t["ball_x"], n["ball_y"] - t["ball_y"]))
            else:
                self.ball_missed += 1
        elif not t["ball_visible"]:
            self.ball_invisible_frames += 1
            self.ball_false_positives += bool(n.get("ball_found"))
        for p in (1, 2):
            if n.get(f"p{p}_found"):
                self.err[f"p{p}"].append(abs(n[f"p{p}_y"] - t[f"p{p}_y"]))

    # --- summaries -----------------------------------------------------------------------------------------------

    def goal_match(self, settle_frames: int = 0) -> tuple[float | None, float | None, list[int]]:
        """(precision, recall, delays); goals within the last `settle_frames` frames are not judged yet."""
        horizon = self.last_truth_frame - settle_frames
        truth = [(f, s) for f, s in self.truth_goals if f <= horizon]
        nes = sorted((f, p) for f, p in self.nes_goals.items() if f <= horizon + self.GOAL_WINDOW)
        used: set[int] = set()
        delays = []
        for tf, scorer in truth:
            best = None
            for nf, player in nes:
                if nf in used or player != scorer or abs(nf - tf) > self.GOAL_WINDOW:
                    continue
                if best is None or abs(nf - tf) < abs(best - tf):
                    best = nf
            if best is not None:
                used.add(best)
                delays.append(best - tf)
        precision = len(used) / len(nes) if nes else None
        recall = len(delays) / len(truth) if truth else None
        return precision, recall, delays

    def score_mismatch(self, grace: int = 1) -> tuple[int, int, list[int]]:
        """(frames compared, frames where NES's score differs, delays from truth changes to NES's matching change)."""
        if not self.nes_score:
            return 0, 0, []
        nes = sorted(self.nes_score)
        first = nes[0][0]
        truth_at = sorted(self.truth_scores)
        frames = differ = 0
        ti = ni = 0
        cur_t = truth_at[0][1:] if truth_at else (0, 0)
        cur_n = nes[0][1:]
        last_change = -10**9
        for f in range(first, self.last_truth_frame + 1):
            while ti < len(truth_at) and truth_at[ti][0] <= f:
                cur_t = truth_at[ti][1:]
                if truth_at[ti][0] > first:
                    last_change = truth_at[ti][0]
                ti += 1
            while ni < len(nes) and nes[ni][0] <= f:
                cur_n = nes[ni][1:]
                ni += 1
            frames += 1
            if cur_t != cur_n and f - last_change > grace:
                differ += 1
        delays = []
        for f, s1, s2 in truth_at:
            if f <= first:
                continue
            match = next((nf for nf, n1, n2 in nes if nf >= f and (n1, n2) == (s1, s2)), None)
            if match is not None:
                delays.append(match - f)
        return frames, differ, delays

    def summary(self, settle_frames: int = 0) -> dict[str, Any]:
        def pct(xs: Sequence[float]) -> dict[str, Any]:
            return {"n": len(xs), "p50": percentile(xs, 50), "p99": percentile(xs, 99), "max": max(xs) if xs else None}

        precision, recall, delays = self.goal_match(settle_frames)
        frames, differ, score_delays = self.score_mismatch()
        return {
            "frames": self.last_truth_frame + 1,
            "positions": {k: pct(v) for k, v in self.err.items()},
            "located": list(self.located),
            "ball_missed_rate": self.ball_missed / self.ball_visible_frames if self.ball_visible_frames else None,
            "ball_false_positive_rate": self.ball_false_positives / self.ball_invisible_frames if self.ball_invisible_frames else None,
            "goals": {
                "truth": len(self.truth_goals),
                "nes": len(self.nes_goals),
                "precision": precision,
                "recall": recall,
                "delay_frames": pct(delays),
            },
            "nes_events": {"goal": self.nes_events[1], "paddle_hit": self.nes_events[2], "wall_bounce": self.nes_events[3]},
            "loop_latency_frames": pct(self.loop_latency),
            "command_latency_frames": pct(self.cmd_latency),
            "nes_player_latency_frames": pct(self.input_latency),
            "score": {"frames": frames, "differ": differ, "delay_frames": pct(score_delays)},
            "transport": {"video_dropped": self.video_dropped, "late_ticks": self.late_ticks, "duplicates": dict(self.duplicates),
                          "received": dict(self.received)},
            "stats_windows": len(self.stats),
            "reactions": self.reaction_summary(),
        }

    def reaction_summary(self) -> dict[str, Any]:
        def pct(xs: Sequence[float]) -> dict[str, Any]:
            return {"n": len(xs), "p50": percentile(xs, 50), "p99": percentile(xs, 99), "max": max(xs) if xs else None}

        pairs, nes, truth = self.reaction_match()
        ms = 1000 / self.fps
        return {
            "truth": truth,
            "nes": nes,
            "precision": len(pairs) / nes if nes else None,
            "recall": len(pairs) / truth if truth else None,
            "truth_ms": pct([r["frames"] * ms for r in self.truth_reactions]),
            "nes_ms": pct([r["frames"] * ms for r in self.nes_reactions]),
            "nes_minus_truth_frames": pct([n["frames"] - t["frames"] for n, t in pairs]),
            "reported_after_start_frames": pct([r["recv_frame"] - r["frame"] for r in self.nes_reactions if r["recv_frame"] >= 0]),
        }

    def panel_lines(self) -> list[str]:
        if self._goal_cache is None or self.last_truth_frame % 15 == 0:
            self._goal_cache = self.goal_match(settle_frames=60)
        precision, recall, delays = self._goal_cache
        e = self.err

        def fmt(xs: list[float]) -> str:
            tail = xs[-900:]
            return f"p50 {percentile(tail, 50):.2f} p99 {percentile(tail, 99):.2f}" if tail else "-"

        lines = [
            f"pos err ball {fmt(e['ball'])} | p1 {fmt(e['p1'])} | p2 {fmt(e['p2'])}",
            f"goals truth {len(self.truth_goals)} NES {len(self.nes_goals)}  precision {_pct(precision)} recall {_pct(recall)}"
            f"  delay {percentile(delays, 50) if delays else '-'} fr  loop latency p50 {percentile(self.loop_latency, 50) or '-'} fr",
            f"NES events: goals {self.nes_events[1]}  paddle hits {self.nes_events[2]}  wall bounces {self.nes_events[3]}"
            f"   received {dict(self.received)}",
        ]
        if self.nes_reactions or self.truth_reactions:
            ms = 1000 / self.fps

            def latest(rs: list[dict[str, int]], p: int) -> str:
                r = next((r for r in reversed(rs) if r["player"] == p), None)
                return "-" if r is None else f"{r['frames'] * ms:.0f} ms"

            lines.append("reaction  " + "   ".join(f"P{p} NES {latest(self.nes_reactions, p)} truth {latest(self.truth_reactions, p)}" for p in (1, 2)))
        if self.nes_score:
            f, s1, s2 = max(self.nes_score)
            t = self.truth.get(self.last_truth_frame)
            truth = f"{t['score1']}:{t['score2']}" if t else "?"
            lines.append(f"score  NES {s1}:{s2} (frame {f})  truth {truth}")
        return lines


def _pct(v: float | None) -> str:
    return "-" if v is None else f"{100 * v:.0f}%"


def format_summary(s: dict[str, Any]) -> str:
    def p(d: dict[str, Any], unit: str = "") -> str:
        if not d["n"]:
            return "n=0"
        return f"n={d['n']} p50={d['p50']:.2f}{unit} p99={d['p99']:.2f}{unit} max={d['max']:.2f}{unit}"

    lines = [f"frames: {s['frames']}"]
    for k, v in s["positions"].items():
        lines.append(f"position error {k:4}: {p(v, ' px')}" + ("  (from its location stream)" if k in s.get("located", ()) else ""))
    lines.append(f"ball missed rate: {_pct(s['ball_missed_rate'])}   ball false positive rate: {_pct(s['ball_false_positive_rate'])}")
    g = s["goals"]
    lines.append(f"goals: truth {g['truth']}  NES {g['nes']}  precision {_pct(g['precision'])}  recall {_pct(g['recall'])}  delay {p(g['delay_frames'], ' fr')}")
    lines.append(f"NES events: {s['nes_events']}")
    lines.append(f"loop latency (goal -> external score change): {p(s['loop_latency_frames'], ' fr')}")
    lines.append(f"command latency (applied - ref frame): {p(s['command_latency_frames'], ' fr')}")
    lines.append(f"NES player latency (ref frame -> applied): {p(s['nes_player_latency_frames'], ' fr')}")
    sc = s["score"]
    if sc["frames"]:
        lines.append(f"score: {sc['differ']} of {sc['frames']} frames differ; delay {p(sc['delay_frames'], ' fr')}")
    lines.append(f"transport: {s['transport']}")
    lines.append(f"stats windows: {s['stats_windows']}")
    r = s.get("reactions")
    if r and (r["truth"] or r["nes"]):
        lines.append(f"reactions: truth {r['truth']}  NES {r['nes']}  precision {_pct(r['precision'])}  recall {_pct(r['recall'])}")
        lines.append(f"  reaction time truth {p(r['truth_ms'], ' ms')}  NES {p(r['nes_ms'], ' ms')}")
        lines.append(f"  NES - truth {p(r['nes_minus_truth_frames'], ' fr')}  reported after the start {p(r['reported_after_start_frames'], ' fr')}")
    return "\n".join(lines)


# ======================================================================================================================
# record/replay
# ======================================================================================================================


class Recorder:
    """Writes a run directory (plan §5.9): meta.json, video.pngv, video.nut, truth.jsonl, nes.jsonl."""

    def __init__(self, run_dir: Path, meta: dict[str, Any], encoder: VideoEncoder):
        run_dir.mkdir(parents=True, exist_ok=True)
        self.dir = run_dir
        (run_dir / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
        self.codec = meta["codec"]
        self.pngv = open(run_dir / "video.pngv", "wb")
        self.nut_file = open(run_dir / "video.nut", "wb")
        g = meta["geometry"]
        self.nut = NutWriter(self.nut_file, self.codec, g["width"], g["height"], meta["fps"], encoder.pix_fmt)
        self.truth_file = open(run_dir / "truth.jsonl", "w")
        self.nes_file = open(run_dir / "nes.jsonl", "w")
        self.lock = threading.Lock()

    def video(self, ef: EncodedFrame) -> None:
        self.pngv.write(pngv_pack(ef, self.codec))
        self.nut.write(ef)

    def truth(self, rec: dict[str, Any], events: Sequence[dict[str, Any]]) -> None:
        self.truth_file.write(json.dumps({"kind": "state", **rec}, separators=(",", ":")) + "\n")
        for ev in events:
            self.truth_file.write(json.dumps(ev, separators=(",", ":")) + "\n")

    def nes(self, stream: str, port: int, rec: dict[str, Any], recv_ts_us: int, recv_frame: int) -> None:
        line = json.dumps({"stream": stream, "port": port, "recv_ts_us": recv_ts_us, "recv_frame": recv_frame, "rec": rec}, separators=(",", ":"))
        with self.lock:
            self.nes_file.write(line + "\n")

    def close(self) -> None:
        self.nut.close()
        for f in (self.pngv, self.nut_file, self.truth_file, self.nes_file):
            with contextlib.suppress(Exception):
                f.close()


def run_meta(cfg: Config, encoder: VideoEncoder | None = None) -> dict[str, Any]:
    return {
        "geometry": asdict(cfg.geo),
        "colors": {"ball": BALL_COLOR, "p1": P1_COLOR, "p2": P2_COLOR, "band": BAND_COLOR, "digits": DIGIT_COLOR},
        "fps": cfg.fps,
        "seed": cfg.seed,
        "codec": cfg.codec,
        "jpeg_quality": cfg.jpeg_quality,
        "pix_fmt": encoder.pix_fmt if encoder else None,
        "nes": cfg.nes,
        "nes_score": cfg.nes_score,
        "nes_locations": list(cfg.nes_locations),
        "image": cfg.image if cfg.nes != "off" else None,
        "p1": cfg.p1,
        "p2": cfg.p2,
        "referee": cfg.referee,
        "created": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }


def load_run(run_dir: Path, ev: Evaluator) -> dict[str, Any]:
    """Feeds a run directory into an Evaluator (truth first, then everything NES sent). Returns meta.json."""
    meta = json.loads((run_dir / "meta.json").read_text())
    ev.located = tuple(meta.get("nes_locations", ()))
    ev.fps = meta.get("fps", ev.fps)
    pending: list[dict[str, Any]] = []
    state: dict[str, Any] | None = None
    with open(run_dir / "truth.jsonl") as f:
        for line in f:
            rec = json.loads(line)
            if rec["kind"] == "state":
                if state is not None:
                    ev.on_truth(state, pending)
                state, pending = rec, []
            else:
                pending.append(rec)
    if state is not None:
        ev.on_truth(state, pending)
    nes_path = run_dir / "nes.jsonl"
    if nes_path.exists():
        # The NES player's inputs are matched to the truth in a second pass, since here they arrive after all of it (and
        # all of them: the live Evaluator's pending_inputs keeps only the most recent ones).
        seqs: list[int] = []
        with open(nes_path) as f:
            for line in f:
                rec = json.loads(line)
                if rec["stream"] == "cmd_p2":
                    ref_frame = int(rec["rec"]["ref_frame"])
                    if not seqs or ref_frame > seqs[-1]:
                        seqs.append(ref_frame)
                ev.on_nes(rec["stream"], rec["rec"], rec.get("recv_frame"))
        if seqs:
            frames = sorted(ev.truth)
            i = 0
            for seq in seqs:
                while i < len(frames) and ev.truth[frames[i]]["p2_input_seq"] < seq:
                    i += 1
                if i < len(frames):
                    ev.input_latency.append(frames[i] - seq)
    stats_path = run_dir / "transport.json"
    if stats_path.exists():
        t = json.loads(stats_path.read_text())
        ev.video_dropped, ev.late_ticks = t.get("video_dropped", 0), t.get("late_ticks", 0)
    return meta


# ======================================================================================================================
# main
# ======================================================================================================================


class RealClock:
    """Paces ticks with perf_counter (next_tick += period). When it falls behind, it renders every frame anyway and
    counts late_ticks."""

    def __init__(self, fps: int):
        self.period = 1.0 / fps
        self.next_tick: float | None = None
        self.late_ticks = 0

    def now_us(self) -> int:
        return now_us()

    def wait_next_tick(self) -> int:
        t = time.perf_counter()
        if self.next_tick is None:
            self.next_tick = t
        delay = self.next_tick - t
        if delay > 0:
            time.sleep(delay)
        elif delay < -self.period:
            self.late_ticks += 1
        self.next_tick += self.period
        return now_us()


class FastClock:
    """Does not sleep; ts_us = start + frame * dt. Generates test data as fast as possible."""

    def __init__(self, fps: int, start_us: int = 0):
        self.dt_us = 1_000_000 / fps
        self.start_us = start_us
        self.ticks = 0
        self.late_ticks = 0

    def now_us(self) -> int:
        return self.start_us + int(self.ticks * self.dt_us)

    def wait_next_tick(self) -> int:
        ts = self.now_us()
        self.ticks += 1
        return ts


KEY_HELP = "W/S Up/Down move | 1/2 award 9/0 revoke | R reset ball | P pause | F1/F2 P1/P2 mode | E referee | N panel | Esc quit"


class App:
    """The game loop (plan §5.10) plus everything around it: servers, NES, viewer, recorder, eval."""

    def __init__(self, cfg: Config, *, with_nes: bool, with_net: bool):
        self.cfg = cfg
        g = cfg.geo
        self.rng = random.Random(cfg.seed)
        role = role_settings(cfg.nes, cfg.nes_score) if with_nes else role_settings("off", "off")
        self.role = role
        referee = role["referee"] or cfg.referee
        p1_mode, p1_bot = _parse_player(cfg.p1)
        p2_mode, p2_bot = _parse_player(cfg.p2)
        if role["p2_from_nes"]:
            p2_mode, p2_bot = "external", None
        self.state = initial_state(g, self.rng, p1_mode, p2_mode, referee)
        self.inputs = {1: LatestInput(), 2: LatestInput()}
        self.ais = {
            p: AiController(p, g, cfg.fps, random.Random(cfg.seed * 1000 + p), reaction_ms=cfg.reaction_ms,
                            aim_error_px=cfg.aim_error_px, deadzone_px=cfg.deadzone_px)
            for p in (1, 2)
        }
        self.control = {
            p: PlayerControl(p, self.ais[p], self.inputs[p], external_stale_ms=cfg.external_stale_ms, takeover_ms=cfg.takeover_ms)
            for p in (1, 2)
        }
        self.bots = {p: Bot(kind, p, g, cfg.fps, random.Random(cfg.seed * 1000 + 10 + p)) for p, kind in ((1, p1_bot), (2, p2_bot)) if kind}
        self.renderer = Renderer(g, net=cfg.net)
        self.encoder = VideoEncoder(cfg.codec, g.width, g.height, cfg.fps, cfg.jpeg_quality)
        self.clock: RealClock | FastClock = FastClock(cfg.fps) if cfg.clock == "fast" else RealClock(cfg.fps)
        self.commands: queue.Queue[dict[str, Any]] = queue.Queue()
        self.scheduled = sorted((parse_command_text(c) for c in cfg.commands), key=lambda c: c.get("at_frame", 0))
        self.nes_records: queue.Queue[tuple[str, dict[str, Any], int]] = queue.Queue()
        self.eval = Evaluator(g, keep=cfg.fps * 60, fps=cfg.fps)
        self.eval.located = cfg.nes_locations
        self.panel = NesPanel(cfg)
        self.nes_score_shown: tuple[int, int] = (0, 0)
        self.nes_p2_last_ref = -1
        self.servers: list[TcpServer] = []
        self.video: VideoOut | None = None
        self.input_out: dict[int, OutStream | None] = {1: None, 2: None}
        self.publishers = {p: InputPublisher(None) for p in (1, 2)}
        self.location_out: dict[str, OutStream] = {}
        self.with_net = with_net
        self.recorder = Recorder(cfg.record, run_meta(cfg, self.encoder), self.encoder) if cfg.record else None
        self.driver: NesDriver | None = None
        self.with_nes = with_nes and role["start_nes"]
        self.viewer: Viewer | None = None
        self.keys_down: dict[int, set[int]] = {1: set(), 2: set()}
        self.key_seq = {1: 0, 2: 0}
        self.running = True
        self.waiting_for_nes = False
        self.truth_hash = hashlib.sha256()

    # --- setup ---------------------------------------------------------------------------------------------------

    def start(self) -> None:
        cfg = self.cfg
        g = cfg.geo
        if self.with_net or self.with_nes:
            self.video = VideoOut(cfg.port("video"), cfg.bind, cfg.codec, g.width, g.height, cfg.fps, self.encoder.pix_fmt, cfg.video_queue)
            self.servers.append(self.video.start())
            for p in (1, 2):
                out = OutStream(f"input_p{p}", cfg.port(f"input_p{p}"), cfg.bind, maxlen=600)
                self.servers.append(out.start())
                self.input_out[p] = out
                self.publishers[p].out = out
            for obj in cfg.nes_locations:
                out = OutStream(f"loc_{obj}", cfg.port(f"loc_{obj}"), cfg.bind, maxlen=600)
                self.servers.append(out.start())
                self.location_out[obj] = out
            for stream in NES_STREAMS:
                self.servers.append(InStream(stream, cfg.port(stream), self._on_nes_record, cfg.bind).start())
            log(f"listening on ports {cfg.port_base}+{sorted(PORT_OFFSETS.values())}")
        if self.with_nes:
            url = f"tcp://{cfg.nes_host}:{cfg.port('video')}"
            workdir = cfg.nes_workdir or Path.home() / ".cache" / "pong-nes" / "workdir"
            self.driver = NesDriver(cfg, url, workdir=workdir).start()
            if cfg.wait_nes:
                self.waiting_for_nes = True
                self.state.phase, self.state.prev_phase = Phase.PAUSED, self.state.phase
        if cfg.viewer:
            self.viewer = Viewer(g, cfg.nes_panel and self.with_nes)

    def _on_nes_record(self, stream: str, rec: dict[str, Any], recv_ts_us: int) -> None:
        """Runs on reader threads: commands become in-process commands/inputs right away, the rest is queued."""
        if stream == "cmd_award":
            cmd = {"cmd": rec.get("cmd", "award_point"), **rec}
            if "ref_frame" in rec:
                cmd.setdefault("cmd_id", f"nes-{int(rec['ref_frame'])}")
            # In the monitor role no NES query writes here, so only hand-typed commands arrive.
            self.commands.put(cmd)
        elif stream == "cmd_p2" and self.role["p2_from_nes"]:
            ref = int(rec.get("ref_frame", -1))
            if ref > self.nes_p2_last_ref:  # sinks deliver out of order; only newer decisions count
                self.nes_p2_last_ref = ref
                self.inputs[2].set(int(rec.get("action", 0)), ref, "nes", self.clock.now_us(), ref)
        self.nes_records.put((stream, rec, recv_ts_us))

    # --- loop ----------------------------------------------------------------------------------------------------

    def run(self) -> int:
        cfg = self.cfg
        self.start()
        max_frames = None if cfg.duration is None else int(cfg.duration * cfg.fps)
        try:
            while self.running and (max_frames is None or self.state.frame < max_frames):
                self.tick()
        except KeyboardInterrupt:
            log("interrupted")
        finally:
            self.close()
        return 0

    def tick(self) -> None:
        cfg = self.cfg
        g = cfg.geo
        ts = self.clock.wait_next_tick()
        s = self.state
        events: list[dict[str, Any]] = []

        self._poll_viewer(ts)
        self._nes_readiness()
        self._drain_nes(s.frame)
        for cmd in self._drain_commands(s.frame):
            events.extend(apply_command(s, cmd, g, self.rng))
        for p, bot in self.bots.items():
            bot.tick(s, self.inputs[p], ts)
        decisions = {p: self.control[p].decide(s, ts) for p in (1, 2)}
        actions = (decisions[1][0], decisions[2][0])
        s, sim_events = step(s, actions, self.rng, g, cfg.dt)
        if s is self.state:
            s = s.copy()  # paused: the sim returned the same object
        for p in (1, 2):
            pad = s.paddle(p)
            pad.source = decisions[p][1]
            pad.input_seq = decisions[p][2]
            if s.phase is Phase.PAUSED:
                pad.action = 0
        events.extend(sim_events)
        events.extend(referee_process(s, sim_events, g))
        for ev in events:
            ev.setdefault("frame", s.frame)
            ev.setdefault("ts_us", ts)
        self.state = s
        for ai in self.ais.values():
            ai.observe(s, events)

        shown = self.nes_score_shown if self.role["display_nes_score"] else None
        img = self.renderer.render(s, shown, hidden=cfg.nes_locations)
        for ef in self.encoder.encode(img, s.frame, ts):
            if self.video is not None:
                self.video.put(ef)
            if self.recorder is not None:
                self.recorder.video(ef)
        for p in (1, 2):
            inp = decisions[p][3]
            source = inp.source if decisions[p][1] == "external" else "ai"
            ref = inp.ref_frame if source == "nes" else -1
            self.publishers[p].publish(s.frame, ts, s.paddle(p).action, source, ref)

        rec = truth_record(s, ts)
        for obj, out in self.location_out.items():
            out.put(location_lines(rec, obj, g))
        self.truth_hash.update(json.dumps(rec, sort_keys=True).encode())
        if self.recorder is not None:
            self.recorder.truth(rec, events)
        self.eval.on_truth(rec, events)
        if not cfg.quiet:
            for ev in events:
                if ev["kind"] in ("score_changed", "command_rejected", "mode_changed") or (ev["kind"] == "command_applied" and ev["cmd"] != "award_point"):
                    log(f"frame {s.frame}: {ev}")
        if self.viewer is not None:
            self.panel.keep_frame(s.frame, img)  # the frame as NES gets it
            if cfg.nes_locations:
                img = self.renderer.render(s, shown)  # the window shows everything
            panel, lines = self.panel.compose(self.eval, self._status_line()) if self.viewer.show_panel else (None, [])
            self.viewer.show(img, panel, [self._game_line(), *lines], KEY_HELP)
        s.frame += 1

    def _drain_commands(self, frame: int) -> list[dict[str, Any]]:
        out = []
        while self.scheduled and self.scheduled[0].get("at_frame", 0) <= frame:
            out.append(self.scheduled.pop(0))
        while True:
            try:
                out.append(self.commands.get_nowait())
            except queue.Empty:
                return out

    def _drain_nes(self, frame: int) -> None:
        while True:
            try:
                stream, rec, recv_ts = self.nes_records.get_nowait()
            except queue.Empty:
                return
            if self.recorder is not None:
                self.recorder.nes(stream, self.cfg.port(stream), rec, recv_ts, frame)
            if stream == "cmd_p2":
                self.eval.on_nes_input(int(rec.get("ref_frame", -1)))
            self.eval.on_nes(stream, rec, frame)
            if stream == "score" and self.role["display_nes_score"] and self.eval.nes_score:
                _, s1, s2 = max(self.eval.nes_score)
                self.nes_score_shown = (s1, s2)

    def _nes_readiness(self) -> None:
        if not self.waiting_for_nes or self.driver is None:
            return
        # A location stream drops what it gets before NES connects, so the game also waits for every location source.
        if self.driver.ready.is_set() and all(out.connected for out in self.location_out.values()):
            self.waiting_for_nes = False
            log("NES is running; the game starts")
            self.commands.put({"cmd": "resume", "cmd_id": "nes-ready"})
        elif self.driver.failed.is_set():
            self.waiting_for_nes = False
            log("NES failed to start; the game starts without it (see the panel)")
            self.commands.put({"cmd": "resume", "cmd_id": "nes-failed"})

    def _game_line(self) -> str:
        s = self.state
        pads = "  ".join(f"P{p} {s.paddle(p).mode}/{s.paddle(p).source}" for p in (1, 2))
        pending = f" (goal for P{s.pending_scorer}? award 1/2 or reset R)" if s.phase is Phase.AWAITING_REFEREE else ""
        return f"frame {s.frame}  {s.phase.value}{pending}  score {s.score1}:{s.score2}  {pads}  referee {s.referee_mode}"

    def _status_line(self) -> str:
        d = self.driver
        if d is None:
            return "NES: off"
        video = self.video
        conn = f"video {'connected' if video and video.connected else 'not connected'} (sent {video.sent if video else 0}, dropped {video.total_dropped if video else 0})"
        text = f"NES {self.cfg.nes}/{self.cfg.nes_score}: {d.status}" + (f" — {d.error}" if d.error else "") + f" | {conn}"
        if self.waiting_for_nes:
            text += " | game paused until NES runs"
        return text

    # --- keyboard --------------------------------------------------------------------------------------------------

    def _poll_viewer(self, ts: int) -> None:
        if self.viewer is None:
            return
        pg = self.viewer.pg
        moves = {pg.K_w: (1, -1), pg.K_s: (1, 1), pg.K_UP: (2, -1), pg.K_DOWN: (2, 1)}
        for e in self.viewer.events():
            if e.type == pg.QUIT:
                self.running = False
            elif e.type == pg.KEYDOWN:
                if e.key in moves:
                    p, a = moves[e.key]
                    self.keys_down[p].add(a)
                    self._key_input(p, ts)
                elif e.key in (pg.K_ESCAPE, pg.K_q):
                    self.running = False
                elif e.key in (pg.K_1, pg.K_2):
                    self.commands.put({"cmd": "award_point", "player": 1 if e.key == pg.K_1 else 2, "ref_frame": -1, "cmd_id": "key"})
                elif e.key in (pg.K_9, pg.K_0):
                    self.commands.put({"cmd": "revoke_point", "player": 1 if e.key == pg.K_9 else 2, "cmd_id": "key"})
                elif e.key == pg.K_r:
                    self.commands.put({"cmd": "reset_ball", "serve_to": 0, "cmd_id": "key"})
                elif e.key in (pg.K_p, pg.K_SPACE):
                    self.commands.put({"cmd": "resume" if self.state.phase is Phase.PAUSED else "pause", "cmd_id": "key"})
                elif e.key in (pg.K_F1, pg.K_F2):
                    p = 1 if e.key == pg.K_F1 else 2
                    mode = MODES[(MODES.index(self.state.paddle(p).mode) + 1) % len(MODES)]
                    self.commands.put({"cmd": "set_mode", "player": p, "mode": mode, "cmd_id": "key"})
                elif e.key == pg.K_e:
                    mode = "internal" if self.state.referee_mode == "external" else "external"
                    self.commands.put({"cmd": "set_referee", "mode": mode, "cmd_id": "key"})
                elif e.key == pg.K_n:
                    self.viewer.toggle_panel()
            elif e.type == pg.KEYUP and e.key in moves:
                p, a = moves[e.key]
                self.keys_down[p].discard(a)
                self._key_input(p, ts)
        for p in (1, 2):
            if self.keys_down[p]:
                self.inputs[p].touch(ts)  # a held key keeps its input fresh

    def _key_input(self, p: int, ts: int) -> None:
        if p == 2 and self.role["p2_from_nes"]:
            return  # NES alone drives paddle 2
        down = self.keys_down[p]
        action = 0 if len(down) != 1 else next(iter(down))
        self.key_seq[p] += 1
        self.inputs[p].set(action, self.key_seq[p], "keyboard", ts)

    # --- shutdown --------------------------------------------------------------------------------------------------

    def close(self) -> None:
        self.eval.late_ticks = self.clock.late_ticks
        self.eval.video_dropped = self.video.total_dropped if self.video else 0
        if self.driver is not None:
            log("stopping NES")
            self.driver.close()
        for srv in self.servers:
            srv.close()
        self._drain_nes(self.state.frame)
        if self.recorder is not None:
            (self.recorder.dir / "transport.json").write_text(json.dumps({"video_dropped": self.eval.video_dropped, "late_ticks": self.eval.late_ticks}) + "\n")
            self.recorder.close()
        if self.viewer is not None:
            self.viewer.close()
        if not self.cfg.quiet:
            log(f"{self.state.frame} frames, score {self.state.score1}:{self.state.score2}, late ticks {self.clock.late_ticks}")
            if self.with_nes:
                print(format_summary(self.eval.summary(settle_frames=0)))


def parse_locations(spec: str) -> tuple[str, ...]:
    """--nes-locations: a comma-separated subset of LOCATION_OBJECTS, returned in LOCATION_OBJECTS order."""
    names = {name.strip() for name in spec.split(",") if name.strip()}
    unknown = names - set(LOCATION_OBJECTS)
    if unknown:
        raise argparse.ArgumentTypeError(f"unknown object(s) {', '.join(sorted(unknown))}; choose from {', '.join(LOCATION_OBJECTS)}")
    return tuple(obj for obj in LOCATION_OBJECTS if obj in names)


def _parse_player(spec: str) -> tuple[str, str | None]:
    """`ai`, `external`, `auto` or `bot:<kind>` (a bot drives the paddle in external mode)."""
    if spec.startswith("bot:"):
        return "external", spec.split(":", 1)[1]
    if spec not in MODES:
        raise ValueError(f"unknown player mode '{spec}'")
    return spec, None


def replay(cfg: Config, run_dir: Path, paced: bool, timeout: float) -> int:
    """NES analyzes a recording, without a game: the script serves video.nut on the video port, once every query runs,
    as fast as NES takes it, or with --paced at the recorded rate. The run directory is the SDK's work directory, so
    the worker's logs end up next to the recording."""
    run_dir = run_dir.resolve()
    meta = json.loads((run_dir / "meta.json").read_text())
    cfg.geo = Geometry(**meta["geometry"])
    cfg.fps = meta["fps"]
    # The recording's video leaves these objects out, so NES has to get them as location streams.
    cfg.nes_locations = tuple(meta.get("nes_locations", ()))
    if cfg.nes == "off":
        cfg.nes = "monitor"
    nes_path = run_dir / "nes.jsonl"
    if nes_path.exists():
        nes_path.replace(run_dir / "nes.prev.jsonl")
    out = open(nes_path, "w")
    lock = threading.Lock()
    counts: collections.Counter[str] = collections.Counter()

    def on_record(stream: str, rec: dict[str, Any], recv_ts_us: int) -> None:
        with lock:
            counts[stream] += 1
            out.write(json.dumps({"stream": stream, "port": cfg.port(stream), "recv_ts_us": recv_ts_us, "recv_frame": -1, "rec": rec}) + "\n")

    servers: list[TcpServer] = [InStream(s, cfg.port(s), on_record, cfg.bind).start() for s in NES_STREAMS]
    video = FileVideoServer(run_dir / "video.nut", cfg.port("video"), cfg.bind, paced)
    servers.append(video.start())
    if cfg.nes_locations:
        with open(run_dir / "truth.jsonl") as f:
            states = [rec for rec in map(json.loads, f) if rec["kind"] == "state"]
        for obj in cfg.nes_locations:
            frames = [location_lines(rec, obj, cfg.geo) for rec in states]
            servers.append(FileLocationServer(obj, frames, cfg.port(f"loc_{obj}"), cfg.bind, video).start())
    driver = NesDriver(cfg, f"tcp://{cfg.nes_host}:{cfg.port('video')}", workdir=run_dir)
    driver._run()
    video.go.set()
    if driver.failed.is_set():
        driver.close()
        for s in servers:
            s.close()
        out.close()
        return 1
    frames = sum(1 for _ in pngv_iter(open(run_dir / "video.pngv", "rb")))
    log(f"replaying {frames} frames")
    deadline = time.monotonic() + timeout
    last_progress, last_count = time.monotonic(), -1
    try:
        while time.monotonic() < deadline:
            time.sleep(1.0)
            with lock:
                n = counts["features"]
            if n != last_count:
                last_progress, last_count = time.monotonic(), n
            log(f"features received: {n}/{frames}")
            if n >= frames or time.monotonic() - last_progress > 15:
                break
        time.sleep(2.0)
    finally:
        driver.close()
        for s in servers:
            s.close()
        with lock:
            out.close()
    ev = Evaluator(cfg.geo, fps=cfg.fps)
    load_run(run_dir, ev)
    print(format_summary(ev.summary()))
    return 0


class FileVideoServer(TcpServer):
    """Serves a recorded NUT file on the video port (replay). The NUT header and the first frame go out on connect, so
    that the Video source's open completes; the other frames wait for `go`, which replay sets once every query runs, so
    that every pipe consumer sees them (a consumer that joins a running pipe starts at its next buffer). Then the frames
    go out at the recorded rate (paced) or as fast as NES takes them (TCP backpressure)."""

    def __init__(self, path: Path, port: int, bind: str, paced: bool):
        super().__init__("video", port, bind)
        self.path, self.paced = path, paced
        self.go = threading.Event()
        self.sent = 0

    def on_connect(self, conn: socket.socket) -> None:
        threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        import av

        with contextlib.suppress(OSError, Exception):
            src = av.open(str(self.path))
            vs = src.streams.video[0]
            fileobj = conn.makefile("wb")
            out = av.open(fileobj, "w", format="nut", options={"flush_packets": "1"})
            cc = vs.codec_context
            st = add_nut_video_stream(out, cc.name, cc.width, cc.height, cc.pix_fmt, vs.time_base)
            start, first = 0.0, None
            for pkt in src.demux(vs):
                if pkt.size == 0 or pkt.pts is None:
                    continue
                # A recording whose header declares a decode delay comes without DTS for its first frames.
                # Neither codec reorders frames, so DTS = PTS; otherwise the muxer would shift every timestamp.
                pkt.dts = pkt.pts
                t = float(pkt.pts * vs.time_base)
                if self.sent == 1:
                    self.go.wait()
                    start, first = time.perf_counter(), t
                if self.paced and first is not None:
                    delay = start + (t - first) - time.perf_counter()
                    if delay > 0:
                        time.sleep(delay)
                pkt.stream = st
                out.mux(pkt)
                fileobj.flush()
                self.sent += 1
            out.close()
            src.close()


class FileLocationServer(TcpServer):
    """Serves an object's location stream in a replay (--nes-locations): `frames` holds each frame's location_lines,
    derived from truth.jsonl. A frame's lines go out once the video frame has gone out, so the stream keeps step with
    the video, paced or not. The connection stays open after the last frame, as the live game's does."""

    def __init__(self, obj: str, frames: list[bytes], port: int, bind: str, video: FileVideoServer):
        super().__init__(f"loc_{obj}", port, bind)
        self.frames, self.video = frames, video

    def on_connect(self, conn: socket.socket) -> None:
        threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        with contextlib.suppress(OSError):
            sent = 0
            while sent < len(self.frames) and not self.stopping.is_set():
                ready = min(self.video.sent, len(self.frames))
                if ready > sent:
                    conn.sendall(b"".join(self.frames[sent:ready]))
                    sent = ready
                else:
                    time.sleep(0.001)


GOLDEN_CASES = [
    ("center", dict(ball=(320.0, 260.0), p1=260.0, p2=260.0, score=(0, 0))),
    ("near_p1", dict(ball=(41.0, 100.3), p1=95.0, p2=400.0, score=(7, 12))),
    ("near_p2", dict(ball=(599.5, 451.0), p1=75.0, p2=445.0, score=(45, 9))),
    ("top_wall", dict(ball=(200.2, 45.0), p1=440.0, p2=80.0, score=(88, 99))),
    ("no_ball", dict(ball=None, p1=300.0, p2=200.0, score=(31, 6))),
    ("ball_over_band_edge", dict(ball=(500.0, 46.0), p1=180.0, p2=330.0, score=(23, 50))),
]


def golden(out_dir: Path, quality: int = 85) -> int:
    """Golden frames for the NES image-function gtest (nes-plugins/Functions/Image): frames rendered by this script,
    raw and after an MJPEG round trip at `quality`, plus a strip of score bands showing 00-99.

    <name>.bgr.gz          the raw frame, H*W*3 bytes of row-major BGR, gzipped
    <name>.mjpeg<q>.bgr.gz the frame after encoding (as the script sends it) and decoding with ffmpeg, gzipped
    digits.bgr.gz, digits.mjpeg<q>.bgr.gz
                           100 score bands (band_h rows each) stacked; band n shows the scores n and 99 - n
    golden.meta            the expected values and Q1a's chain parameters, one record per line (see its header)
    """
    import gzip

    out_dir.mkdir(parents=True, exist_ok=True)
    g = Geometry()
    queries = NesQueries(Config())
    renderer = Renderer(g)
    encoder = VideoEncoder("mjpeg", g.width, g.height, 30, quality)
    frame_id = 0

    def round_trip(img: np.ndarray) -> np.ndarray:
        nonlocal frame_id
        payload = encoder.encode(img, frame_id, 0)[0].payload
        frame_id += 1
        return decode_frame(payload)

    def write(name: str, img: np.ndarray) -> None:
        (out_dir / name).write_bytes(gzip.compress(np.ascontiguousarray(img).tobytes(), 9, mtime=0))

    def render(ball: tuple[float, float] | None, p1: float, p2: float, score: tuple[int, int]) -> np.ndarray:
        state = initial_state(g, random.Random(0))
        state.ball = Ball(*(ball or (0.0, 0.0)), visible=ball is not None)
        state.p1.y, state.p2.y = p1, p2
        state.score1, state.score2 = score
        return renderer.render(state).copy()

    lines = [
        "# Golden frames for the NES IMAGE_* gtest, written by `pong.py golden`. Coordinates are the script's (pixel i",
        "# spans [i, i+1)); a blob centroid from IMAGE_LARGEST_BLOB plus 0.5 is in the same coordinates.",
        f"size {g.width} {g.height}",
        f"quality {quality}",
        "# blob <object> <crop x0 y0 x1 y1> <low h s v> <high h s v> <kernel> <min_area> <max_area>",
    ]
    for obj, p in queries.blob_params().items():
        lines.append(f"blob {obj} {' '.join(map(str, (*p['crop'], *p['low'], *p['high'], p['kernel'], *p['area'])))}")
    lines.append("# score_rect <player> <x0 y0 x1 y1>; score_threshold <luminance>")
    lines += [f"score_rect {p} {' '.join(map(str, g.score_rect(p)))}" for p in (1, 2)]
    lines.append(f"score_threshold {queries.score_threshold()}")
    lines.append("# frame <name> <ball_found> <ball_x> <ball_y> <p1_x> <p1_y> <p2_x> <p2_y> <score1> <score2>")
    for name, c in GOLDEN_CASES:
        img = render(c["ball"], c["p1"], c["p2"], c["score"])
        write(f"{name}.bgr.gz", img)
        write(f"{name}.mjpeg{quality}.bgr.gz", round_trip(img))
        bx, by = c["ball"] or (0.0, 0.0)
        found = int(c["ball"] is not None)
        lines.append(f"frame {name} {found} {bx} {by} {g.paddle_x(1)} {c['p1']} {g.paddle_x(2)} {c['p2']} {c['score'][0]} {c['score'][1]}")

    raw_bands, trip_bands = [], []
    for n in range(100):
        img = render(None, g.center_y, g.center_y, (n, 99 - n))
        raw_bands.append(img[: g.band_h])
        trip_bands.append(round_trip(img)[: g.band_h])
    write("digits.bgr.gz", np.concatenate(raw_bands))
    write(f"digits.mjpeg{quality}.bgr.gz", np.concatenate(trip_bands))
    lines.append("# digits <band_height> <count>: band n of the digit strips shows the scores n and 99 - n")
    lines.append(f"digits {g.band_h} 100")

    (out_dir / "golden.meta").write_text("\n".join(lines) + "\n")
    log(f"wrote {len(GOLDEN_CASES)} golden frames and the 00-99 digit strips to {out_dir}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="pong.py", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command")

    def common(sp: argparse.ArgumentParser, *, nes: bool, live: bool) -> None:
        sp.add_argument("--size", default="640x480", help="frame size WxH (default 640x480)")
        sp.add_argument("--fps", type=int, default=30)
        sp.add_argument("--codec", choices=("mjpeg", "libx264"), default="mjpeg")
        sp.add_argument("--jpeg-quality", type=int, default=85)
        sp.add_argument("--port-base", type=int, default=27000, help="base of the TCP ports (default 27000)")
        sp.add_argument("--bind", default="0.0.0.0", help="address the servers listen on")
        sp.add_argument("--seed", type=int, default=42)
        sp.add_argument("--p1", default="auto", help="ai | external | auto | bot:random|sine|tracker (default auto)")
        sp.add_argument("--p2", default="auto", help="as --p1; forced to external (fed by NES) with --nes player|both")
        sp.add_argument("--referee", choices=("internal", "external"), default="internal", help="forced to external with --nes referee|both")
        sp.add_argument("--net", action="store_true", help="draw a dashed center line")
        sp.add_argument("--duration", type=float, help="stop after this many seconds of game time")
        sp.add_argument("--cmd", action="append", default=[], dest="commands",
                        help="a command at startup, `[@FRAME] name key=value ...` or JSON, e.g. '@300 set_referee mode=external'")
        sp.add_argument("--reaction-ms", type=int, default=100)
        sp.add_argument("--aim-error-px", type=float, default=45.0, help="AI aim error; > 40 px misses (default 45)")
        sp.add_argument("--quiet", action="store_true")
        if live:
            sp.add_argument("--no-viewer", dest="viewer", action="store_false", help="run headless")
            sp.add_argument("--record", type=Path, help="also write a run directory")
        if nes or not live:
            sp.add_argument("--nes-locations", type=parse_locations, default=(), metavar="OBJECTS",
                            help="leave these objects out of the video for NES and send NES their locations as streams "
                                 "instead: a comma-separated subset of ball,p1,p2 (p1 is the left paddle)")
        if nes:
            sp.add_argument("--nes", choices=NES_ROLES, default="both", help="what NES does (default both)")
            sp.add_argument("--nes-score", choices=SCORE_MODES, default="off", help="read: digits from the pixels; count: NES counts goals")
            sp.add_argument("--image", default=os.environ.get("NES_IMAGE", DEFAULT_IMAGE), help=f"NES image (default $NES_IMAGE or {DEFAULT_IMAGE})")
            sp.add_argument("--nes-host", default="host.docker.internal", help="how the NES container reaches this script")
            sp.add_argument("--nes-workdir", type=Path, help="host directory the NES container sees as /workdir (must be under $HOME on Colima)")
            sp.add_argument("--no-nes-panel", dest="nes_panel", action="store_false")
            sp.add_argument("--no-wait-nes", dest="wait_nes", action="store_false", help="start the game before the NES queries run")

    common(sub.add_parser("demo", help="game + NES + viewer (default)"), nes=True, live=True)
    common(sub.add_parser("play", help="game only, keyboard, no NES"), nes=False, live=True)
    rec = sub.add_parser("record", help="write a run directory, no NES")
    common(rec, nes=False, live=False)
    rec.add_argument("--out", type=Path, required=True)
    rec.add_argument("--clock", choices=("fast", "real"), default="fast")
    rec.add_argument("--viewer", action="store_true", help="show the window while recording")
    rep = sub.add_parser("replay", help="NES reads a recording (no game); then eval")
    rep.add_argument("run", type=Path)
    rep.add_argument("--paced", action="store_true", help="serve video.nut at the recorded rate instead of as fast as NES takes it")
    rep.add_argument("--nes", choices=NES_ROLES[1:], default="monitor")
    rep.add_argument("--nes-score", choices=SCORE_MODES, default="off")
    rep.add_argument("--image", default=os.environ.get("NES_IMAGE", DEFAULT_IMAGE))
    rep.add_argument("--nes-host", default="host.docker.internal")
    rep.add_argument("--port-base", type=int, default=27000)
    rep.add_argument("--timeout", type=float, default=600)
    ev = sub.add_parser("eval", help="truth vs NES metrics of a run directory")
    ev.add_argument("run", type=Path)
    ev.add_argument("--json", action="store_true")
    gold = sub.add_parser("golden", help="golden frames for the NES CV tests")
    gold.add_argument("--out", type=Path, required=True)
    gold.add_argument("--jpeg-quality", type=int, default=85)
    return p


def config_from_args(a: argparse.Namespace) -> Config:
    w, _, h = getattr(a, "size", "640x480").partition("x")
    cfg = Config(geo=Geometry(width=int(w), height=int(h)))
    for key in ("fps", "codec", "jpeg_quality", "port_base", "bind", "seed", "p1", "p2", "referee", "net", "duration", "commands",
                "reaction_ms", "aim_error_px", "quiet", "viewer", "record", "nes", "nes_score", "nes_locations", "image", "nes_host", "nes_workdir",
                "nes_panel", "wait_nes", "clock"):
        if hasattr(a, key):
            setattr(cfg, key, getattr(a, key))
    return cfg


SUBCOMMANDS = ("demo", "play", "record", "replay", "eval", "golden")


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or (argv[0] not in SUBCOMMANDS and argv[0] not in ("-h", "--help")):
        argv = ["demo", *argv]
    args = build_parser().parse_args(argv)
    command = args.command
    if command == "eval":
        ev = Evaluator(Geometry())
        meta = json.loads((args.run / "meta.json").read_text())
        ev.geo = Geometry(**meta["geometry"])
        load_run(args.run, ev)
        s = ev.summary()
        print(json.dumps(s, indent=2) if args.json else format_summary(s))
        return 0
    if command == "golden":
        return golden(args.out, args.jpeg_quality)
    cfg = config_from_args(args)
    if command == "replay":
        cfg.nes, cfg.nes_score, cfg.image, cfg.nes_host, cfg.port_base = args.nes, args.nes_score, args.image, args.nes_host, args.port_base
        return replay(cfg, args.run, args.paced, args.timeout)
    if command == "record":
        cfg.record, cfg.viewer = args.out, args.viewer
        if cfg.duration is None:
            cfg.duration = 60.0
        return App(cfg, with_nes=False, with_net=False).run()
    if command == "play":
        return App(cfg, with_nes=False, with_net=True).run()
    return App(cfg, with_nes=cfg.nes != "off", with_net=True).run()


if __name__ == "__main__":
    sys.exit(main())
