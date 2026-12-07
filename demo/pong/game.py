# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The game: Pong's state, simulation, controllers, referee, commands and rendering. It knows no engine; what an engine
decides reaches the game as inputs and commands (app.py)."""

from __future__ import annotations

import collections
import copy
import enum
import json
import math
import random
import shlex
import threading
from dataclasses import dataclass
from typing import Any, Collection, Iterable, Sequence

import numpy as np

from pong.streams import (
    BALL_COLOR,
    BAND_COLOR,
    DIGIT_COLOR,
    DIGIT_H,
    DIGIT_T,
    DIGIT_W,
    NET_COLOR,
    P1_COLOR,
    P2_COLOR,
    Geometry,
)


MODES = ("ai", "external", "auto")


def clamp(v: float, lo: float, hi: float) -> float:
    return lo if v < lo else hi if v > hi else v


def sign(v: float) -> int:
    return (v > 0) - (v < 0)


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


def event(kind: str, **fields: Any) -> dict[str, Any]:
    """A truth event (plan §4.5). The game stamps `frame` and `ts_us` when it emits it."""
    return {"kind": kind, **fields}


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
