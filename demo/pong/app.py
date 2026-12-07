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
that shows the game next to a NES panel. The game renders every frame into a BGR array, encodes it (MJPEG or H.264) and
serves it as a NUT stream over TCP. NebulaStream reads the stream with its Video source, finds the ball and the paddles
with image functions, derives events with ASOF self-joins, and sends results and commands back over TCP: features,
events, stats, a score, `award_point` decisions (NES as the referee) and paddle actions (NES as player 2).

streams.py is the contract between the game and the engine; spe/nes.py is what NES runs for it. Everything on the NES
side is general NES functionality; Pong exists there only in the SQL of spe/nes.py.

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
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import os
import queue
import random
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Sequence

import numpy as np

from harness.clock import FastClock, RealClock
from harness.net import InStream, OutStream, TcpServer, VideoOut, json_line
from harness.record import Recorder
from harness.replay import FileVideoServer, LinesServer
from harness.spe import Engine, Run
from harness.util import logger
from harness.video import VideoEncoder, decode_frame, pngv_iter
from harness.viewer import Viewer, draw_box
from pong.evaluation import Evaluator, format_summary, load_run
from pong.game import (
    MODES,
    AiController,
    Ball,
    Bot,
    LatestInput,
    Phase,
    PlayerControl,
    Renderer,
    apply_command,
    initial_state,
    parse_command_text,
    referee_process,
    step,
    truth_record,
)
from pong.spe.nes import NesQueries
from pong.streams import BALL_COLOR, BAND_COLOR, DIGIT_COLOR, LOCATION_OBJECTS, P1_COLOR, P2_COLOR, PORT_OFFSETS, SCORE_MODES, Geometry, Params, location_lines, streams
from spes.nes import NesSpe

log = logger("pong")

DEFAULT_IMAGE = "nebulastream/pong:0.1.0"
"""The published NES image (linux/arm64 and linux/amd64): the worker and nes-cli in the SDK layout (docker/pong). A
locally built image is selected with --image or NES_IMAGE, e.g. nebulastream/pong:dev."""

NES_STREAMS = ("features", "events", "stats", "score", "reaction", "cmd_award", "cmd_p2")
"""The ports that the game reads: every output stream that an engine can write (streams() lists those that a run needs).
The game listens on all of them, so that commands can also be sent by hand."""

DEFAULT_WORKDIR = Path.home() / ".cache" / "pong-nes" / "workdir"
"""The run directory of a live run that records nothing (--nes-workdir)."""

NES_ROLES = ("off", "monitor", "referee", "player", "both")


@dataclass
class Config:
    """Every option is a command-line flag."""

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


def role_settings(role: str, score: str) -> dict[str, Any]:
    """How the game is configured for a NES role (plan §4.9)."""
    return {
        "referee": "external" if role in ("referee", "both") else None,
        "p2_from_nes": role in ("player", "both"),
        "display_nes_score": score == "count" and role in ("referee", "player", "both"),
        "start_nes": role != "off",
    }


def params(cfg: Config) -> Params:
    """What the engine is told about this run."""
    return Params(cfg.geo, cfg.fps, cfg.nes, cfg.nes_score, cfg.nes_locations, cfg.deadzone_px)


def make_run(cfg: Config, run_dir: Path) -> Run:
    p = params(cfg)
    return Run("pong", p.to_json(), streams(p, cfg.port_base, cfg.codec), cfg.nes_host, run_dir)


def make_spe(cfg: Config) -> NesSpe:
    return NesSpe(cfg.image)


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
        self.engine: Engine | None = None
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
            run_dir = cfg.nes_workdir or cfg.record or DEFAULT_WORKDIR
            self.engine = Engine(make_spe(cfg), make_run(cfg, run_dir)).start()
            if cfg.wait_nes:
                self.waiting_for_nes = True
                self.state.phase, self.state.prev_phase = Phase.PAUSED, self.state.phase
        if cfg.viewer:
            self.viewer = Viewer(g, cfg.nes_panel and self.with_nes, "Pong x NebulaStream")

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
        if not self.waiting_for_nes or self.engine is None:
            return
        # A location stream drops what it gets before NES connects, so the game also waits for every location source.
        if self.engine.ready.is_set() and all(out.connected for out in self.location_out.values()):
            self.waiting_for_nes = False
            log("NES is running; the game starts")
            self.commands.put({"cmd": "resume", "cmd_id": "nes-ready"})
        elif self.engine.failed.is_set():
            self.waiting_for_nes = False
            log("NES failed to start; the game starts without it (see the panel)")
            self.commands.put({"cmd": "resume", "cmd_id": "nes-failed"})

    def _game_line(self) -> str:
        s = self.state
        pads = "  ".join(f"P{p} {s.paddle(p).mode}/{s.paddle(p).source}" for p in (1, 2))
        pending = f" (goal for P{s.pending_scorer}? award 1/2 or reset R)" if s.phase is Phase.AWAITING_REFEREE else ""
        return f"frame {s.frame}  {s.phase.value}{pending}  score {s.score1}:{s.score2}  {pads}  referee {s.referee_mode}"

    def _status_line(self) -> str:
        d = self.engine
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
        if self.engine is not None:
            log("stopping NES")
            self.engine.stop()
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
    as fast as NES takes it, or with --paced at the recorded rate. The recording is also the engine's run directory, so
    run.json, deployment.sql and the worker's log end up next to it."""
    run_dir = run_dir.resolve()
    meta = json.loads((run_dir / "meta.json").read_text())
    cfg.geo = Geometry(**meta["geometry"])
    cfg.fps = meta["fps"]
    cfg.codec = meta.get("codec", cfg.codec)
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
            servers.append(LinesServer(f"loc_{obj}", frames, cfg.port(f"loc_{obj}"), cfg.bind, video).start())
    engine = Engine(make_spe(cfg), make_run(cfg, run_dir))
    engine.deploy()
    video.go.set()
    if engine.failed.is_set():
        engine.stop()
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
        engine.stop()
        for s in servers:
            s.close()
        with lock:
            out.close()
    ev = Evaluator(cfg.geo, fps=cfg.fps)
    load_run(run_dir, ev)
    print(format_summary(ev.summary()))
    return 0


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
    queries = NesQueries(Params())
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
            sp.add_argument("--nes-workdir", type=Path,
                            help="the engine's run directory: run.json, deployment.sql and the worker's log go there, and the NES container "
                                 "sees it as /workdir (must be under $HOME on Colima); default: the --record directory, else "
                                 "~/.cache/pong-nes/workdir"),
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
