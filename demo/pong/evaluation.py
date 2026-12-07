# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The engine's output against the game's truth (plan §9), live (demo) or from a run directory (eval, replay)."""

from __future__ import annotations

import collections
import json
import math
from pathlib import Path
from typing import Any, Iterable, Sequence


from harness.util import percentile
from pong.streams import REACTION_MOVE_PX, Geometry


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
