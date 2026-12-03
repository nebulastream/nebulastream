# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M3: runs udfs/kaggle_tracking.py over a recording in the binary format of convert_m3_record.py, in CPython
or Codon (cases/tracking_diff.py)."""

import numpy as np

import kaggle_tracking as kt


def _f32(data, offset: int, count: int):
    return np.frombuffer(data[offset:offset + 4 * count].tobytes(), dtype=np.float32).copy(), offset + 4 * count


def run_state(recording: bytes, view: str):
    """Runs the port over the recording (the content of the binary file; UDFs in NES cannot read files); returns the
    VideoState after the last frame, before finish()."""
    data = np.frombuffer(recording, dtype=np.uint8)
    state = kt.VideoState(view)
    offset = 0
    while offset < len(data):
        header = np.frombuffer(data[offset:offset + 12].tobytes(), dtype=np.int32)
        frame = int(header[0])
        n = int(header[1])
        m = int(header[2])
        offset += 12
        top, offset = _f32(data, offset, n)
        left, offset = _f32(data, offset, n)
        height, offset = _f32(data, offset, n)
        width, offset = _f32(data, offset, n)
        conf, offset = _f32(data, offset, n)
        bottom, offset = _f32(data, offset, n)
        right, offset = _f32(data, offset, n)
        location, offset = _f32(data, offset, 2 * n)
        simmat, offset = _f32(data, offset, n * n)
        teamvec, offset = _f32(data, offset, 128 * n)
        xy = np.frombuffer(data[offset:offset + 16 * m].tobytes(), dtype=np.float64).copy().reshape(m, 2)
        offset += 16 * m
        players = []
        for _ in range(m):
            length = int(data[offset])
            players.append("".join([chr(int(c)) for c in data[offset + 1:offset + 1 + length]]))
            offset += 1 + length
        helmets = kt.Helmets(top, left, height, width, conf, bottom, right, location.reshape(n, 2),
                             teamvec.reshape(n, 128), np.zeros(n))
        try:
            state.add_frame(frame, helmets, simmat.reshape(n, n), players, xy)
        except IndexError as error:
            raise IndexError(f"frame {frame}, step {state.step} / {state.tracker.step}: {error}")
        except ValueError as error:
            raise ValueError(f"frame {frame}, step {state.step} / {state.tracker.step}: {error}")
    return state


def run_recording(recording: bytes, view: str) -> str:
    """The labels of every frame before the reassignment, then the submission rows, as text."""
    state = run_state(recording, view)
    lines = [f"{frame} " + " ".join(state.pre_reassign[frame]) for frame in state.frames]
    for row in state.finish():
        lines.append(f"row {row[0]} {row[1]} {row[2]} {row[3]} {row[4]} {row[5]}")
    return "\n".join(lines)


def time_recording(recording: bytes, view: str, rounds: int) -> str:
    """Runs the recording `rounds` times; per round the seconds of steps 3-5, of the registration and of its parts
    (kaggle_tracking.PROFILE, zero unless kaggle_tracking.PROFILING is True; the final hard step and the assignments are part of the fit)."""
    out = []
    for _ in range(rounds):
        kt.PROFILE.reset()
        state = run_state(recording, view)
        state.finish()
        p = kt.PROFILE
        out.append(f"total {state.total_seconds:.3f} register {state.register_seconds:.3f} inputs {p.inputs_seconds:.3f} "
                   f"fit {p.fit_seconds:.3f} final {p.final_seconds:.3f} lsa {p.lsa_seconds:.3f} ({p.lsa_calls}) "
                   f"solve {p.solve_seconds:.3f} ({p.solve_calls})")
    return "\n".join(out)
