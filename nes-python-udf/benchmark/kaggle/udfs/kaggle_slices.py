# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

"""Steps 3-5 of the ensemble in slices (E168): register_slice does the registration (nearly all of the time) for a short slice of frames, from a fresh
state with a few warm-up frames, so that the slices run on different worker threads. combine_slices runs only the tracker and the vote for the labels over
the registered frames of many slices. The labels are player names, so the slices need no matching beyond the tracker's own."""

from typing import List

import numpy as np

import kaggle_m4 as km
import kaggle_tracking as kt

F32 = np.float32
AXIS = 100000  # the time of a frame in the query is its number plus this


def _pack(parts):
    """The parts as one value, each with its length (int32) before it, as kaggle_m4._unpack reads them."""
    packed = np.zeros(sum(4 + len(part) for part in parts), dtype=np.uint8)
    offset = 0
    for part in parts:
        n = len(part)
        header = np.zeros(1, dtype=np.int32)
        header[0] = np.int32(n)
        packed[offset:offset + 4] = np.frombuffer(header.tobytes(), dtype=np.uint8)
        packed[offset + 4:offset + 4 + n] = np.frombuffer(part, dtype=np.uint8)
        offset += 4 + n
    return packed.tobytes()


def _ints(values):
    out = np.zeros(len(values), dtype=np.int64)
    for i in range(len(values)):
        out[i] = int(values[i])
    return out.tobytes()


def _f64(data):
    return np.frombuffer(data, dtype=np.float64).copy()


def register_slice(window, first):
    """The registered frames from the time `first` on of the window that collect_window packed; the frames before are the warm-up. A pack with the
    number of detectors, then per frame and detector the frame number and the arguments of Tracker.predict_and_add. Empty without such frames."""
    parts = km._unpack(window)
    view = parts[0].decode()
    frames = [int(number) for number in np.frombuffer(parts[1], dtype=np.int64)]
    if frames[len(frames) - 1] + AXIS < int(first):
        return _pack([_ints([0])])
    count = len(km._unpack(parts[2]))
    state = kt.EnsembleState(view, count)
    state.set_start_frame(frames[0])
    out = [_ints([count])]
    for r in range(len(frames)):
        h_parts = km._unpack(parts[2 + 5 * r])
        l_parts = km._unpack(parts[3 + 5 * r])
        s_parts = km._unpack(parts[4 + 5 * r])
        t_parts = km._unpack(parts[5 + 5 * r])
        players, xy = km._tracking(parts[6 + 5 * r])
        locations = kt.FrameData(players, xy).all_locations
        for m in range(count):
            h = km._f32(h_parts[m]).reshape(-1, 7)
            n = h.shape[0]
            video = state.states[m]
            # A slice can start in frames with fewer than 2 helmets; add_frame needs a previous frame for these.
            if n < 2 and video.previous_helmets is None:
                continue
            helmets = kt.Helmets(h[:, 0].copy(), h[:, 1].copy(), h[:, 2].copy(), h[:, 3].copy(), h[:, 4].copy(), h[:, 5].copy(), h[:, 6].copy(),
                                 km._f32(l_parts[m]).reshape(n, 2), km._f32(t_parts[m]).reshape(n, 128), np.zeros(n))
            try:
                video.add_frame(frames[r], helmets, km._f32(s_parts[m]).reshape(n, n), list(players), xy.copy())
            except ValueError as error:
                raise ValueError(f"frame {frames[r]} (slice {frames[0]}-{frames[len(frames) - 1]}), detector {m}, step {video.step}: {error}")
            if frames[r] + AXIS < int(first):
                continue
            # What add_frame gave its own tracker
            used = kt._helmets(video.previous_helmets)
            result = kt._registration(video.previous_result)
            out.append(_ints([frames[r], m]))
            out.append(",".join(kt._names(video.previous_label)).encode())
            out.append(used.tlbr().astype(F32).tobytes())
            out.append(locations[result.final_assignment].astype(F32).tobytes())
            out.append(result.log_residual().tobytes())
            out.append(used.feat.astype(F32).tobytes())
            out.append(used.conf.astype(F32).tobytes())
    return _pack(out)


def register_rows(window, start, warm, size):
    """register_slice as a table UDF, with the time of the rows for the window that combines the slices: first the slice, then an empty row with a time past
    the end of that window (and before the next slice), so that the window closes at once and does not wait for the next slice."""
    yield int(start) + 2, register_slice(window, int(start) + int(warm))
    yield int(start) + int(size) + 1, b""


def collect_slices(state):
    """The slices of a window in the order of their time, as one pack."""
    rows = state.rows
    times = rows.s_ts
    order = sorted([i for i in range(len(times)) if len(rows.part[i]) > 0], key=lambda i: int(times[i]))
    return _pack([rows.part[i] for i in order])


def combine_slices(window, first, last):
    """The submission rows (as assign_window) of the frames from the time `first` to before `last`, with the tracker and the vote over all frames of the slices."""
    slices = [km._unpack(part) for part in km._unpack(window)]
    frames = []
    for values in slices:
        for at in range(1, len(values), 7):
            frame = int(np.frombuffer(values[at], dtype=np.int64)[0])
            if int(first) <= frame + AXIS and frame + AXIS < int(last) and (len(frames) == 0 or frames[len(frames) - 1] != frame):
                frames.append(frame)
    if len(frames) == 0:
        return ""
    trackers: List[kt.Tracker] = []
    for values in slices:
        while len(trackers) < int(np.frombuffer(values[0], dtype=np.int64)[0]):
            trackers.append(kt.Tracker(0.3))
        for at in range(1, len(values), 7):
            key = np.frombuffer(values[at], dtype=np.int64)
            residual = _f64(values[at + 4])
            trackers[int(key[1])].predict_and_add(int(key[0]), values[at + 1].decode().split(","), km._f32(values[at + 2]).reshape(-1, 4),
                                                  km._f32(values[at + 3]).reshape(-1, 2), residual, km._f32(values[at + 5]).reshape(-1, 128), -residual,
                                                  km._f32(values[at + 6]))
    out = []
    for frame in frames:
        if not all([frame in tracker.box_to_id for tracker in trackers]):
            continue
        if len(trackers) == 1:
            boxes, names = trackers[0].reassign(frame)
        else:
            boxes, names = kt.ensemble_reassign(trackers, frame)
        seen = set()
        for i in range(len(boxes)):
            b = boxes[i]
            left, width = int(np.rint(float(b[1]))), int(np.rint(float(b[3] - b[1])))
            top, height = int(np.rint(float(b[0]))), int(np.rint(float(b[2] - b[0])))
            if (left, width, top, height) in seen:
                continue
            seen.add((left, width, top, height))
            out.append(f"{frame},{left},{width},{top},{height},{names[i]}")
    return "\n".join(out)
