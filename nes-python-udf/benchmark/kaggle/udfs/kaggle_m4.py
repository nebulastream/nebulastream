# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""UDFs of the NFL helmet assignment pipeline in NES (see ../PLAN.md), milestone M4: the whole pipeline for one video.

- helmets7: the helmets of stage 2 with the columns of the notebook's current_frame_helmets (float32 [K, 7]: top, left,
  height, width, conf, bottom, right). Height and width are the values of the boxes, bottom and right are top + height and
  left + width, as in run_detection_ensemble_batch.
- pack_tracking (aggregate, one group per frame): the frame's tracking rows (player, x, y) as the registration gets them,
  sorted by player name as the notebook's tracking table.
- assign_video (aggregate, one group per video): steps 3-5 (udfs/kaggle_tracking.py) over the frames in frame order; the
  result is the submission rows of the video as bytes. explode_submission makes one row of each."""

import numpy as np

import kaggle_detection as kd
import kaggle_tracking as kt


def helmets7(offsets_bytes, centers_bytes, hw_bytes):
    """stage2_boxes of kaggle_detection with the 7 columns of the notebook."""
    helmets = np.frombuffer(kd.stage2_boxes(offsets_bytes, centers_bytes, hw_bytes), dtype=np.float32).reshape((-1, 5))
    n = helmets.shape[0]
    out = np.zeros((n, 7), dtype=np.float32)
    for k in range(n):
        top = helmets[k, 0]
        left = helmets[k, 1]
        # stage2_boxes stores bottom = top + (b - t); the height of the notebook is b - t.
        height = np.float32(helmets[k, 2] - top)
        width = np.float32(helmets[k, 3] - left)
        out[k, 0] = top
        out[k, 1] = left
        out[k, 2] = height
        out[k, 3] = width
        out[k, 4] = helmets[k, 4]
        out[k, 5] = np.float32(top + height)
        out[k, 6] = np.float32(left + width)
    return out.tobytes()


def mapper_boxes7(helmets_bytes):
    """The boxes input of the mapper (float32 [1, K, 4]: top, left, bottom, right) from helmets7."""
    helmets = np.frombuffer(helmets_bytes, dtype=np.float32).reshape((-1, 7))
    boxes = np.zeros((helmets.shape[0], 4), dtype=np.float32)
    for k in range(helmets.shape[0]):
        boxes[k, 0] = helmets[k, 0]
        boxes[k, 1] = helmets[k, 1]
        boxes[k, 2] = helmets[k, 5]
        boxes[k, 3] = helmets[k, 6]
    return boxes.tobytes()


def helmet_count(helmets_bytes):
    """The number of helmets of helmets7."""
    return len(helmets_bytes) // 28


def pack_tracking(state):
    """The tracking of one frame: int32 m, float64 xy [m, 2], then the m player names separated by commas. Sorted by
    player name (Python's string order, as the notebook's table)."""
    players = state.rows.player
    xs = state.rows.x
    ys = state.rows.y
    order = sorted(range(len(players)), key=lambda i: players[i])
    m = len(order)
    xy = np.zeros((m, 2), dtype=np.float64)
    names = []
    for r in range(m):
        i = order[r]
        xy[r, 0] = xs[i]
        xy[r, 1] = ys[i]
        names.append(players[i])
    header = np.zeros(1, dtype=np.int32)
    header[0] = np.int32(m)
    return header.tobytes() + xy.tobytes() + ",".join(names).encode()


def _tracking(data):
    m = int(np.frombuffer(data[0:4], dtype=np.int32)[0])
    xy = np.frombuffer(data[4:4 + 16 * m], dtype=np.float64).copy().reshape(m, 2)
    text = data[4 + 16 * m:].decode()
    players = text.split(",") if m > 0 else []
    return players, xy


def _f32(data):
    return np.frombuffer(data, dtype=np.float32).copy()


def run_video(view: str, frames, helmets, locations, simmats, teamvecs, trackings):
    """Steps 3-5 over the frames (all lists in frame order); the submission rows."""
    state = kt.VideoState(view)
    # The first frame of the window (frame 1 for a whole video): the state counts its first 5 frames from here.
    if len(frames) > 0:
        state.start_frame = frames[0]
    for r in range(len(frames)):
        h = _f32(helmets[r]).reshape(-1, 7)
        n = h.shape[0]
        players, xy = _tracking(trackings[r])
        hs = kt.Helmets(h[:, 0].copy(), h[:, 1].copy(), h[:, 2].copy(), h[:, 3].copy(), h[:, 4].copy(), h[:, 5].copy(),
                        h[:, 6].copy(), _f32(locations[r]).reshape(n, 2), _f32(teamvecs[r]).reshape(n, 128), np.zeros(n))
        try:
            state.add_frame(frames[r], hs, _f32(simmats[r]).reshape(n, n), players, xy)
        except ValueError as error:
            raise ValueError(f"frame {frames[r]} (window {frames[0]}-{frames[len(frames) - 1]}), step {state.step} / "
                             f"{state.tracker.step}: {error}")
        except IndexError as error:
            raise IndexError(f"frame {frames[r]} (window {frames[0]}-{frames[len(frames) - 1]}), step {state.step} / "
                             f"{state.tracker.step}: {error}")
    return state.finish()


def assign_video(state):
    """Steps 3-5 of one video: the submission rows (frame, left, width, top, height, label) as text, one per line."""
    rows = state.rows
    fnos = rows.fno
    order = sorted(range(len(fnos)), key=lambda i: int(fnos[i]))
    frames = [int(fnos[i]) for i in order]
    helmets = [rows.helmets[i] for i in order]
    locations = [rows.location[i] for i in order]
    simmats = [rows.simmat[i] for i in order]
    teamvecs = [rows.teamvec[i] for i in order]
    trackings = [rows.tracking[i] for i in order]
    view = rows.view[0]
    out = []
    for row in run_video(view, frames, helmets, locations, simmats, teamvecs, trackings):
        out.append(f"{row[0]},{row[1]},{row[2]},{row[3]},{row[4]},{row[5]}")
    return "\n".join(out)


def pack_one(data):
    """The first part of a pack (milestone M5, one part per detector of the ensemble): int32 length, then the bytes."""
    header = np.zeros(1, dtype=np.int32)
    header[0] = np.int32(len(data))
    return header.tobytes() + data


def pack_add(packed, data):
    """The pack with one more part (pack_one)."""
    return packed + pack_one(data)


def _unpack(packed):
    parts = []
    offset = 0
    while offset < len(packed):
        n = int(np.frombuffer(packed[offset:offset + 4], dtype=np.int32)[0])
        parts.append(packed[offset + 4:offset + 4 + n])
        offset += 4 + n
    return parts


def run_ensemble(view: str, frames, helmets, locations, simmats, teamvecs, trackings):
    """Steps 3-5 of the ensemble (kaggle_tracking.EnsembleState) over the frames (all lists in frame order); helmets,
    locations, simmats and teamvecs are packs (pack_one, pack_add) with one part per detector. The submission rows."""
    count = len(_unpack(helmets[0])) if len(frames) > 0 else 1
    state = kt.EnsembleState(view, count)
    if len(frames) > 0:
        state.set_start_frame(frames[0])
    for r in range(len(frames)):
        h_parts = _unpack(helmets[r])
        l_parts = _unpack(locations[r])
        s_parts = _unpack(simmats[r])
        t_parts = _unpack(teamvecs[r])
        players, xy = _tracking(trackings[r])
        hs = []
        sims = []
        for m in range(count):
            h = _f32(h_parts[m]).reshape(-1, 7)
            n = h.shape[0]
            hs.append(kt.Helmets(h[:, 0].copy(), h[:, 1].copy(), h[:, 2].copy(), h[:, 3].copy(), h[:, 4].copy(),
                                 h[:, 5].copy(), h[:, 6].copy(), _f32(l_parts[m]).reshape(n, 2),
                                 _f32(t_parts[m]).reshape(n, 128), np.zeros(n)))
            sims.append(_f32(s_parts[m]).reshape(n, n))
        try:
            state.add_frame(frames[r], hs, sims, players, xy)
        except ValueError as error:
            raise ValueError(f"frame {frames[r]} (window {frames[0]}-{frames[len(frames) - 1]}): {error}")
        except IndexError as error:
            raise IndexError(f"frame {frames[r]} (window {frames[0]}-{frames[len(frames) - 1]}): {error}")
    return state.finish()


def assign_ensemble(state):
    """assign_video for the ensemble: helmets, location, simmat and teamvec are packs with one part per detector."""
    rows = state.rows
    fnos = rows.fno
    order = sorted(range(len(fnos)), key=lambda i: int(fnos[i]))
    frames = [int(fnos[i]) for i in order]
    helmets = [rows.helmets[i] for i in order]
    locations = [rows.location[i] for i in order]
    simmats = [rows.simmat[i] for i in order]
    teamvecs = [rows.teamvec[i] for i in order]
    trackings = [rows.tracking[i] for i in order]
    view = rows.view[0]
    out = []
    for row in run_ensemble(view, frames, helmets, locations, simmats, teamvecs, trackings):
        out.append(f"{row[0]},{row[1]},{row[2]},{row[3]},{row[4]},{row[5]}")
    return "\n".join(out)


def collect_window(state):
    """The rows of a window of assign_ensemble as one value, in frame order: a pack (pack_one) with the view, the frame numbers (int64), and
    helmets, location, simmat, teamvec and tracking of each frame. Aggregate UDFs exist only as INLINE; with this one,
    assign_window does the work of assign_ensemble as a scalar UDF, which has all three executions."""
    rows = state.rows
    fnos = rows.fno
    order = sorted(range(len(fnos)), key=lambda i: int(fnos[i]))
    numbers = np.zeros(len(order), dtype=np.int64)
    for r in range(len(order)):
        numbers[r] = int(fnos[order[r]])
    parts = [rows.view[0].encode(), numbers.tobytes()]
    for i in order:
        parts.append(rows.helmets[i])
        parts.append(rows.location[i])
        parts.append(rows.simmat[i])
        parts.append(rows.teamvec[i])
        parts.append(rows.tracking[i])
    # The fork of Codon has no bytes.join.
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


def assign_window(window):
    """assign_ensemble on the rows that collect_window packed."""
    parts = _unpack(window)
    view = parts[0].decode()
    frames = [int(number) for number in np.frombuffer(parts[1], dtype=np.int64)]
    count = len(frames)
    helmets = [parts[2 + 5 * r] for r in range(count)]
    locations = [parts[3 + 5 * r] for r in range(count)]
    simmats = [parts[4 + 5 * r] for r in range(count)]
    teamvecs = [parts[5 + 5 * r] for r in range(count)]
    trackings = [parts[6 + 5 * r] for r in range(count)]
    out = []
    for row in run_ensemble(view, frames, helmets, locations, simmats, teamvecs, trackings):
        out.append(f"{row[0]},{row[1]},{row[2]},{row[3]},{row[4]},{row[5]}")
    return "\n".join(out)


_HEX = "0123456789abcdef"


def hex_bytes(data):
    """The bytes as lowercase hex (M4_DUMP_INPUTS: the inputs of steps 3-5 as text for the CSV file sink)."""
    values = np.frombuffer(data, dtype=np.uint8)
    out = []
    for i in range(len(values)):
        v = int(values[i])
        out.append(_HEX[v >> 4])
        out.append(_HEX[v & 15])
    return "".join(out)


def explode_submission(text):
    """One row (frame, label, left, width, top, height) per line of assign_video."""
    for line in text.split("\n"):
        if len(line) == 0:
            continue
        parts = line.split(",")
        yield int(parts[0]), parts[5], int(parts[1]), int(parts[2]), int(parts[3]), int(parts[4])


def frame_boxes(text, start, end, warm):
    """One row (frame, boxes) per frame that a steps window keeps: frames start + warm - 100000 to end - 100000 (exclusive) on the
    frame axis (ts = fno + 100000), at least frame 1. boxes holds "label,left,top,width,height;" per box of assign_video's
    result, empty for a frame without boxes, so that every frame of the video gets a row (for draw_boxes)."""
    boxes = {}
    for line in text.split("\n"):
        if len(line) == 0:
            continue
        parts = line.split(",")
        frame = int(parts[0])
        boxes[frame] = boxes.get(frame, "") + parts[5] + "," + parts[1] + "," + parts[3] + "," + parts[2] + "," + parts[4] + ";"
    first = int(start) + int(warm) - 100000
    if first < 1:
        first = 1
    for frame in range(first, int(end) - 100000):
        yield frame, boxes.get(frame, "")


# 5 x 7 glyphs of the characters in player labels (H, V, digits); one string of 7 rows per character, "#" for a set pixel.
_GLYPHS = {
    "H": "#...##...##...#######...##...##...#",
    "V": "#...##...##...##...##...#.#.#...#..",
    "0": ".###.#...##..###.#.###..##...#.###.",
    "1": "..#...##....#....#....#....#...###.",
    "2": ".###.#...#....#...#...#...#...#####",
    "3": "####." "....#" "...#." "..##." "....#" "#...#" ".###.",
    "4": "...#...##..#.#.#..#.#####...#....#.",
    "5": "######....####.....#....##...#.###.",
    "6": "..##..#...#....####.#...##...#.###.",
    "7": "#####....#...#...#...#....#....#...",
    "8": ".###.#...##...#.###.#...##...#.###.",
    "9": ".###.#...##...#.####....#...#..##..",
}


def draw_boxes(image, boxes, width, height):
    """The frame (RGB24, width x height) with the boxes of frame_boxes drawn in: a rectangle and the label above it, orange for
    the home team (H...), light blue for the visitors (V...)."""
    img = np.frombuffer(image, dtype=np.uint8).reshape((int(height), int(width), 3)).copy()
    h = int(height)
    w = int(width)
    for entry in boxes.split(";"):
        if len(entry) == 0:
            continue
        parts = entry.split(",")
        label = parts[0]
        left = int(parts[1])
        top = int(parts[2])
        bw = int(parts[3])
        bh = int(parts[4])
        home = label.startswith("H")
        r = np.uint8(255) if home else np.uint8(90)
        g = np.uint8(150) if home else np.uint8(200)
        b = np.uint8(30) if home else np.uint8(255)
        x0 = max(left - 1, 0)
        y0 = max(top - 1, 0)
        x1 = min(left + bw, w - 1)
        y1 = min(top + bh, h - 1)
        for t in range(2):
            for x in range(x0, x1 + 1):
                for y in (max(y0 - t, 0), min(y1 + t, h - 1)):
                    img[y, x, 0] = r
                    img[y, x, 1] = g
                    img[y, x, 2] = b
            for y in range(y0, y1 + 1):
                for x in (max(x0 - t, 0), min(x1 + t, w - 1)):
                    img[y, x, 0] = r
                    img[y, x, 1] = g
                    img[y, x, 2] = b
        # The label above the box: 5 x 7 glyphs, 1 pixel apart, on a dark background.
        tx = x0
        ty = y0 - 10
        if ty < 0:
            ty = y1 + 3
        for y in range(max(ty - 1, 0), min(ty + 8, h)):
            for x in range(max(tx - 1, 0), min(tx + 6 * len(label), w)):
                img[y, x, 0] = np.uint8(int(img[y, x, 0]) // 4)
                img[y, x, 1] = np.uint8(int(img[y, x, 1]) // 4)
                img[y, x, 2] = np.uint8(int(img[y, x, 2]) // 4)
        for k in range(len(label)):
            glyph = _GLYPHS.get(label[k], "")
            for i in range(len(glyph)):
                if glyph[i] == "#":
                    x = tx + 6 * k + i % 5
                    y = ty + i // 5
                    if 0 <= x < w and 0 <= y < h:
                        img[y, x, 0] = r
                        img[y, x, 1] = g
                        img[y, x, 2] = b
    return img.tobytes()
