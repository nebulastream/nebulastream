# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""UDFs of the NFL helmet assignment pipeline in NES (see ../PLAN.md). Milestone M1: the tracking position of every player in
every frame, as K_mat's notebook computes it (cells 3 and 4)."""

FPS = 59.94
SNAP_FRAME = 10


def _days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's algorithm)."""
    y = year - 1 if month <= 2 else year
    era = (y if y >= 0 else y - 399) // 400
    yoe = y - era * 400
    mp = (month + 9) % 12
    doy = (153 * mp + 2) // 5 + day - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def iso_ms(time):
    """Epoch milliseconds of a UTC time like 2018-09-14T00:23:45.500Z."""
    year = int(time[0:4])
    month = int(time[5:7])
    day = int(time[8:10])
    hour = int(time[11:13])
    minute = int(time[14:16])
    second = int(time[17:19])
    millis = 0
    if len(time) > 19 and time[19] == ".":
        digits = time[20:23]
        millis = int(digits) * (10 ** (3 - len(digits)))
    return ((_days_from_civil(year, month, day) * 24 + hour) * 60 + minute) * 60000 + second * 1000 + millis


def _round_half_even(value: float) -> int:
    """numpy.round / pandas round: halves go to the even neighbour."""
    lower = float(int(value // 1.0))
    diff = value - lower
    if diff > 0.5:
        return int(lower) + 1
    if diff < 0.5:
        return int(lower)
    return int(lower) + 1 if int(lower) % 2 != 0 else int(lower)


# Frames and tracking rows share one time axis in frame units, shifted so that it is never negative (time fields are
# unsigned, and the tracking starts before the video).
FRAME_AXIS_OFFSET = 100000


def est_frame(t_ms, snap_ms):
    """The estimated video frame of a tracking row: ((time - snap) / 1000 * fps + 10).round(), as notebook cell 3."""
    snap_offset = float(t_ms - snap_ms) / 1000.0
    return _round_half_even((snap_offset * FPS) + float(SNAP_FRAME))


def frame_axis(t_ms, snap_ms):
    """est_frame on the shared frame axis."""
    return est_frame(t_ms, snap_ms) + FRAME_AXIS_OFFSET


def player_key(play, player):
    """The join key of a player in a play."""
    return f"{play}:{player}"


def player_key_loop(play, player, loop):
    """The join key of a player in a play, in loop `loop` of a video concatenated from the original (M4_VIDEO_PERIOD)."""
    return f"{play}:{player}:{loop}"


def _interpolate(frame: int, prev_frame: int, prev_value: float, next_frame: int, next_value: float) -> int:
    """The position at `frame` between a player's tracking row at est_frame prev_frame <= frame and the player's next row,
    with the formula of notebook cell 4, in mm (round(value * 1000)). After the player's last row (frame >= next_frame)
    the notebook gives that row a next row that is a copy of itself one frame later (shift(-1).interpolate() and
    next_est_frame += 1), so the position stays the last one."""
    if frame >= next_frame:
        prev_frame = next_frame
        prev_value = next_value
        next_frame = next_frame + 1
    f = float(frame)
    ef = float(prev_frame)
    nef = float(next_frame)
    w_1 = prev_value * ((nef - f) / (nef - ef))
    w_2 = next_value * ((f - ef) / (nef - ef))
    return _round_half_even((w_1 + w_2) * 1000.0)


def interpolate_mm(frame, prev_frame, prev_value, next_frame, next_value):
    """One coordinate of a player in a frame, in mm (see _interpolate)."""
    return _interpolate(int(frame), int(prev_frame), prev_value, int(next_frame), next_value)
