# /// script
# requires-python = ">=3.12"
# dependencies = ["imageio-ffmpeg"]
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

"""Milestone M4 under long load: stitches training videos of the competition into one long input, LOOPS times, for
gen_m4_test.py with M4_STITCHED=OUT_DIR. A segment is one video in one loop; segments follow each other in the order of the
video list, the list repeated LOOPS times.

Writes to OUT_DIR:
- stitched.mp4: the videos concatenated (ffmpeg concat demuxer, streams copied; all training videos share codec, size and
  frame rate).
- segments.csv: seg, game_play, view, play, first (frame index in stitched.mp4), frames.
- frame_meta.csv: per frame of stitched.mp4: frame (index), fno = seg * SEGMENT_FRAMES + local frame (1-based), play, view.
  Each segment has its own block of SEGMENT_FRAMES on the frame axis: event time never goes back, the blocks of different
  segments do not overlap (also not the tracking around a video), and since SEGMENT_FRAMES is a multiple of the window
  advance (30, 60, 120), the steps windows of a segment align as in a run of that video alone.
- tracking.csv: per segment, in segment order, the play's tracking rows (from PREPARED_TRACKING_DIR, sorted by time) with
  the segment appended: play, player, time, x, y, event, seg. The times are moved to a synthetic timeline that rises over
  all segments: segment s starts at BASE + s hours (the play's first row), so event time never goes back and a segment's
  rows stay within one hour. The frame axis of a row only depends on its time relative to its play's snap, which moves
  with it.
Usage: uv run stitch_inputs.py KAGGLE_DIR OUT_DIR LOOPS [GAME_PLAY_VIEW ...]  (default: all training videos)"""

import csv
import datetime
import glob
import os
import subprocess
import sys

import imageio_ffmpeg

SEGMENT_FRAMES = 120000
BASE = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)

kaggle, out_dir, loops = sys.argv[1], sys.argv[2], int(sys.argv[3])
names = sys.argv[4:] or sorted(os.path.basename(p)[:-4] for p in glob.glob(f"{kaggle}/competition/train/*.mp4"))
os.makedirs(out_dir, exist_ok=True)
ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()

frames = {name: imageio_ffmpeg.count_frames_and_secs(f"{kaggle}/competition/train/{name}.mp4")[0] for name in names}
segments = []
first = 0
for loop in range(loops):
    for name in names:
        game_play, view = name.rsplit("_", 1)
        game_key, play_id = (int(part) for part in game_play.split("_"))
        segments.append((len(segments), game_play, view, game_key * 1000000 + play_id, first, frames[name]))
        first += frames[name]

with open(f"{out_dir}/concat.txt", "w") as f:
    for _, game_play, view, _, _, _ in segments:
        f.write(f"file '{kaggle}/competition/train/{game_play}_{view}.mp4'\n")
subprocess.run(
    [ffmpeg, "-y", "-loglevel", "error", "-f", "concat", "-safe", "0", "-i", f"{out_dir}/concat.txt", "-c", "copy",
     f"{out_dir}/stitched.mp4"],
    check=True)
total = imageio_ffmpeg.count_frames_and_secs(f"{out_dir}/stitched.mp4")[0]
if total != first:
    sys.exit(f"stitched.mp4 has {total} frames, the segments {first}")

with open(f"{out_dir}/segments.csv", "w", newline="") as f:
    csv.writer(f, lineterminator="\n").writerows(segments)
with open(f"{out_dir}/frame_meta.csv", "w", newline="") as f:
    writer = csv.writer(f, lineterminator="\n")
    for seg, _, view, play, start, count in segments:
        for local in range(1, count + 1):
            writer.writerow([start + local - 1, seg * SEGMENT_FRAMES + local, play, view])


def parse(time):
    return datetime.datetime.fromisoformat(time.replace("Z", "+00:00"))


tracking_rows = {}
with open(f"{out_dir}/tracking.csv", "w", newline="") as f:
    writer = csv.writer(f, lineterminator="\n")
    for seg, _, _, play, _, _ in segments:
        if play not in tracking_rows:
            tracking_rows[play] = list(csv.reader(open(f"{kaggle}/prepared/tracking/{play}.csv")))
        rows = tracking_rows[play]
        play_start = parse(rows[0][2])
        segment_start = BASE + datetime.timedelta(hours=seg)
        for row_play, player, time, x, y, event in rows:
            moved = segment_start + (parse(time) - play_start)
            writer.writerow([row_play, player, moved.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moved.microsecond // 1000:03d}Z", x, y,
                             event, seg])
print(f"{len(segments)} segments, {first} frames, {loops} loops -> {out_dir}")
