# /// script
# requires-python = "==3.9.*"
# dependencies = ["pandas==1.3.5", "numpy==1.21.6", "scikit-learn==1.0.2"]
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

"""Scores several submission sets per video and over all videos, with the competition's NFLAssignmentScorer (loaded from
the getting-started notebook, as score_submission.py). A set is NAME=GLOB, one submission file per video. Writes one CSV
row per set and video (and video "ALL" over the videos that every set has): set, video, rows, weighted (impacts × 1000),
unweighted.
Usage: uv run score_videos.py SCORER_NOTEBOOK TRAIN_LABELS.csv OUT.csv NAME=GLOB [...]"""

import csv
import glob
import json
import sys

import pandas as pd

notebook, labels_csv, out = sys.argv[1:4]
sets = dict(arg.split("=", 1) for arg in sys.argv[4:])
cells = ["".join(cell["source"]) for cell in json.load(open(notebook))["cells"] if cell["cell_type"] == "code"]
namespace = {}
exec(compile(next(c for c in cells if "class NFLAssignmentScorer" in c), "NFLAssignmentScorer", "exec"), namespace)
Scorer = namespace["NFLAssignmentScorer"]

labels = pd.read_csv(labels_csv)
labels["video"] = labels["video_frame"].str.rsplit("_", n=1).str[0]


def video_of(submission):
    return submission["video_frame"].str.rsplit("_", n=1).str[0]


def score(submission, videos):
    subset = labels[labels["video"].isin(videos)].drop(columns="video")
    return Scorer(subset).score(submission), Scorer(subset, impact_weight=1).score(submission)


loaded = {}
for name, pattern in sets.items():
    frames = [pd.read_csv(path) for path in sorted(glob.glob(pattern))]
    frames = [f for f in frames if len(f)]
    loaded[name] = pd.concat(frames, ignore_index=True)
common = set.intersection(*(set(video_of(s).unique()) for s in loaded.values()))

with open(out, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["set", "video", "rows", "weighted", "unweighted"])
    for name, submission in loaded.items():
        videos = video_of(submission)
        for video in sorted(videos.unique()):
            part = submission[videos == video].reset_index(drop=True)
            weighted, unweighted = score(part, [video])
            writer.writerow([name, video, len(part), f"{weighted:.4f}", f"{unweighted:.4f}"])
        part = submission[videos.isin(common)].reset_index(drop=True)
        weighted, unweighted = score(part, sorted(common))
        writer.writerow([name, "ALL", len(part), f"{weighted:.4f}", f"{unweighted:.4f}"])
        print(f"{name}: {len(common)} common videos, weighted {weighted:.4f}, unweighted {unweighted:.4f}", flush=True)
