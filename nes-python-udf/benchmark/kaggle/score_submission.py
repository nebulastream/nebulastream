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

"""Scores a submission of the NFL helmet assignment competition (video_frame,label,left,width,top,height) on the training
labels, with the competition's NFLAssignmentScorer, which this script loads unchanged from the getting-started notebook
(robikscube/nfl-helmet-assignment-getting-started-guide, `kaggle kernels pull`). Only the videos of the submission count.
Prints the weighted score (impacts × 1000, as the leaderboard) and the unweighted one.
Usage: uv run score_submission.py SCORER_NOTEBOOK TRAIN_LABELS.csv SUBMISSION.csv [...]"""

import json
import sys

import pandas as pd

notebook, labels_csv, submissions = sys.argv[1], sys.argv[2], sys.argv[3:]
cells = ["".join(cell["source"]) for cell in json.load(open(notebook))["cells"] if cell["cell_type"] == "code"]
scorer_cell = next(cell for cell in cells if "class NFLAssignmentScorer" in cell)
namespace = {}
exec(compile(scorer_cell, "NFLAssignmentScorer", "exec"), namespace)
NFLAssignmentScorer = namespace["NFLAssignmentScorer"]

labels = pd.read_csv(labels_csv)
submission = pd.concat([pd.read_csv(path) for path in submissions], ignore_index=True)
videos = submission["video_frame"].str.rsplit("_", n=1).str[0].unique()
labels = labels[labels["video_frame"].str.rsplit("_", n=1).str[0].isin(videos)]
weighted = NFLAssignmentScorer(labels).score(submission)
unweighted = NFLAssignmentScorer(labels, impact_weight=1).score(submission)
print(f"videos: {len(videos)}  score (impacts x1000): {weighted:.4f}  score (unweighted): {unweighted:.4f}")
