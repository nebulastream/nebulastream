# /// script
# requires-python = "==3.9.*"
# dependencies = ["tensorflow-cpu==2.10.1", "numpy==1.23.5", "pandas==1.3.5", "scipy==1.9.3", "opencv-python-headless==4.6.0.66", "matplotlib==3.5.3", "pyyaml", "absl-py", "tensorflow-addons==0.19.0", "tqdm"]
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

"""Milestone M4 reference: K_mat's notebook, unchanged, in single-model mode (kmat_loader.py), for several training videos
in one process (the models load once). run_val sets the seeds before each video, so a video gives the same submission
as kmat_reference.py. Writes OUT_DIR/kmat_single_<GAME_PLAY>_<VIEW>.csv and skips videos whose file exists. Run each
process in its own directory (run_val writes submission.csv to the working directory). Limit the threads with
TF_NUM_INTRAOP_THREADS and TF_NUM_INTEROP_THREADS.
Usage: uv run kmat_reference_batch.py OUT_DIR GAME_PLAY_VIEW [...]   (e.g. 57583_000082_Endzone)"""

import os
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kmat_loader import KAGGLE, load_notebook  # noqa: E402

out_dir = sys.argv[1]
videos = sys.argv[2:]
os.makedirs(out_dir, exist_ok=True)
nb = load_notebook(f"{os.getcwd()}/kmat_notebook.py")
nfl = nb.build_val_model()
for video in videos:
    game_play, view = video.rsplit("_", 1)
    target = f"{out_dir}/kmat_single_{game_play}_{view}.csv"
    if os.path.exists(target):
        continue
    started = time.time()
    nb.run_val(nfl, game_play, view)
    shutil.move("submission.csv", target)
    print(f"{game_play} {view}: {time.time() - started:.1f} s", flush=True)
