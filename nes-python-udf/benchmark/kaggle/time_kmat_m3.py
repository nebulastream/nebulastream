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

"""Milestone M3, timing: K_mat's code for steps 3-5 (his notebook loop, TensorFlow ICP, pandas tracker) on a recording of
record_m3.py, with the changes of record_m3.py (random numbers from udfs/kaggle_random.py, make_icp_inputs eager). The
detector and the mapper return the recorded outputs, and the video is not read (a dummy frame), so the time is that of
steps 3-5. The submission must equal the recorded one (checked). Prints per round the seconds of the frame loop and the
reassignment, and of run_registration.
Usage: uv run time_kmat_m3.py RECORD.pkl [ROUNDS]"""

import os
import pickle
import sys
import time

import numpy as np

from kmat_loader import load_notebook

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
from kaggle_random import Stream  # noqa: E402

record = pickle.load(open(sys.argv[1], "rb"))
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 3
game_play, view = record["game_play"], record["view"]
nb = load_notebook("/data-ssd/lukas/kaggle-nfl/m3/kmat_notebook_timing.py")
tf = nb.tf
icp = sys.modules["model.ICP_tf_team_batch"]
state = {"stream": Stream(111)}


def _broadcast(value, shape):
    return np.broadcast_to(np.asarray(value, dtype=np.float32), shape).reshape(-1)


class _Random:
    def uniform(self, shape, minval=0.0, maxval=1.0, dtype=tf.float32, **_):
        shape = tuple(int(s) for s in np.asarray(shape).reshape(-1))
        count = int(np.prod(shape)) if shape else 1
        return tf.constant(state["stream"].uniform(count, _broadcast(minval, shape), _broadcast(maxval, shape))
                           .reshape(shape), dtype)

    def normal(self, shape, mean=0.0, stddev=1.0, dtype=tf.float32, **_):
        shape = tuple(int(s) for s in np.asarray(shape).reshape(-1))
        count = int(np.prod(shape)) if shape else 1
        return tf.constant(state["stream"].normal(count, _broadcast(mean, shape), _broadcast(stddev, shape))
                           .reshape(shape), dtype)


class _TfWithRandom:
    random = _Random()

    def __getattr__(self, name):
        return getattr(tf, name)


icp.tf = _TfWithRandom()
eager_make_icp_inputs = icp.make_icp_inputs.python_function
icp.make_icp_inputs = eager_make_icp_inputs
nb.make_icp_inputs = eager_make_icp_inputs

nfl = nb.build_val_model()
frames = record["frames"]


class _NoVideo:
    """cv2.VideoCapture without decoding: a black frame (the models are replaced, the pixels are not used)."""

    def __init__(self, *_):
        self.image = np.zeros((720, 1280, 3), dtype=np.uint8)

    def read(self):
        return True, self.image


nb.cv2.VideoCapture = _NoVideo
nfl.preprocess_rgb = lambda array: None
current = {"frame": None}


def recorded_detection(list_img, frame, view, game_play):
    helmets = frames[int(frame[0])]["helmets"].copy()
    tlbr = tf.cast(helmets[["top", "left", "bottom", "right"]].values, tf.float32)
    return [[helmets]], [[tlbr]]


def recorded_mapping_call(img, tlbr_boxes):
    data = frames[current["frame"]]
    return [tf.constant(data["location"])], [tf.constant(data["simmat"])], [tf.constant(data["teamvec"])]


mapping = nfl.run_mapping_ensemble


def recorded_mapping(img, tlbr_boxes, list_current_frame_helmets, *args):
    current["frame"] = int(list_current_frame_helmets[0]["frame"].iloc[0])
    return mapping(img, tlbr_boxes, list_current_frame_helmets, *args)


nfl.run_detection_ensemble_batch = recorded_detection
nfl.mapper = recorded_mapping_call
nfl.run_mapping_ensemble = recorded_mapping
registration = nfl.run_registration
timer = {"register": 0.0}


def timed_registration(*args, **kwargs):
    started = time.time()
    try:
        return registration(*args, **kwargs)
    finally:
        timer["register"] += time.time() - started


nfl.run_registration = timed_registration
expected = record["submission"].reset_index(drop=True)
for r in range(rounds):
    state["stream"] = Stream(111)
    timer["register"] = 0.0
    started = time.time()
    submission = nb.run_val(nfl, game_play, view)
    seconds = time.time() - started
    same = submission.reset_index(drop=True).equals(expected)
    print(f"round {r}: steps 3-5 {seconds:.3f} s, run_registration {timer['register']:.3f} s, "
          f"submission equal to the recording: {same}", flush=True)
os.remove("submission.csv")
