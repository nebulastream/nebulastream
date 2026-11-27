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

"""Milestone M3: the reference for the port of steps 3-5 (registration, tracking, reassignment). Runs K_mat's notebook code
(single-model mode, kmat_loader.py) on one training video with two changes: tf.random.uniform and tf.random.normal in his
ICP module draw from udfs/kaggle_random.py (seed 111), so that the port can draw the same numbers, and make_icp_inputs
runs eagerly (without its tf.function), so that the draws come in program order. Records per frame what
steps 3-5 get from the models and what they give:

- inputs: the helmets of the detector (run_detection_ensemble_batch), the outputs of the mapper (location, simmat,
  teamvec), and the play's interpolated tracking (tr_tracking, the result of milestone M1);
- per frame: the arguments of Tracker_2_w_feature.predict_and_add (labels before the reassignment, boxes, ...);
- the submission after the reassignment.

Writes /data-ssd/lukas/kaggle-nfl/m3/record_<GAME_PLAY>_<VIEW>.pkl and kmat_m3random_<GAME_PLAY>_<VIEW>.csv.
Usage: uv run record_m3.py [GAME_PLAY VIEW]"""

import os
import pickle
import sys
import time

import numpy as np

from kmat_loader import KAGGLE, load_notebook

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
from kaggle_random import Stream  # noqa: E402

game_play, view = (sys.argv[1], sys.argv[2]) if len(sys.argv) > 2 else ("57583_000082", "Endzone")
out_dir = f"{KAGGLE}/m3"
os.makedirs(out_dir, exist_ok=True)

nb = load_notebook(f"{out_dir}/kmat_notebook.py")
tf = nb.tf
icp = sys.modules["model.ICP_tf_team_batch"]
stream = Stream(111)
draws = []  # (kind, count) per call, to check the order in the port


def _broadcast(value, shape):
    return np.broadcast_to(np.asarray(value, dtype=np.float32), shape).reshape(-1)


class _Random:
    """tf.random for the ICP module: uniform and normal from the stream, in program order."""

    def uniform(self, shape, minval=0.0, maxval=1.0, dtype=tf.float32, **_):
        shape = tuple(int(s) for s in np.asarray(shape).reshape(-1))
        count = int(np.prod(shape)) if shape else 1
        draws.append(("uniform", count))
        values = stream.uniform(count, _broadcast(minval, shape), _broadcast(maxval, shape))
        return tf.constant(values.reshape(shape), dtype)

    def normal(self, shape, mean=0.0, stddev=1.0, dtype=tf.float32, **_):
        shape = tuple(int(s) for s in np.asarray(shape).reshape(-1))
        count = int(np.prod(shape)) if shape else 1
        draws.append(("normal", count))
        values = stream.normal(count, _broadcast(mean, shape), _broadcast(stddev, shape))
        return tf.constant(values.reshape(shape), dtype)


class _TfWithRandom:
    """The tf module, except tf.random."""

    random = _Random()

    def __getattr__(self, name):
        return getattr(tf, name)


icp.tf = _TfWithRandom()
# make_icp_inputs is a tf.function: its random calls would become constants of the traced graph. The undecorated function
# runs the same ops eagerly, in program order (random_circle_search is a plain function).
eager_make_icp_inputs = icp.make_icp_inputs.python_function
icp.make_icp_inputs = eager_make_icp_inputs
nb.make_icp_inputs = eager_make_icp_inputs

nfl = nb.build_val_model()
frames = {}


def frame_record(frame):
    return frames.setdefault(int(frame), {})


detect = nfl.run_detection_ensemble_batch


def recording_detect(list_img, frame, view, game_play):
    helmets, boxes = detect(list_img, frame=frame, view=view, game_play=game_play)
    frame_record(frame[0])["helmets"] = helmets[0][0].copy()
    return helmets, boxes


nfl.run_detection_ensemble_batch = recording_detect
mapper = nfl.mapper
current = {"frame": None}


def recording_mapper(img, tlbr_boxes):
    locations, simmats, features = mapper(img, tlbr_boxes)
    record = frame_record(current["frame"])
    record["location"] = locations[0].numpy()
    record["simmat"] = simmats[0].numpy()
    record["teamvec"] = features[0].numpy()
    return locations, simmats, features


nfl.mapper = recording_mapper
mapping = nfl.run_mapping_ensemble


def recording_mapping(img, tlbr_boxes, list_current_frame_helmets, *args):
    current["frame"] = int(list_current_frame_helmets[0]["frame"].iloc[0])
    return mapping(img, tlbr_boxes, list_current_frame_helmets, *args)


nfl.run_mapping_ensemble = recording_mapping
tracker_add = nb.Tracker_2_w_feature.predict_and_add


def recording_add(self, game_play, view, frame, assigned_player, current_boxes, locations, icp_errors, player_feature,
                  weight=1.0, conf=None):
    frame_record(frame)["tracker_add"] = {
        "assigned_player": np.array(assigned_player), "current_boxes": np.array(current_boxes),
        "locations": np.array(locations), "icp_errors": np.array(icp_errors), "player_feature": np.array(player_feature),
        "weight": np.array(weight), "conf": np.array(conf), "draws_so_far": len(draws)}
    return tracker_add(self, game_play, view, frame, assigned_player, current_boxes, locations, icp_errors,
                       player_feature, weight=weight, conf=conf)


nb.Tracker_2_w_feature.predict_and_add = recording_add

start = time.time()
submission = nb.run_val(nfl, game_play, view)
seconds = time.time() - start
tracking = nb.tr_tracking[nb.tr_tracking["game_play"] == game_play].copy()
with open(f"{out_dir}/record_{game_play}_{view}.pkl", "wb") as f:
    pickle.dump({"game_play": game_play, "view": view, "frames": frames, "tracking": tracking, "draws": draws,
                 "submission": submission, "seconds": seconds}, f)
submission.to_csv(f"{out_dir}/kmat_m3random_{game_play}_{view}.csv", index=False)
os.remove("submission.csv")
print(f"{game_play} {view}: {len(frames)} frames, {len(draws)} random calls, {seconds:.0f} s")
