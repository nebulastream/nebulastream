# /// script
# requires-python = "==3.12.*"
# dependencies = ["numpy==2.2.6", "scipy==1.15.3", "openvino==2025.3.0"]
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

"""Milestone M3 experiment: the port of steps 3-5 (udfs/kaggle_tracking.py, CPython) with the ICP iterations of the
Sinkhorn model (export_sinkhorn_icp.py) in OpenVINO, the version of NES; the final hard assignment of every trial, the
choice of the trial and the drop passes stay in the port. Per epsilon: the labels of each frame before the reassignment
against K_mat's (the recording), the submission (CSV for score_submission.py), and the seconds of steps 3-5, of the
registration and of the model calls.
Usage: uv run sinkhorn_m3.py RECORD.npz MODEL_DIR GAME_PLAY OUT_PREFIX EPSILON..."""

import os
import sys
import time

import numpy as np
import openvino as ov

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_tracking as kt  # noqa: E402

record_path, model_dir, game_play, out_prefix = sys.argv[1:5]
epsilons = [float(e) for e in sys.argv[5:]]
record = np.load(record_path)
view = str(record["view"])
model = ov.Core().compile_model(ov.convert_model(model_dir), "CPU")
request = model.create_infer_request()
outputs = {name: next(o for o in model.outputs if any(n.startswith(name) for n in o.get_names()))
           for name in ("k", "rz", "tx", "ty")}
setting = {"epsilon": 0.0, "model_seconds": 0.0, "calls": 0}


def icp_fitting_sinkhorn(targets, sources, conf_mask, cost2, l2_penalty, num_iter, k, rz, tx, ty, num_harddrop,
                         num_softdrop):
    """kt.icp_fitting with the iterations in the model: his pad columns become the dustbin column (capacity drop_iter,
    free for the least confident sources, cost 1 for the others)."""
    num_sources = sources.shape[1]
    num_lessconf = int(np.sum(~conf_mask))
    drop_iter = min(num_lessconf, num_harddrop + num_softdrop)
    drop_cost = np.ones(num_sources, dtype=np.float32)
    drop_cost[num_sources - min(num_sources, num_lessconf):] = 0.0
    started = time.time()
    result = request.infer({"targets": targets, "sources": sources, "drop_cost": drop_cost,
                            "dustbin": np.float32(drop_iter), "k": k, "rz": rz, "tx": tx, "ty": ty,
                            "l2_penalty": l2_penalty, "epsilon": np.float32(setting["epsilon"])})
    setting["model_seconds"] += time.time() - started
    setting["calls"] += 1
    fitted = [np.asarray(result[outputs[name]], dtype=np.float32) for name in ("k", "rz", "tx", "ty")]
    return kt.icp_final(targets, sources, conf_mask, cost2, *fitted, num_harddrop, num_softdrop)


kt.icp_fitting = icp_fitting_sinkhorn
frames = [int(f) for f in record["frames"]]
for epsilon in epsilons:
    setting.update(epsilon=epsilon, model_seconds=0.0, calls=0)
    state = kt.VideoState(view)
    same = 0
    failed = None
    for frame in frames:
        f = f"f{frame}"
        columns = [record[f"{f}_{c}"].copy() for c in ("top", "left", "height", "width", "conf", "bottom", "right")]
        n = len(columns[4])
        helmets = kt.Helmets(*columns, record[f"{f}_location"].reshape(n, 2), record[f"{f}_teamvec"].reshape(n, 128),
                             np.zeros(n))
        try:
            state.add_frame(frame, helmets, record[f"{f}_simmat"].reshape(n, n),
                            [str(p) for p in record[f"{f}_players"]], record[f"{f}_xy"])
        except (ValueError, IndexError) as error:
            failed = f"frame {frame}: {error}"
            break
        same += state.pre_reassign[frame] == [str(p) for p in record[f"{f}_labels"]]
    if failed:
        print(f"epsilon {epsilon}: failed at {failed}")
        continue
    rows = state.finish()
    path = f"{out_prefix}_eps{epsilon}.csv"
    with open(path, "w") as out:
        out.write("video_frame,left,width,top,height,label\n")
        for frame, left, width, top, height, label in rows:
            out.write(f"{game_play}_{view}_{frame},{left},{width},{top},{height},{label}\n")
    print(f"epsilon {epsilon}: frames equal to K_mat {same} of {len(frames)}, {len(rows)} rows; steps 3-5 "
          f"{state.total_seconds:.1f} s, registration {state.register_seconds:.1f} s, model {setting['model_seconds']:.1f} s "
          f"in {setting['calls']} calls -> {path}", flush=True)
