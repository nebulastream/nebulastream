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

"""K_mat's inference notebook (kmat2019/nfl-1stplace-inference), unchanged, in single-model mode (ENSEMBLE = False): its
definition cells run from the notebook file, with only the paths replaced; the run flags are set here. Writes K_mat's
submission for one training video to /data-ssd/lukas/kaggle-nfl/m2/kmat_single_<GAME_PLAY>_<VIEW>.csv.
Usage: uv run kmat_reference.py [GAME_PLAY VIEW]"""
import json, sys, time
NB = "/data-ssd/lukas/kaggle-nfl/notebook/nfl-1stplace-inference.ipynb"
cells = [ "".join(c["source"]) for c in json.load(open(NB))["cells"] if c["cell_type"] == "code"]
g = {"__name__": "__kmat__"}
src = "\n\n".join(cells[0:5])  # the definition cells; the last code cell is the demo run
src = src.replace("SRC_PATH = '../input/nfl2solution'", "SRC_PATH = '/data-ssd/lukas/kaggle-nfl/weights'")
src = src.replace('"../input/nfl-health-and-safety-helmet-assignment/train/"', '"/data-ssd/lukas/kaggle-nfl/competition/train/"')
src = src.replace("BASE_DIR = '../input/nfl-health-and-safety-helmet-assignment'", "BASE_DIR = '/data-ssd/lukas/kaggle-nfl/competition'")
# AutoGraph converts `if` on tensors from the source code, so the cells must come from a real file.
import importlib.util
with open("/data-ssd/lukas/kaggle-nfl/m2/kmat_notebook.py", "w") as f:
    f.write(src)
spec = importlib.util.spec_from_file_location("kmat_notebook", "/data-ssd/lukas/kaggle-nfl/m2/kmat_notebook.py")
module = importlib.util.module_from_spec(spec)
sys.modules["kmat_notebook"] = module
spec.loader.exec_module(module)
g = module.__dict__
g.update({"ENSEMBLE": False, "DRAW_PREREGI": False, "DRAW_REGI": False, "DRAW_BBOX": False, "VIEW_FREQUENCY": 1e7, "DEBUG": True})
t = time.time()
nfl = g["build_val_model"]()
print("models loaded in", round(time.time() - t, 1), "s, detectors:", nfl.num_det_models)

game_play, view = (sys.argv[1], sys.argv[2]) if len(sys.argv) > 2 else ("57583_000082", "Endzone")
t = time.time()
g["run_val"](nfl, game_play, view)
print(f"{game_play} {view}: {time.time() - t:.1f} s")
import shutil
shutil.move("submission.csv", f"/data-ssd/lukas/kaggle-nfl/m2/kmat_single_{game_play}_{view}.csv")
