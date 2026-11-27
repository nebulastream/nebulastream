# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Loads the definition cells of K_mat's inference notebook (kmat2019/nfl-1stplace-inference) as a module, with only the
paths replaced, in single-model mode (ENSEMBLE = False). The cells are written to a real file, because AutoGraph converts
`if` on tensors from the source code."""

import importlib.util
import json
import sys

KAGGLE = "/data-ssd/lukas/kaggle-nfl"
NOTEBOOK = f"{KAGGLE}/notebook/nfl-1stplace-inference.ipynb"


def load_notebook(module_path=f"{KAGGLE}/m2/kmat_notebook.py"):
    cells = ["".join(c["source"]) for c in json.load(open(NOTEBOOK))["cells"] if c["cell_type"] == "code"]
    src = "\n\n".join(cells[0:5])  # the definition cells; the last code cell is the demo run
    src = src.replace("SRC_PATH = '../input/nfl2solution'", f"SRC_PATH = '{KAGGLE}/weights'")
    src = src.replace('"../input/nfl-health-and-safety-helmet-assignment/train/"', f'"{KAGGLE}/competition/train/"')
    src = src.replace("BASE_DIR = '../input/nfl-health-and-safety-helmet-assignment'", f"BASE_DIR = '{KAGGLE}/competition'")
    with open(module_path, "w") as f:
        f.write(src)
    spec = importlib.util.spec_from_file_location("kmat_notebook", module_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["kmat_notebook"] = module
    spec.loader.exec_module(module)
    module.__dict__.update({"ENSEMBLE": False, "DRAW_PREREGI": False, "DRAW_REGI": False, "DRAW_BBOX": False,
                            "VIEW_FREQUENCY": 1e7, "DEBUG": True})
    return module
