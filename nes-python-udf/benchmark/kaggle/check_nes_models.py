# /// script
# requires-python = "==3.9.*"
# dependencies = ["tensorflow-cpu==2.10.1", "numpy==1.23.5"]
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

"""Milestone M2: compares the result file of queries/M2Models.test (NES: Video source, MODEL_INFERENCE with OpenVINO, the
Codon UDFs of udfs/kaggle_detection.py) with TensorFlow, per recorded frame:
- hw and helmet size of stage 1, against the notebook's code on TensorFlow's det1 outputs (export_models.py);
- the helmets, against udfs/kaggle_detection.py (equal to TensorFlow, check_detection.py) on TensorFlow's det2 outputs;
- location, simmat and teamvec, against the TensorFlow mapper (the exported SavedModel) on the same frame, boxes and size.
Usage: uv run check_nes_models.py RESULT.csv TF_REFERENCE.npz MAPPER_SAVEDMODEL"""

import os
import sys

import numpy as np
import tensorflow as tf

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_detection as kd  # noqa: E402

result_path, reference_path, mapper_path = sys.argv[1:4]
reference = np.load(reference_path)
mapper = tf.saved_model.load(mapper_path).signatures["serving_default"]
worst = {}


def note(key, value):
    worst[key] = max(worst.get(key, 0.0), float(value))


def numbers(text, dtype=np.float32):
    return np.array([float(v) for v in text.split()], dtype=dtype)


rows = 0
for line in open(result_path).read().splitlines()[1:]:
    fno, summary = line.split(",", 1)
    hw_text, size_text, helmets_text, location_text, simmat_text, teamvec_text = summary.split(";")
    f = f"f{int(fno)}"
    rows += 1
    hw = numbers(hw_text, np.int32)
    assert np.array_equal(hw, reference[f"{f}_hw"]), f"frame {fno}: hw {hw} != {reference[f'{f}_hw']}"
    size = numbers(size_text)
    note("helmet size, relative", abs(size[0] - reference[f"{f}_size"][0, 0]) / reference[f"{f}_size"][0, 0])
    helmets = numbers(helmets_text).reshape(-1, 5)
    boxes, scores = reference[f"{f}_det2_boxes"], reference[f"{f}_det2_scores"]
    expected = np.frombuffer(kd.helmets_from_boxes(boxes.reshape(-1, 4), scores.reshape(-1), hw), dtype=np.float32)
    expected = expected.reshape(-1, 5)
    assert helmets.shape == expected.shape, f"frame {fno}: {len(helmets)} helmets, TensorFlow {len(expected)}"
    note("helmet box, px", np.abs(helmets[:, :4] - expected[:, :4]).max())
    note("helmet conf", np.abs(helmets[:, 4] - expected[:, 4]).max())
    out = mapper(frame=tf.constant(reference[f"{f}_frame"]), boxes=tf.constant(helmets[np.newaxis, :, :4]),
                 helmet_size=tf.constant(size.reshape(1, 1)))
    for name, text in (("location", location_text), ("simmat", simmat_text), ("teamvec", teamvec_text)):
        actual = numbers(text)
        wanted = out[name].numpy().reshape(-1)
        assert actual.shape == wanted.shape, f"frame {fno} {name}: {actual.shape} != {wanted.shape}"
        note(name, np.abs(actual - wanted).max())
    print(f"frame {fno}: hw {hw.tolist()}, {len(helmets)} helmets")
print(f"{rows} frames; largest differences to TensorFlow:")
for key, value in worst.items():
    print(f"  {key}: {value:.3g}")
