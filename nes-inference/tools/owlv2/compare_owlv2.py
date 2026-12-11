# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Compares the outputs of OWLv2 from NES (result CSV of the systest: base64 of boxes, logits, objectness) with the PyTorch reference
(export_owlv2.py), and prints the best detection per query.
Usage: python compare_owlv2.py <result.csv> <export dir>"""
import base64, sys, pathlib
import numpy as np

QUERIES = ["a photo of a cat", "a photo of a remote control", "a photo of a dog", "a photo of a ball"]
result, export = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
row = [line for line in result.read_text().splitlines() if line.strip()][-1].split(",")
shapes = {"boxes": (3600, 4), "logits": (3600, len(QUERIES)), "objectness": (3600,)}
nes = {name: np.frombuffer(base64.b64decode(field), dtype="<f4").reshape(shapes[name]) for name, field in zip(shapes, row)}
ref = {name: np.fromfile(export / f"{name}.f32", dtype="<f4").reshape(shapes[name]) for name in shapes}
for name in shapes:
    difference = np.abs(nes[name] - ref[name])
    print(f"{name:11s} max |NES - PyTorch| = {difference.max():.2e}, relative to max |value| {np.abs(ref[name]).max():.2f}")
scores = 1 / (1 + np.exp(-nes["logits"]))
for query, name in enumerate(QUERIES):
    best = np.argsort(-scores[:, query])[:2]
    found = ", ".join(f"score {scores[i, query]:.2f} at box (cx {nes['boxes'][i, 0]:.2f}, cy {nes['boxes'][i, 1]:.2f}, "
                      f"w {nes['boxes'][i, 2]:.2f}, h {nes['boxes'][i, 3]:.2f})" for i in best)
    print(f"{name:28s} {found}")
