#!/usr/bin/env python3

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Generates the benchmark models and records S, the size of each model after ovc conversion (xml + bin).

MLPs: 16 x f32 -> 4 x f32, weights dominate, tiny intermediate tensors.
CNNs: 3 x H x W f32 image (passed as VARSIZED bytes) -> 10 x f32.
"""
import json
import subprocess
import tempfile
from pathlib import Path

import numpy as np
import onnx
from onnx import TensorProto, helper, numpy_helper

HERE = Path(__file__).parent
OUT = HERE / "data" / "model"

# name -> (hidden width, hidden layers)
MLPS = {"mlp_tiny": (16, 1), "mlp_8m": (1024, 3), "mlp_48m": (2048, 4), "mlp_128m": (4096, 3)}
# name -> (H = W, channels, conv layers)
CNNS = {"cnn_small": (32, 32, 3), "cnn_act": (128, 32, 3), "cnn_wide": (8, 512, 4)}


def weight(rng, shape, fan_in, name):
    return numpy_helper.from_array((rng.standard_normal(shape) / np.sqrt(fan_in)).astype(np.float32), name)


def finish(nodes, inits, in_shape, out_shape):
    graph = helper.make_graph(nodes, "g", [helper.make_tensor_value_info("input", TensorProto.FLOAT, in_shape)],
                              [helper.make_tensor_value_info("output", TensorProto.FLOAT, out_shape)], inits)
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    model.ir_version = 9
    onnx.checker.check_model(model)
    return model


def mlp(width, layers, rng):
    dims = [16] + [width] * layers + [4]
    nodes, inits, current = [], [], "input"
    for i, (n_in, n_out) in enumerate(zip(dims, dims[1:])):
        last = i == len(dims) - 2
        inits += [weight(rng, (n_in, n_out), n_in, f"w{i}"), numpy_helper.from_array(np.zeros(n_out, np.float32), f"b{i}")]
        nodes += [helper.make_node("MatMul", [current, f"w{i}"], [f"mm{i}"]),
                  helper.make_node("Add", [f"mm{i}", f"b{i}"], ["output" if last else f"a{i}"])]
        if not last:
            nodes.append(helper.make_node("Relu", [f"a{i}"], [f"r{i}"]))
            current = f"r{i}"
    return finish(nodes, inits, [1, 16], [1, 4])


def cnn(size, channels, layers, rng):
    nodes, inits, current, c_in = [], [], "input", 3
    for i in range(layers):
        inits.append(weight(rng, (channels, c_in, 3, 3), c_in * 9, f"k{i}"))
        nodes += [helper.make_node("Conv", [current, f"k{i}"], [f"c{i}"], pads=[1, 1, 1, 1]),
                  helper.make_node("Relu", [f"c{i}"], [f"r{i}"])]
        current, c_in = f"r{i}", channels
    inits += [weight(rng, (channels, 10), channels, "fc"), numpy_helper.from_array(np.array([1, channels], np.int64), "flat")]
    nodes += [helper.make_node("GlobalAveragePool", [current], ["gap"]),
              helper.make_node("Reshape", ["gap", "flat"], ["vec"]),
              helper.make_node("MatMul", ["vec", "fc"], ["output"])]
    return finish(nodes, inits, [1, 3, size, size], [1, 10])


def converted_size(path):
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "m.xml"
        subprocess.run(["ovc", str(path), "--compress_to_fp16=False", "--output_model", str(xml)],
                       check=True, capture_output=True)
        return xml.stat().st_size + xml.with_suffix(".bin").stat().st_size


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    meta = {}
    for name, (width, layers) in MLPS.items():
        onnx.save(mlp(width, layers, np.random.default_rng(42)), OUT / f"{name}.onnx")
        meta[name] = {"kind": "mlp", "inputs": 16, "outputs": 4}
    for name, (size, channels, layers) in CNNS.items():
        onnx.save(cnn(size, channels, layers, np.random.default_rng(42)), OUT / f"{name}.onnx")
        meta[name] = {"kind": "cnn", "image": [3, size, size], "outputs": 10}
    for name in meta:
        meta[name]["S_bytes"] = converted_size(OUT / f"{name}.onnx")
        print(f"{name:10s} S = {meta[name]['S_bytes'] / 2**20:8.2f} MiB")
    (OUT / "models.json").write_text(json.dumps(meta, indent=2))
