# /// script
# requires-python = "==3.12.*"
# dependencies = ["numpy", "onnx"]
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

"""Milestone M5: explicit INT8 quantization of a stage-2 detector for TensorRT. TensorRT 10.9 cannot build the implicit
INT8 engine of det2 (no implementation for the stem convolution behind the resize, also with the stem forced to FP32), so
this inserts QuantizeLinear/DequantizeLinear pairs: before every convolution of the network (not the stem) on its input,
with the per-tensor scale of the TensorRT calibration cache (m5_det2_calibrate.py, entropy calibration), and on its weights,
per output channel (max |w| / 127). The resize and the stem stay in FP16. TensorRT fuses the pairs into INT8 convolutions.
Usage: uv run m5_det2_qdq.py DET2.onnx CALIBRATION_CACHE OUT.onnx"""

import struct
import sys

import numpy as np
import onnx
from onnx import helper, numpy_helper

path, cache_path, out = sys.argv[1:4]
scales = {}
for line in open(cache_path).read().splitlines()[1:]:
    name, value = line.rsplit(": ", 1)
    scales[name] = struct.unpack("!f", struct.pack("!I", int(value, 16)))[0]
model = onnx.load(path)
graph = model.graph
initializers = {i.name: i for i in graph.initializer}
new_nodes, new_inits = [], []
quantized_inputs = {}
done = skipped = 0


def qdq(tensor, scale, zero, axis=None, tag=""):
    """Q and DQ nodes for tensor; returns the name of the dequantized tensor."""
    base = f"{tensor}_{tag}qdq"
    new_inits.append(numpy_helper.from_array(np.asarray(scale, np.float32), base + "_scale"))
    new_inits.append(numpy_helper.from_array(np.asarray(zero, np.int8), base + "_zero"))
    attrs = {} if axis is None else {"axis": axis}
    new_nodes.append(helper.make_node("QuantizeLinear", [tensor, base + "_scale", base + "_zero"], [base + "_q"], **attrs))
    new_nodes.append(helper.make_node("DequantizeLinear", [base + "_q", base + "_scale", base + "_zero"], [base + "_dq"],
                                      **attrs))
    return base + "_dq"


for node in graph.node:
    if node.op_type == "Conv" and "/stem/" not in node.name and node.input[0] in scales and node.input[1] in initializers:
        activation = node.input[0]
        if activation not in quantized_inputs:
            quantized_inputs[activation] = qdq(activation, scales[activation], 0)
        weight = numpy_helper.to_array(initializers[node.input[1]]).astype(np.float32)
        amax = np.maximum(np.abs(weight).reshape(weight.shape[0], -1).max(axis=1), 1e-8)
        w_scale = (amax / 127.0).astype(np.float32)
        node.input[0] = quantized_inputs[activation]
        node.input[1] = qdq(node.input[1], w_scale, np.zeros_like(w_scale, np.int8), axis=0, tag="w")
        done += 1
    elif node.op_type == "Conv":
        skipped += 1
    new_nodes.append(node)
del graph.node[:]
graph.node.extend(new_nodes)  # Q/DQ of an input come before its convolution; the order stays topological
graph.initializer.extend(new_inits)
if model.opset_import[0].version < 13:
    model.opset_import[0].version = 13
onnx.save(model, out)
print(f"{out}: {done} convolutions quantized, {skipped} left in FP16, {len(quantized_inputs)} activation scales")
