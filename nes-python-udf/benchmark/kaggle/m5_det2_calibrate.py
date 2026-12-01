# /// script
# requires-python = "==3.12.*"
# dependencies = ["tensorrt-cu12==10.9.0.34", "cuda-python>=12,<13", "numpy", "onnx"]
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

"""Milestone M5: an INT8 calibration cache of TensorRT for a stage-2 detector (export_det2_resize.py), for the TensorRT
provider of ONNX Runtime (m5_det2_accuracy.py int8). TensorRT's entropy calibrator (IInt8EntropyCalibrator2) runs the
frames of CALIB.npz (m5_eval_set.py on other plays than the evaluation) through the model at one input size H x W: the
input hw becomes a constant, so that the calibration network has no shape tensor. Tensor names stay those of the ONNX
model, so the cache applies to the model with the free hw; tensors of the resize that TensorRT folds keep no range and
run in FP16.
Usage: uv run m5_det2_calibrate.py DET2.onnx CALIB.npz OUT_CACHE H W"""

import sys

import numpy as np
import onnx
import tensorrt as trt
from cuda.bindings import runtime as cudart

path, calib_path, out, h, w = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
model = onnx.load(path)
graph = model.graph
hw_input = next(i for i in graph.input if i.name == "hw")
graph.input.remove(hw_input)
graph.initializer.append(onnx.numpy_helper.from_array(np.array([h, w], np.int32), "hw"))
fixed = out + ".fixed.onnx"
onnx.save(model, fixed, save_as_external_data=True, location=fixed.split("/")[-1] + ".data")
frames = np.load(calib_path)["frames"]


def check(result):
    err = result[0] if isinstance(result, tuple) else result
    if err != cudart.cudaError_t.cudaSuccess:
        raise RuntimeError(f"CUDA error {err}")
    return result[1] if isinstance(result, tuple) and len(result) > 1 else None


class Calibrator(trt.IInt8EntropyCalibrator2):
    def __init__(self):
        super().__init__()
        self.index = 0
        self.device = check(cudart.cudaMalloc(frames[0].nbytes))

    def get_batch_size(self):
        return 1

    def get_batch(self, names):
        if self.index >= len(frames):
            return None
        frame = np.ascontiguousarray(frames[self.index])
        check(cudart.cudaMemcpy(self.device, frame.ctypes.data, frame.nbytes, cudart.cudaMemcpyKind.cudaMemcpyHostToDevice))
        self.index += 1
        if self.index % 20 == 0:
            print(f"calibration: {self.index} of {len(frames)} frames", flush=True)
        return [int(self.device)]

    def read_calibration_cache(self):
        return None

    def write_calibration_cache(self, cache):
        with open(out, "wb") as f:
            f.write(cache)
        print(f"{out}: {len(bytes(cache))} bytes", flush=True)


logger = trt.Logger(trt.Logger.WARNING)
builder = trt.Builder(logger)
network = builder.create_network(0)
parser = trt.OnnxParser(network, logger)
if not parser.parse_from_file(fixed):
    raise RuntimeError("; ".join(str(parser.get_error(i)) for i in range(parser.num_errors)))
config = builder.create_builder_config()
config.set_flag(trt.BuilderFlag.INT8)
config.set_flag(trt.BuilderFlag.FP16)
config.set_memory_pool_limit(trt.MemoryPoolType.WORKSPACE, 8 << 30)
config.builder_optimization_level = 0  # only the cache is needed, not a fast engine
config.int8_calibrator = Calibrator()
engine = builder.build_serialized_network(network, config)
print("engine built" if engine is not None else "engine build failed", flush=True)
