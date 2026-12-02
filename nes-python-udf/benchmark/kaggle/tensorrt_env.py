# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34"]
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

"""Prints the environment for NES's prototype GPU backend (optimizer.inference_device=GPU): ONNX Runtime 1.22.0 (the version
of the API headers in nes-inference/runtime/thirdparty/onnxruntime) and the CUDA 12 and cuDNN 9 libraries it needs, from
the pip packages, without a system installation, and TensorRT 10.9 (the version ONNX Runtime 1.22.0 is built
against) for NES_ONNXRUNTIME_TENSORRT=1. Only the NVIDIA driver must be installed.
Usage: eval "$(uv run ort_gpu_env.py)" """

import glob
import os

import onnxruntime
import tensorrt_libs

capi = os.path.join(os.path.dirname(onnxruntime.__file__), "capi")
site = os.path.dirname(os.path.dirname(onnxruntime.__file__))
library_dirs = [capi, os.path.dirname(tensorrt_libs.__file__)] + sorted(glob.glob(os.path.join(site, "nvidia", "*", "lib")))
print(f"export NES_ONNXRUNTIME_LIBRARY={os.path.join(capi, 'libonnxruntime.so.1.22.0')}")
print(f"export LD_LIBRARY_PATH={':'.join(library_dirs)}${{LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}}")
