# /// script
# requires-python = "==3.12.*"
# dependencies = ["tensorrt-cu12-libs==10.9.0.34"]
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

"""Prints the library path that NES needs for models on the GPU ('GPU' AS DEVICE): TensorRT 10.9 (the version of the API headers in
nes-inference/runtime/thirdparty/tensorrt) and the CUDA 12 runtime from the pip packages, without a system installation. Only the NVIDIA
driver must be installed.
Usage: eval "$(uv run -q tensorrt_env.py)" """

import glob
import os

import tensorrt_libs

libs = os.path.dirname(tensorrt_libs.__file__)
directories = [libs] + sorted(glob.glob(os.path.join(os.path.dirname(libs), "nvidia", "*", "lib")))
print(f"export LD_LIBRARY_PATH={':'.join(directories)}${{LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}}")
