#!/bin/bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# IN_PROCESS UDFs with the free-threaded CPython 3.14t (no GIL): builds the CPython bridge against it and puts it next to a hard link of
# systest in OUT_DIR, because systest takes the bridge from the directory of its executable. Also makes the environment of the UDFs.
# OUT_DIR must be on the file system of BUILD_DIR. Prints the variables for run_m4_videos.sh.
# Usage: eval "$(build_free_threaded.sh BUILD_DIR OUT_DIR)"
set -euo pipefail
build=$(realpath "$1"); out=$(realpath -m "$2")
repo=$(git -C "$(dirname "$(realpath "$0")")" rev-parse --show-toplevel)
python=$(uv python find 3.14t)
home=$(env -i "$python" -c 'import sys; print(sys.base_prefix)')
rm -rf "$out"; mkdir -p "$out/nes-udf-bridges"
ln "$(realpath "$build/nes-systests/systest/systest")" "$out/systest"
clang++-22 -std=c++23 -O2 -g -DNDEBUG -fPIC -shared -I"$home/include/python3.14t" -I"$repo/nes-udf/include" \
    "$repo/nes-python-udf/bridges/cpython/CPythonUdfBridge.cpp" -o "$out/nes-udf-bridges/libnes-cpython-udf-bridge.so" \
    -L"$home/lib" -Wl,-rpath,"$home/lib" -lpython3.14t -ldl -lpthread
uv venv -q --python "$python" "$out/venv"
uv pip install -q -p "$out/venv" numpy==2.5.4 scipy==1.18.1 pyarrow==26.0.1
"$out/venv/bin/python" -c 'import numpy, scipy.optimize, pyarrow, sys; assert not sys._is_gil_enabled(), "an extension module needs the GIL"'
echo "export M4_SYSTEST='$out/systest' M4_VENV='$out/venv'"
