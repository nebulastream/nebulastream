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

# The ensemble query with one execution of its scalar UDFs (E155, E156). M4_VENV is a venv with numpy, scipy and pyarrow (uv venv --python 3.14).
# FREE_THREADED needs build_free_threaded.sh first.
# Usage: THREADS=32 CPUS=64-127 MEMORY_GB=64 run_udf_mode.sh NAME MODE INPUT [worker options]
# MODE: ORIGINAL INLINE NOINLINE OUT_OF_PROCESS COMPILED_OOP IN_PROCESS FREE_THREADED, and NUMPY_OOP and NUMPY_FREE_THREADED with udfs/kaggle_numpy.py
cd "$(dirname "$(realpath "$0")")"
name=$1 mode=$2 input=$3; shift 3
export M4_VENV=${M4_VENV:-/tmp/claude-2545/kaggle-udf-venv} OPENBLAS_NUM_THREADS=1 M4_THREADS=${THREADS:-32} M4_CPUS=${CPUS:-64-127} M4_MEMORY_BYTES=$(( ${MEMORY_GB:-64} << 30 ))
extra="$*"
case $mode in
ORIGINAL) mode= ;;
NOINLINE) mode=INLINE; extra="--worker.python_udf.inline_calls=false $extra" ;;
NUMPY_OOP) mode=OUT_OF_PROCESS; export M5_UDF_NUMPY=1 ;;
COMPILED_OOP) mode=OUT_OF_PROCESS; export M5_UDF_COMPILED=1 ;;
FREE_THREADED|NUMPY_FREE_THREADED) [ $mode = FREE_THREADED ] || export M5_UDF_NUMPY=1; b=$(realpath ../../../cmake-build-relwithdebinfo-libstdcxx-none)/systest-free-threaded; export M4_SYSTEST=$b/systest M4_VENV=$b/venv; mode=IN_PROCESS ;;
esac
M5_UDF_EXECUTION=$mode M4_SAMPLES=/data-ssd/lukas/kaggle-nfl/m5/results/samples_$name.csv M4_EXTRA="$extra" ./run_m5_ensemble.sh $name v2s,v2m /data-ssd/lukas/kaggle-nfl/m4/$input
