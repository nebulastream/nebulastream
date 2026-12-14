#!/usr/bin/env bash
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
#
# lower.sh MLIR_DB_OPT IN.mlir OUT.ll: the MLIR of HiPy's compile.py (db, util, arith, scf, func) to LLVM IR with LingoDB's
# passes, in the order of LingoDB's query lowering: canonicalize (folds HiPy's util.pack/unpack around db.try_except),
# lower-db (DB -> std), py_interp and arrow to std, then LingoDB's lowerToLLVMDialect (LLVMBackends.cpp). Runs in the
# lingodb-dev image.
set -euo pipefail
opt=$1
in=$2
out=$3
base=${out%.ll}
"$opt" "$in" --canonicalize --cse --lower-db --lower-py-interp --lower-arrow --canonicalize --loop-invariant-code-motion \
  --cse -o "$base.std.mlir"
"$opt" "$base.std.mlir" --canonicalize --convert-scf-to-cf --convert-util-to-llvm --convert-cf-to-llvm \
  --convert-arith-to-llvm --finalize-memref-to-llvm --convert-arith-to-llvm --convert-func-to-llvm \
  --reconcile-unrealized-casts --cse -o "$base.llvm.mlir"
/usr/lib/llvm-20/bin/mlir-translate --mlir-to-llvmir "$base.llvm.mlir" -o "$out"
