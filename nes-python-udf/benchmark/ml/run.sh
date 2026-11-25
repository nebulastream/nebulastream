#!/bin/bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Runs the pre/post UDFs of the ML suite with codon_diff (Codon against the CPython of env.sh) and writes
# results/EXPERIMENT-ml-codon.jsonl. The cases must be prepared (cases/*/prepare.py), as the inputs of the post UDFs and the
# generated vocabulary modules come from the models.
# Usage: run.sh BUILD_DIR EXPERIMENT [CASE_DIR...]
set -e
ML=$(cd "$(dirname "$0")" && pwd)
BUILD=$1
EXPERIMENT=$2
shift 2
source "$ML/env.sh"
export HF_HUB_OFFLINE=1
# AutoConfig of the transformers shim (compat plugin) reads the labels from generated/nes_hf_configs.py: the models of the
# ml-case headers that the local Hugging Face cache holds.
MODELS=$(grep -ho "^# ml-case: model=[^ ]*" "$ML"/cases/*/*.py | sed "s/.*model=//" | grep / | sort -u)
python3 "$ML/../../codon-plugins/compat/tools/make_hf_configs.py" --skip-missing "$ML/generated/nes_hf_configs.py" $MODELS
CASES=("$@")
if [ ${#CASES[@]} -eq 0 ]; then
    CASES=("$ML"/cases/*/)
fi
FILES=()
for case in "${CASES[@]}"; do
    FILES+=("$case"/verbatim_*.py "$case"/port_*.py)
done
python3 "$ML/../fuzz/codon_diff.py" --build "$BUILD" --results "$ML/../results/$EXPERIMENT-ml-codon.jsonl" \
    --reference-python "$ML_PYTHON" --jobs 8 "${FILES[@]}" | tail -n 1
