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

# The StreamUDFBench table artifact_charges has 448 rows, too few for a cost per row (the difference of its tiny and x10 runs is a few
# ms). This writes it 100 times as large/streamudfbench/tiny/artifact_charges_x100.csv (44,800 rows) and 1,000 times as
# x10/streamudfbench/artifact_charges_x100.csv (448,000 rows), the source charges_big of the numeric UDFBench benchmark tests.
set -euo pipefail
data="${1:-/dev/shm/streamudfbench-data}"
source="$data/large/streamudfbench/tiny/artifact_charges_32K.csv"
tiny="$data/large/streamudfbench/tiny/artifact_charges_x100.csv"
x10="$data/x10/streamudfbench/artifact_charges_x100.csv"
: > "$tiny"
for _ in $(seq 100); do cat "$source" >> "$tiny"; done
: > "$x10"
for _ in $(seq 10); do cat "$tiny" >> "$x10"; done
