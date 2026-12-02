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

# Downloads the StreamUDFBench tiny data (the checksums are in nes-systests/testdata) to <data>/large/streamudfbench/tiny, checks
# it, and makes the x10 files (make_udfbench_x10.sh). Default data: /dev/shm/streamudfbench-data, which a restart empties.
# Run from the repository root.
set -euo pipefail
data="${1:-/dev/shm/streamudfbench-data}"
target="$data/large/streamudfbench/tiny"
mkdir -p "$target"
for checksum in nes-systests/testdata/large/streamudfbench/tiny/*.md5; do
    file=$(basename "$checksum" .md5)
    md5=$(tr -d '[:space:]' < "$checksum")
    if [ ! -f "$target/$file" ] || ! echo "$md5  $target/$file" | md5sum --check --status; then
        curl -sfL --max-time 300 -o "$target/$file" "https://tubcloud.tu-berlin.de/s/28Tr2wTd73Ggeed/download?files=MD5_$md5"
        echo "$md5  $target/$file" | md5sum --check --quiet
    fi
done
"$(dirname "$0")/make_udfbench_x10.sh" "$data"
