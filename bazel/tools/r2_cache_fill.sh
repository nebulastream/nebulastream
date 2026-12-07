#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Fills the public bucket of --config=r2 with the results of Buildbarn builds, one per configuration: only the given
# configurations go to the bucket.
#
#   bazel/tools/r2_cache_fill.sh [--max-blob-size <MB>] [--targets '<patterns>'] <configuration>...
#   bazel/tools/r2_cache_fill.sh default release arm64
#   bazel/tools/r2_cache_fill.sh --max-blob-size 100 default asan
#
# A configuration is a --config of .bazelrc, or "default" for none. Each builds the targets (default //...) with
# --config=remote in a fresh output base, without downloading outputs, and writes a compact execution log;
# bazel/tools/r2_cache_sync.py copies the logged actions from Buildbarn to the bucket. --max-blob-size skips actions
# with a larger output (the linked binaries): readers link them. Needs the Buildbarn endpoint (user.bazelrc) and the
# bucket's credentials (r2_cache_sync.py). The output bases (with the external repositories, several GB each) go to
# $TMPDIR; bazel is $BAZEL (default: bazel on the PATH).
set -uo pipefail
max_blob_size=0
targets=//...
while [ $# -gt 0 ]; do
    case "$1" in
        --max-blob-size) max_blob_size=$2; shift 2 ;;
        --targets) targets=$2; shift 2 ;;
        -*) echo "unknown option $1" >&2; exit 2 ;;
        *) break ;;
    esac
done
[ $# -gt 0 ] || { sed -n '15,29p' "$0" >&2; exit 2; }
bazel=${BAZEL:-bazel}

workspace=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/r2-fill.XXXXXX")
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT
cd "$workspace"
status=0
for configuration in "$@"; do
    flags=()
    [ "$configuration" != default ] && flags=(--config="$configuration")
    echo "=== $configuration $(date -u +%H:%M:%S)"
    output_base=$work/output-base-$configuration
    log=$work/exec-$configuration.log.zst
    # shellcheck disable=SC2086
    "$bazel" --output_base="$output_base" build --config=remote "${flags[@]}" --remote_download_minimal --disk_cache= \
        --keep_going --execution_log_compact_file="$log" $targets 2>&1 \
        | grep -E "INFO: [0-9]+ processes|^ERROR|Build (completed|did NOT)" | tail -8
    "$workspace/bazel/tools/r2_cache_sync.py" --exec-log "$log" --max-blob-size "$max_blob_size" || status=1
    "$bazel" --output_base="$output_base" shutdown
    chmod -R u+w "$output_base"
    rm -rf "$output_base" "$log"
done
echo "=== done $(date -u +%H:%M:%S)"
exit $status
