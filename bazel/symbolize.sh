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

# Adds files and lines to the stack traces of a log. With split DWARF (.bazelrc), cpptrace finds no lines: a frame is
# "#3 0x4e4811d in main at /path/to/binary", with the address in the binary (NebulaStream's formatStacktrace).
# llvm-symbolizer reads the binary's line tables, and with <binary>.dwp next to it the inlined frames:
#
#   bazel run //bazel:symbolize -- <log>                       # or the log on stdin
#   bazel run //bazel:symbolize -- --binary <binary> <log>     # frames of a binary built elsewhere (remote test logs)
#
# --binary replaces the path of every frame whose binary does not exist here. The binary must be the same build as the
# one that wrote the log; for inlined frames: bazel build <target>.dwp.
set -euo pipefail

# The distribution of this machine (//bazel:llvm-symbolizer): x86_64 or aarch64.
symbolizer=""
for root in "$0.runfiles" "${RUNFILES_DIR:-}"; do
    for candidate in "$root"/+llvm_distribution+llvm_distribution*/bin/llvm-symbolizer; do
        if [ -n "$root" ] && [ -x "$candidate" ]; then
            symbolizer=$candidate
            break 2
        fi
    done
done
[ -n "$symbolizer" ] || symbolizer=$(command -v llvm-symbolizer) || { echo "llvm-symbolizer not found" >&2; exit 1; }

binary=""
if [ "${1:-}" = "--binary" ]; then
    binary=$(cd "${BUILD_WORKING_DIRECTORY:-.}" && realpath "$2")
    shift 2
fi
log=/dev/stdin
[ $# -gt 0 ] && log=$(cd "${BUILD_WORKING_DIRECTORY:-.}" && realpath "$1")

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# Without the terminal colors of the log.
sed 's/\x1b\[[0-9;]*m//g' "$log" > "$work/log"

# The unresolved frames: "#<n> 0x<address> [in <function>] at <path>" without ":<line>".
frame='^(.*#[0-9]+ )(0x[0-9a-f]+)( in .*)? at (/[^:]+)$'
declare -A addresses
while IFS= read -r line; do
    if [[ $line =~ $frame ]]; then
        path=${BASH_REMATCH[4]}
        [ -f "$path" ] || path=$binary
        [ -n "$path" ] && [ -f "$path" ] && addresses[$path]+="${BASH_REMATCH[2]}"$'\n'
    fi
done < "$work/log"

# One llvm-symbolizer per binary; its answer per address is a block of lines, the inlined frames first.
declare -A resolved
for path in "${!addresses[@]}"; do
    mapfile -t list < <(printf '%s' "${addresses[$path]}" | sort -u)
    printf '%s\n' "${list[@]}" | "$symbolizer" --obj="$path" --inlining --pretty-print --relativenames > "$work/out"
    index=0
    block=""
    while IFS= read -r out; do
        if [ -z "$out" ]; then
            resolved["$path ${list[$index]}"]=$block
            index=$((index + 1))
            block=""
        else
            block+="${block:+$'\n'}$out"
        fi
    done < "$work/out"
done

while IFS= read -r line; do
    if [[ $line =~ $frame ]]; then
        path=${BASH_REMATCH[4]}
        [ -f "$path" ] || path=$binary
        key="$path ${BASH_REMATCH[2]}"
        if [ -n "${resolved[$key]:-}" ]; then
            prefix="${BASH_REMATCH[1]}${BASH_REMATCH[2]} in "
            first=1
            while IFS= read -r out; do
                if [ $first = 1 ]; then
                    echo "$prefix$out"
                    first=0
                else
                    echo "${prefix//?/ }$out"
                fi
            done <<< "${resolved[$key]}"
            continue
        fi
    fi
    echo "$line"
done < "$work/log"
