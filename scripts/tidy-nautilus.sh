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

# Driver of the tidy-nautilus / tidy-nautilus-changed targets (nes-clang-tidy/CMakeLists.txt, needs NES_NAUTILUS_LINT=ON).
# Runs only the Nautilus clang-tidy checks, and only on translation units that include a Nautilus header.
#
# Usage: tidy-nautilus.sh <build dir> --plugin <libNautilusTidy.so> [--clang-tidy <binary>] [--changed [<base>]] [-j <jobs>] [--list]
#   --changed   only translation units affected by the changes since the merge base with <base> (default origin/main):
#               changed source files, and source files that include a changed header
#   -j          parallel clang-tidy processes (default: 8)
#   --list      print the selected translation units and exit
#
# Which files include Nautilus comes from the dependencies Ninja recorded in the last build (`ninja -t deps`). A file that was
# never built, or a build without Ninja, has no recorded dependencies, and then the file is checked anyway.
# Exit status 1 when a check reports a finding.
set -euo pipefail

build=$(realpath "$1"); shift
changed=false; base=origin/main; jobs=8; list=false; plugin=""; clangTidy=clang-tidy-22
while [ $# -gt 0 ]; do
    case "$1" in
        --changed) changed=true; if [ $# -gt 1 ] && [[ "$2" != -* ]]; then base=$2; shift; fi ;;
        -j) jobs=$2; shift ;;
        --list) list=true ;;
        --plugin) plugin=$2; shift ;;
        --clang-tidy) clangTidy=$2; shift ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
    shift
done

repo=$(git -C "$build" rev-parse --show-toplevel 2>/dev/null || git rev-parse --show-toplevel)
[ -f "$plugin" ] || { echo "plugin not found: '$plugin' (configure with -DNES_NAUTILUS_LINT=ON)" >&2; exit 2; }
[ -f "$build/compile_commands.json" ] || { echo "no compile_commands.json in $build" >&2; exit 2; }

changedFiles=""
if $changed; then
    mergeBase=$(git -C "$repo" merge-base HEAD "$base")
    changedFiles=$( { git -C "$repo" diff --name-only "$mergeBase"; git -C "$repo" ls-files --others --exclude-standard; } \
        | sed "s#^#$repo/#" | sort -u)
fi

files=$(ninja -C "$build" -t deps 2>/dev/null | python3 -c '
import json, os, sys
build, changedMode, changed = sys.argv[1], sys.argv[2] == "true", set(filter(None, sys.argv[3].split("\n")))
deps, current = {}, None
for line in sys.stdin:
    if not line.startswith(" ") and "#deps" in line:
        current = os.path.normpath(os.path.join(build, line.split(":")[0]))
        deps[current] = []
    elif current is not None and line.strip():
        deps[current].append(os.path.normpath(os.path.join(build, line.strip())))
for entry in json.load(open(os.path.join(build, "compile_commands.json"))):
    source = os.path.normpath(os.path.join(entry["directory"], entry["file"]))
    output = os.path.normpath(os.path.join(entry["directory"], entry.get("output", "")))
    headers = deps.get(output)
    usesNautilus = headers is None or any("/include/nautilus/" in h for h in headers)
    affected = not changedMode or source in changed or any(h in changed for h in headers or [])
    if usesNautilus and affected:
        print(source)
' "$build" "$changed" "$changedFiles")

count=$(printf '%s' "$files" | grep -c . || true)
total=$(python3 -c "import json; print(len(json.load(open('$build/compile_commands.json'))))")
echo "tidy-nautilus: $count of $total translation units ($( $changed && echo "affected by changes since $base, " )including Nautilus), $jobs jobs" >&2
[ "$count" -gt 0 ] || exit 0
if $list; then printf '%s\n' "$files"; exit 0; fi

log=$(mktemp)
printf '%s\n' "$files" | xargs -P "$jobs" -I{} "$clangTidy" --quiet --load="$plugin" --checks='-*,nautilus-*' \
    --warnings-as-errors='nautilus-*' -p "$build" {} > "$log" 2>/dev/null || true
grep -A3 -E "(warning|error): .*\[nautilus-" "$log" | grep -v "^--$" || true
findings=$(grep -cE "(warning|error): .*\[nautilus-" "$log" || true)
rm -f "$log"
echo "tidy-nautilus: $findings finding(s)" >&2
[ "$findings" -eq 0 ]
