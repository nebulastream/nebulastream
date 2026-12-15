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

# Tests the Nautilus clang-tidy checks. Each test file is named after its check and marks every line that must produce a
# warning with `// WARN`. Every file is checked twice: through clang-tidy with libNautilusTidy.so, and through clang with
# the compiler plugin libNautilusClangPlugin.so. Both must report exactly the marked lines.
#
# Usage: run-tests.sh <clang-tidy> <libNautilusTidy.so> <clang++> <libNautilusClangPlugin.so>
set -uo pipefail

CLANG_TIDY=$1
TIDY_PLUGIN=$2
CLANG=$3
COMPILER_PLUGIN=$4
cd "$(dirname "$0")"

status=0
compare() {
    local name=$1 file=$2 output=$3
    local expected actual missing unexpected
    expected=$(grep -n '// WARN$' "$file" | cut -d: -f1 | sort)
    actual=$(echo "$output" | grep -E "$(basename "$file"):[0-9]+:[0-9]+: (warning|error): .*\[nautilus-" \
        | sed -E 's/^.*\.cpp:([0-9]+):.*$/\1/' | sort -u)
    missing=$(comm -23 <(echo "$expected") <(echo "$actual"))
    unexpected=$(comm -13 <(echo "$expected") <(echo "$actual"))
    if [ -z "$missing" ] && [ -z "$unexpected" ]; then
        echo "PASS $name $(basename "$file") ($(echo "$expected" | grep -c .) warnings)"
    else
        echo "FAIL $name $(basename "$file")"
        [ -n "$missing" ] && echo "  missing warnings on lines: $(echo $missing)"
        [ -n "$unexpected" ] && echo "  unexpected warnings on lines: $(echo $unexpected)"
        status=1
    fi
}

for file in *.cpp; do
    check="nautilus-$(basename "$file" .cpp)"
    compare clang-tidy "$file" "$("$CLANG_TIDY" --load="$TIDY_PLUGIN" --checks="-*,$check" "$file" -- -std=c++20 2>/dev/null)"
    compare compiler "$file" "$("$CLANG" -std=c++20 -fsyntax-only -fplugin="$COMPILER_PLUGIN" -Xclang -add-plugin -Xclang clang-tidy \
        -Xclang -plugin-arg-clang-tidy -Xclang "-checks=-*,$check" "$file" 2>&1)"
done
exit $status
