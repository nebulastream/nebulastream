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

# The merger of a test's coverage (--coverage_output_generator, .bazelrc): Bazel's merger, after the headers of the
# libraries with strip_include_prefix get the paths of their sources.
#
# The compiler sees such a header at its symlink, bazel-out/<config>/bin/<package>/_virtual_includes/<target>/<path>,
# and the coverage of the test has that path. Bazel's merger keeps only the files of the test's source manifest
# (--source_file_manifest), which has the header's source, <package>/<prefix>/<path>. Without this step, the report has
# no coverage of these headers (their inline functions and templates).
set -euo pipefail

coverage_dir=""
manifest=""
for arg in "$@"; do
    case $arg in
        --coverage_dir=*) coverage_dir=${arg#*=} ;;
        --source_file_manifest=*) manifest=${arg#*=} ;;
    esac
done

if [ -n "$coverage_dir" ] && [ -f "$manifest" ]; then
    for report in "$coverage_dir"/*.dat; do
        [ -f "$report" ] || continue
        # The source of a header: the file of the manifest in the header's package with the header's path as suffix,
        # the shortest if there are more (a subpackage has its own). Without one, the path without its first directory
        # (include_prefix), and so on.
        awk -v manifest="$manifest" '
            BEGIN { while ((getline line < manifest) > 0) sources[line] = 1 }
            function source(package, path,    s, best) {
                while (path != "") {
                    best = ""
                    for (s in sources) {
                        if (s == package "/" path || (index(s, package "/") == 1 && substr(s, length(s) - length(path)) == "/" path)) {
                            if (best == "" || length(s) < length(best)) best = s
                        }
                    }
                    if (best != "") return best
                    if (index(path, "/") == 0) return ""
                    sub(/^[^\/]*\//, "", path)
                }
                return ""
            }
            /^SF:bazel-out\/[^\/]+\/bin\/.+\/_virtual_includes\/[^\/]+\/./ {
                file = substr($0, 4)
                i = index(file, "/_virtual_includes/")
                package = substr(file, 1, i - 1)
                sub(/^bazel-out\/[^\/]+\/bin\//, "", package)
                path = substr(file, i + length("/_virtual_includes/"))
                sub(/^[^\/]+\//, "", path)
                if (!(file in cache)) cache[file] = source(package, path)
                if (cache[file] != "") { print "SF:" cache[file]; next }
            }
            { print }' "$report" > "$report.sources"
        mv "$report.sources" "$report"
    done
fi

merger=""
for candidate in "$0.runfiles"/*remote_coverage_tools/Main; do
    [ -x "$candidate" ] && merger=$candidate
done
[ -n "$merger" ] || { echo "lcov_merger.sh: Bazel's merger is not in $0.runfiles" >&2; exit 1; }
exec "$merger" "$@"
