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

# The test runner of --config=record (.bazelrc): runs a test under Undo's live-record. A test binary (cc_test, rust_test)
# runs under live-record itself; a script test (bats, systest) runs as it is, and run_bats.sh and run_systest.sh start
# NebulaStream's binaries through live-record (wrap.bash). The recordings go to the test's outputs:
# bazel-testlogs/<package>/<test>/test.outputs/recordings/<binary>-<pid>.undo.
#
#   NES_RECORD          the binaries to record in a script test, comma-separated variables or names (NES_WORKER,
#                       nes-single-node-worker, ...); default: all
#   NES_RECORD_SAVE_ON  live-record's --save-on (default: error); error,signal:SIGTERM also saves a process that a test
#                       stops with SIGTERM (e.g. a hang that timeout ends)
set -euo pipefail
: "${UNDO_HOME:?--config=record needs UNDO_HOME, the Undo installation: test:record --test_env=UNDO_HOME=<dir> in user.bazelrc}"
export NES_RECORD_LIVE_RECORD="$UNDO_HOME/live-record"
export NES_RECORD_DIR="${TEST_UNDECLARED_OUTPUTS_DIR:-$PWD}/recordings"
mkdir -p "$NES_RECORD_DIR"

# llvm-symbolizer on the PATH, as //bazel:with_symbolizer (this runner replaces the sanitizer configs' one).
symbolizer=+llvm_distribution+llvm_distribution/bin/llvm-symbolizer
for root in "$0.runfiles" "${RUNFILES_DIR:-}" "${TEST_SRCDIR:-}"; do
    if [ -n "$root" ] && [ -x "$root/$symbolizer" ]; then
        export PATH="$(dirname "$root/$symbolizer"):$PATH"
        break
    fi
done

status=0
if [ "$(head -c 4 "$1" | tail -c 3)" = ELF ]; then
    "$NES_RECORD_LIVE_RECORD" --save-on "${NES_RECORD_SAVE_ON:-error}" -o "$NES_RECORD_DIR/$(basename "$1").undo" "$@" \
        || status=$?
else
    "$@" || status=$?
fi
recordings=$(find "$NES_RECORD_DIR" -name '*.undo' | sort)
if [ -n "$recordings" ]; then
    echo "--config=record: recordings (debug with udb, or the undo-debug skill):"
    echo "$recordings" | sed 's/^/  /'
    echo "  Types and variables need the test's debug information (split DWARF, .bazelrc) next to its binary:"
    echo "  bazel build <test label>.dwp"
else
    echo "--config=record: no recording saved (--save-on ${NES_RECORD_SAVE_ON:-error})"
fi
exit $status
