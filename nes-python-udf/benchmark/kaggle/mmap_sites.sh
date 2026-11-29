#!/bin/bash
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

# Milestone M4: who maps the memory of an M4 query. Runs one video with run_m4_videos.sh; when the RSS of the systest
# process first passes GIB, attaches gdb with a breakpoint on mmap for sizes of at least 1 MiB, and logs the size and
# a backtrace of the next HITS such calls (OUT_DIR/mmap_sites.txt), then detaches. The query runs on to its end.
# Usage: mmap_sites.sh BUILD_DIR KAGGLE_DIR OUT_DIR GAME_PLAY_VIEW GIB HITS   (env as run_m4_videos.sh)

set -u
build=$1 kaggle=$2 out=$(realpath -m "$3") video=$4 gib=$5 hits=$6
here=$(dirname "$(realpath "$0")")
mkdir -p "$out"
"$here/run_m4_videos.sh" "$build" "$kaggle" "$out" "$video" > "$out/run.log" 2>&1 &
runner=$!
pid=""
while [ -z "$pid" ] && kill -0 $runner 2>/dev/null; do
    sleep 1
    pid=$(pgrep -f "^[^ ]*systest/systest -t .*M4Pipeline_${video}.test" | head -1)
done
while kill -0 "$pid" 2>/dev/null; do
    rss=$(awk '/^VmRSS/{print $2}' /proc/$pid/status 2>/dev/null) || break
    [ "${rss:-0}" -ge $((gib * 1048576)) ] && break
    sleep 1
done
cat > "$out/mmap_sites.gdb" <<EOF
set pagination off
set \$hits = 0
break mmap if \$rsi >= 1048576
commands
silent
set \$hits = \$hits + 1
printf "=== MMAP %lu bytes, thread %d\n", \$rsi, \$_thread
bt 16
if \$hits >= $hits
detach
quit
end
continue
end
continue
EOF
timeout 900 gdb -p "$pid" -batch -nx -x "$out/mmap_sites.gdb" > "$out/mmap_sites.txt" 2>&1
wait $runner
