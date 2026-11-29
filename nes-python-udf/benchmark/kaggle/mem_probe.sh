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

# Milestone M4: where the memory of an M4 query goes. Runs one video with run_m4_videos.sh, samples the RSS of the
# systest process every 2 s (OUT_DIR/rss.txt: seconds since start, RSS in KiB), and when the RSS first passes each
# threshold (GiB) saves /proc/PID/smaps and glibc's malloc_info (through gdb) as OUT_DIR/{smaps,malloc}_<GiB>. Every
# 10 s it also saves /proc/PID/numa_maps (OUT_DIR/numa_maps_<s>) and the free memory per NUMA node (node_free_mib.txt).
# Usage: mem_probe.sh BUILD_DIR KAGGLE_DIR OUT_DIR GAME_PLAY_VIEW GIB...   (env as run_m4_videos.sh)

set -u
build=$1 kaggle=$2 out=$(realpath -m "$3") video=$4; shift 4
thresholds=("$@")
here=$(dirname "$(realpath "$0")")
mkdir -p "$out"
"$here/run_m4_videos.sh" "$build" "$kaggle" "$out" "$video" > "$out/run.log" 2>&1 &
runner=$!
start=$(date +%s)
pid=""
while [ -z "$pid" ] && kill -0 $runner 2>/dev/null; do
    sleep 1
    pid=$(pgrep -f "^[^ ]*systest/systest -t .*M4Pipeline_${video}.test" | head -1)
done
next=0
while kill -0 "$pid" 2>/dev/null; do
    rss=$(awk '/^VmRSS/{print $2}' /proc/$pid/status 2>/dev/null) || break
    now=$(($(date +%s) - start))
    echo "$now $rss" >> "$out/rss.txt"
    if [ $((now % 10)) -lt 2 ]; then
        cp /proc/$pid/numa_maps "$out/numa_maps_$now" 2>/dev/null
        grep -h MemFree /sys/devices/system/node/node*/meminfo | awk -v t=$now '{printf "%s node%s %d\n", t, $2, $4/1024}' >> "$out/node_free_mib.txt"
    fi
    if [ $next -lt ${#thresholds[@]} ] && [ "${rss:-0}" -ge $((thresholds[next] * 1048576)) ]; then
        gib=${thresholds[next]}
        cp /proc/$pid/smaps "$out/smaps_$gib"
        timeout 120 gdb -p "$pid" -batch -nx \
            -ex "set \$f = (void*)fopen(\"$out/malloc_$gib\", \"w\")" \
            -ex 'call (int)malloc_info(0, $f)' -ex 'call (int)fclose($f)' > "$out/gdb_$gib.log" 2>&1
        next=$((next + 1))
    fi
    sleep 2
done
wait $runner
