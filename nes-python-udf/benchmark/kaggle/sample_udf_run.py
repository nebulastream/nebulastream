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

"""Samples a run of the M5 query once per second until it ends: what the result has so far, and what the worker and its Python processes
use. Writes OUT_CSV with seconds since the start, bytes of the result file, CPU seconds of the worker process and of its children so far,
the number of children, and the memory of both in MB (PSS of the children, so shared memory counts once).
Usage: python3 sample_udf_run.py RUN_DIR OUT_CSV   (RUN_DIR: the directory of the run, .../stitched_all, start it before or with the run)"""

import glob
import os
import sys
import time

run_dir, out_csv = sys.argv[1:3]
TICKS = os.sysconf("SC_CLK_TCK")


def processes():
    """pid -> (parent, command line) of all processes of this user."""
    out = {}
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if os.stat(f"/proc/{pid}").st_uid != os.getuid():
                continue
            fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
            out[int(pid)] = (int(fields[1]), open(f"/proc/{pid}/cmdline").read())
        except (OSError, IndexError):
            continue
    return out


def cpu(pid):
    try:
        fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / TICKS
    except (OSError, IndexError):
        return None


def pss(pid):
    try:
        return next(int(line.split()[1]) for line in open(f"/proc/{pid}/smaps_rollup") if line.startswith("Pss:")) / 1024
    except (OSError, StopIteration):
        return 0.0


def find_worker():
    for pid, (_, command) in processes().items():
        arguments = command.split("\0")
        if arguments[0].endswith("/systest") and any(run_dir in argument for argument in arguments):
            return pid
    return None


start = time.time()
worker = None
while worker is None and time.time() - start < 120:
    worker = find_worker()
    time.sleep(0.2)
if worker is None:
    sys.exit("no systest found for " + run_dir)
start = time.time()
used = {}
with open(out_csv, "w") as out:
    print("seconds,result_bytes,worker_cpu_s,children_cpu_s,children,worker_mb,children_mb", file=out)
    memory = (0.0, 0.0)
    sample = 0
    while os.path.exists(f"/proc/{worker}"):
        tree = processes()
        children = [pid for pid in tree if pid != worker]
        inside = {worker}
        while True:
            added = {pid for pid in children if tree[pid][0] in inside} - inside
            if not added:
                break
            inside |= added
        inside.discard(worker)
        for pid in inside:
            used[pid] = cpu(pid) or used.get(pid, 0.0)
        own = cpu(worker)
        if own is None:
            break
        if sample % 10 == 0:  # the memory maps of a big process take long to read
            memory = (pss(worker), sum(pss(pid) for pid in inside))
        size = sum(os.path.getsize(path) for path in glob.glob(f"{run_dir}/work/**/*.csv", recursive=True))
        print(f"{time.time() - start:.1f},{size},{own:.1f},{sum(used.values()):.1f},{len(inside)},{memory[0]:.0f},{memory[1]:.0f}", file=out, flush=True)
        sample += 1
        time.sleep(1.0)
