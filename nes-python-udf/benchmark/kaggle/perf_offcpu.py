# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#    https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M4: where threads wait (off-CPU time), from a perf recording with the events cpu-clock and context-switches
(period 1), both with call stacks. A switch-out of a thread starts a wait; the thread's next sample of either event ends it.
The wait is attributed to the user-space stack at the switch-out: its first frames (from the innermost, skipping libc and
kernel frames) name the waiting spot. Prints per thread group the on-CPU and waiting seconds, and the spots with most waiting.
Usage: perf script -i perf.data -F comm,tid,time,event,ip,sym,dso | python3 perf_offcpu.py [THREAD_PREFIX] [TOP] [DEPTH]"""

import collections
import re
import sys

prefix = sys.argv[1] if len(sys.argv) > 1 else ""
top = int(sys.argv[2]) if len(sys.argv) > 2 else 15
depth = int(sys.argv[3]) if len(sys.argv) > 3 else 4
header = re.compile(r"^(\S.*?)\s+(\d+)\s+(\d+\.\d+):\s+\d*\s*(\S+):")
frame = re.compile(r"^\s+[0-9a-f]+\s+(.*?)\s+\((.*)\)\s*$")
SKIP = re.compile(r"^\[unknown\]$|^__|^syscall$|futex|pthread_cond|_M_do_spin|__waiter|std::__condvar|std::condition_variable|__atomic|std::counting_semaphore|nanosleep|^poll$|^epoll|ioctl")

events = collections.defaultdict(list)  # tid -> [(time, event, comm, stack)]
current = None
for line in sys.stdin:
    if not line.strip():
        if current:
            events[current[1]].append((current[2], current[3], current[0], current[4]))
        current = None
        continue
    if current is None:
        match = header.match(line)
        if match:
            current = (match.group(1), match.group(2), float(match.group(3)), match.group(4), [])
        continue
    match = frame.match(line)
    if match:
        symbol, dso = match.groups()
        if dso.startswith("[kernel") or dso == "[unknown]":
            continue
        current[4].append(symbol if symbol != "[unknown]" else f"[{dso.rsplit('/', 1)[-1]}]")
if current:
    events[current[1]].append((current[2], current[3], current[0], current[4]))

on_cpu = collections.Counter()
waiting = collections.Counter()
spots = collections.Counter()
for tid, items in events.items():
    items.sort()
    comm = re.sub(r"\d+$", "N", items[0][2])
    if not comm.startswith(prefix):
        continue
    for (time, event, _, stack), following in zip(items, items[1:] + [None]):
        if event.startswith("cpu-clock"):
            on_cpu[comm] += 1 / 49
        elif following is not None:
            wait = following[0] - time
            waiting[comm] += wait
            frames = [f for f in stack if not SKIP.search(f)][:depth]
            spots[" <- ".join(f[:70] for f in frames) or "(no user frames)"] += wait
print("thread group: on-CPU s / waiting s")
for comm in sorted(set(on_cpu) | set(waiting), key=lambda c: -(on_cpu[c] + waiting[c])):
    print(f"  {comm}: {on_cpu[comm]:.1f} / {waiting[comm]:.1f}")
total = sum(spots.values())
print(f"waiting spots ({prefix or 'all threads'}), {total:.1f} s in total:")
for spot, seconds in spots.most_common(top):
    print(f"  {seconds / total:5.1%} {seconds:7.1f} s  {spot}")
