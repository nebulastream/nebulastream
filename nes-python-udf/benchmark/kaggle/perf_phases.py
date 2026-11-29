# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#    https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M4: what an M4 query does in each phase, from a perf recording (profile_m4.sh). Reads `perf script` output
(fields comm,tid,time,ip,sym,dso, with call stacks) from stdin; a phase is a time range in seconds since the first sample.
Per phase, it prints the samples (and the CPU seconds at 49 Hz) per thread name, and the functions that are on the stack of
the most samples (inclusive), as a share of the phase's samples.
Usage: perf script -i perf.data -F comm,tid,time,ip,sym,dso | python3 perf_phases.py NAME=FROM-TO... [TOP]"""

import collections
import re
import sys

phases = []
top = 25
for arg in sys.argv[1:]:
    if "=" in arg:
        name, span = arg.split("=", 1)
        start, end = (float(part) for part in span.split("-"))
        phases.append((name, start, end))
    else:
        top = int(arg)

header = re.compile(r"^(\S.*?)\s+(\d+)\s+(\d+\.\d+):\s*$")
frame = re.compile(r"^\s+[0-9a-f]+\s+(.*?)\s+\((.*)\)\s*$")
samples = []
current = None
for line in sys.stdin:
    if not line.strip():
        if current:
            samples.append(current)
        current = None
        continue
    if current is None:
        match = header.match(line)
        if match:
            current = (match.group(1), float(match.group(3)), [])
        continue
    match = frame.match(line)
    if match:
        symbol, dso = match.groups()
        if symbol == "[unknown]":
            symbol = f"[unknown in {dso.rsplit('/', 1)[-1]}]"
        current[2].append(symbol)
if current:
    samples.append(current)

first = min(time for _, time, _ in samples)
print(f"{len(samples)} samples over {max(t for _, t, _ in samples) - first:.0f} s")
for name, start, end in phases:
    chosen = [(comm, stack) for comm, time, stack in samples if start <= time - first < end]
    if not chosen:
        continue
    print(f"\n=== {name}: {start:.0f}-{end:.0f} s, {len(chosen)} samples = {len(chosen) / 49:.0f} CPU s, "
          f"{len(chosen) / 49 / (end - start):.1f} cores on average")
    threads = collections.Counter(re.sub(r"\d+$", "N", comm) for comm, _ in chosen)
    print("  threads: " + ", ".join(f"{comm} {count / len(chosen):.0%}" for comm, count in threads.most_common(6)))
    inclusive = collections.Counter()
    for _, stack in chosen:
        for symbol in set(stack):
            inclusive[symbol[:150]] += 1
    for symbol, count in inclusive.most_common(top):
        print(f"  {count / len(chosen):5.0%}  {symbol}")
