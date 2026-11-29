# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#    https://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Milestone M4: CPU use of an M4 query over time by activity, from a perf recording (profile_m4.sh, 49 Hz). Reads
`perf script -F comm,tid,time,ip,sym,dso` (with call stacks) from stdin. A sample belongs to the first activity whose rule
matches (thread name or a function on the stack). Writes a CSV (second bucket, activity, cores) and prints per activity
its CPU seconds and the time range in which it used at least a tenth of a core.
Usage: perf script ... | python3 perf_timeline.py OUT.csv [BUCKET_S]"""

import collections
import re
import sys

out = sys.argv[1]
bucket = float(sys.argv[2]) if len(sys.argv) > 2 else 5.0
HZ = 49
# (activity, thread-name pattern or None, stack pattern or None)
RULES = [
    ("Model conversion (ovc)", r"^ovc", None),
    ("Buffer pool setup", None, r"BufferManager::create|BufferManager::initialize"),
    ("Buffer pool teardown", None, r"BufferManager::destroy|~BufferManager"),
    ("Inference (ONNX Runtime CUDA)", None, r"libonnxruntime|OnnxCudaRuntimeBackend"),
    ("Inference (OpenVINO)", None, r"ov::|openvino"),
    ("Codon compile", None, r"codon::|compileWithCodon|PersistentCodonCompiler"),
    ("Video decoding", None, r"avcodec|libav|ffmpeg|VideoSource|decode_slice|sws_"),
    ("Interpreted record access", None, r"QualifiedIdentifierBase.*VarVal|Record::read|Record::write"),
    ("Codon UDF code", None, r"\[unknown in \[unknown\]\]"),
]
header = re.compile(r"^(\S.*?)\s+(\d+)\s+(\d+\.\d+):\s*$")
frame = re.compile(r"^\s+[0-9a-f]+\s+(.*?)\s+\((.*)\)\s*$")
counts = collections.defaultdict(collections.Counter)
first = None
current = None


def finish(sample):
    global first
    comm, time, stack = sample
    first = time if first is None else min(first, time)
    text = "\n".join(stack)
    activity = "Other"
    for name, thread, pattern in RULES:
        if (thread and re.search(thread, comm)) or (pattern and re.search(pattern, text)):
            activity = name
            break
    counts[activity][time] += 1


for line in sys.stdin:
    if not line.strip():
        if current:
            finish(current)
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
        current[2].append(symbol if symbol != "[unknown]" else f"[unknown in {dso.rsplit('/', 1)[-1]}]")
if current:
    finish(current)

rows = []
for activity, times in counts.items():
    buckets = collections.Counter()
    for time, count in times.items():
        buckets[int((time - first) // bucket)] += count
    for index, count in sorted(buckets.items()):
        rows.append((index * bucket, activity, count / HZ / bucket))
    busy = [index * bucket for index, count in buckets.items() if count / HZ / bucket >= 0.1]
    span = f"{min(busy):.0f}-{max(busy) + bucket:.0f} s" if busy else "-"
    print(f"{activity:32s} {sum(times.values()) / HZ:7.0f} CPU s   busy {span}")
with open(out, "w") as handle:
    handle.write("second,activity,cores\n")
    for second, activity, cores in sorted(rows):
        handle.write(f"{second:.0f},{activity},{cores:.3f}\n")
print(out)
