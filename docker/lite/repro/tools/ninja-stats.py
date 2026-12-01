# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Summarize ninja log edges by rule kind: python ninja_stats.py <targets.txt from `ninja -t targets all`> <log>...

For each log (latest entry per output) prints compile / link / archive / other counts and summed seconds. For the first
log, also compile time per component and the slowest translation units.
"""

import collections
import sys

rule_of = {}
for line in open(sys.argv[1]):
    out, _, rule = line.rstrip("\n").rpartition(": ")
    rule_of[out] = rule


def kind(out):
    rule = rule_of.get(out, "")
    if "COMPILER" in rule:
        return "compile"
    if "EXECUTABLE_LINKER" in rule:
        return "link-exe"
    if "SHARED_LIBRARY_LINKER" in rule or "MODULE_LIBRARY_LINKER" in rule:
        return "link-so"
    if "STATIC_LIBRARY_LINKER" in rule:
        return "archive"
    return "other"


for index, path in enumerate(sys.argv[2:]):
    edges = {}
    for line in open(path):
        if line.startswith("#"):
            continue
        start, end, _, out, _ = line.rstrip("\n").split("\t")
        edges[out] = (int(end) - int(start)) / 1000
    by_kind = collections.defaultdict(list)
    for out, seconds in edges.items():
        by_kind[kind(out)].append((seconds, out))
    print(f"== {path}")
    for name in ("compile", "link-exe", "link-so", "archive", "other"):
        values = sorted(by_kind.get(name, []), reverse=True)
        if values:
            total = sum(s for s, _ in values)
            print(f"  {name:9} n={len(values):5} sum={total:8.1f}s mean={total / len(values):6.2f}s max={values[0][0]:6.1f}s {values[0][1][:80]}")
    if index == 0:
        compiles = sorted(by_kind["compile"], reverse=True)
        total = sum(s for s, _ in compiles)
        per_component = collections.Counter()
        for seconds, out in compiles:
            per_component[out.split("/")[0]] += seconds
        print("  compile time by component:")
        for name, seconds in per_component.most_common(10):
            print(f"    {name:30} {seconds:7.0f}s {100 * seconds / total:4.1f}%")
        print("  slowest translation units:")
        for seconds, out in compiles[:6]:
            print(f"    {seconds:6.1f}s {out[:110]}")
        for threshold in (10, 20, 40):
            heavy = [s for s, _ in compiles if s >= threshold]
            print(f"  TUs >= {threshold}s: {len(heavy)} ({100 * sum(heavy) / total:.0f}% of compile time)")
