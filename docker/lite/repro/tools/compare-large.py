# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Per-query runtime of two systest logs side by side: python compare_large.py <lite log> <mlir log>"""

import math
import re
import sys


def times(path):
    text = open(path, errors="replace").read().replace("\r", "\n")
    out = {}
    for name, ms in re.findall(r"\] (\S+:\d+)[ .\[][^\n]*?PASSED in ([\d.]+) ms", text):
        out[name] = float(ms)
    return out


lite, mlir = times(sys.argv[1]), times(sys.argv[2])
ratios = []
print(f"{'query':<46} {'asmjit s':>9} {'mlir s':>9} {'asmjit/mlir':>11}")
for name in sorted(lite, key=lambda n: -mlir.get(n, 0)):
    a, m = lite[name], mlir.get(name)
    if m is None:
        print(f"{name:<46} {a / 1000:9.2f} {'-':>9}")
        continue
    ratio = a / m if m else float("nan")
    if a >= 1000 and m >= 1000:
        ratios.append(ratio)
    print(f"{name:<46} {a / 1000:9.2f} {m / 1000:9.2f} {ratio:10.2f}x")
print(f"total {sum(lite.values()) / 1000:.0f} s vs {sum(v for k, v in mlir.items() if k in lite) / 1000:.0f} s; "
      f"geomean ratio over queries >= 1 s: {math.exp(sum(map(math.log, ratios)) / len(ratios)):.2f}x (n={len(ratios)})")
