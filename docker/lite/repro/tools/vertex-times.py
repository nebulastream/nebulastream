# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Per-step timing of one docker build: python vertex-times.py <rawjson log> <start epoch s> <end epoch s>

Record the log with `docker build --progress=rawjson ... 2> log` and the start and end with `date +%s.%N`.
Shows when each BuildKit step ran relative to the start, and which steps were cached.
"""

import json, sys, datetime
t0, t1 = float(sys.argv[2]), float(sys.argv[3])
seen = {}
for line in open(sys.argv[1]):
    line = line.strip()
    if not line.startswith("{"): continue
    for v in json.loads(line).get("vertexes", []) or []:
        d = seen.setdefault(v["digest"], {"name": v.get("name", "")[:70], "cached": False})
        d["cached"] |= bool(v.get("cached"))
        for k in ("started", "completed"):
            if v.get(k): d[k] = datetime.datetime.fromisoformat(v[k].replace("Z", "+00:00")).timestamp()
print(f"wall {t1 - t0:.2f} s")
for d in sorted(seen.values(), key=lambda d: d.get("started", 0)):
    if "started" in d:
        print(f"  +{d['started'] - t0:5.2f} .. +{d.get('completed', d['started']) - t0:5.2f} {'CACHED ' if d['cached'] else ''}{d['name']}")
