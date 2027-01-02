# Writes perf/rows.tsv, the 20000 JSON rows of the throughput A/B (seed 1). Run from the E217 directory.
import json
import random

random.seed(1)
with open("perf/rows.tsv", "w") as f:
    for i in range(20000):
        o = {"id": i, "user": "u%d" % random.randint(0, 999), "count": random.randint(0, 100), "ts": 1700000000 + i,
             "tags": ["a", "b", "c"][:random.randint(0, 3)], "geo": {"lat": random.random(), "lon": random.random()},
             "agent": "Mozilla/5.0", "ok": bool(i % 2), "score": random.random(), "note": None}
        f.write(json.dumps(o) + "\n")
