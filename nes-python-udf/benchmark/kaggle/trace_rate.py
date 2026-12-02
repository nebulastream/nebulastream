# Frames per second that each inference model of a run finished, per time window (from the NES_INFERENCE_TRACE_DIR records).
# Usage: python3 trace_rate.py TRACE_DIR [WINDOW_SECONDS]
import csv, glob, os, sys
window = float(sys.argv[2]) if len(sys.argv) > 2 else 25.0
ends = {}
for path in sorted(glob.glob(os.path.join(sys.argv[1], "*.csv"))):
    rows = [r for r in csv.DictReader(open(path)) if r["kind"] == "infer"]
    ends[os.path.basename(path).split("-")[0] + "-" + path[-8:-4]] = [(float(r["end"]), int(r["rows"])) for r in rows]
start = min(e for v in ends.values() for e, _ in v)
stop = max(e for v in ends.values() for e, _ in v)
print("window (s) " + " ".join(f"{k[:14]:>15}" for k in ends))
t = start
while t < stop:
    print(f"{t - start:5.0f}-{t - start + window:<5.0f}" + " ".join(f"{sum(n for e, n in v if t <= e < t + window) / window:15.1f}" for v in ends.values()))
    t += window
