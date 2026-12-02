# The setup work of the TensorRT backend over a run (trt-events-*.csv of NES_INFERENCE_TRACE_DIR), per time window: events and
# milliseconds of each kind over all models, the launch thread's CPU use (launch_cpu.csv, if given), and the mapper's frames per second.
# Usage: python3 trt_events.py TRACE_DIR [WINDOW_SECONDS] [LAUNCH_CPU_CSV]
import collections, csv, glob, os, sys, time
trace, window = sys.argv[1], float(sys.argv[2]) if len(sys.argv) > 2 else 60.0
events, infer = [], []
for path in glob.glob(os.path.join(trace, "trt-events-*.csv")):
    model = os.path.basename(path).split("-")[2].split(".")[0]
    events += [(float(r["time"]), model, r["kind"], float(r["ms"]), r["shape"]) for r in csv.DictReader(open(path))]
for path in (glob.glob(os.path.join(trace, "mapper-*.csv")) + glob.glob(os.path.join(trace, "head.onnx-*.csv")))[:1]:
    infer = [(float(r["end"]), int(r["rows"])) for r in csv.DictReader(open(path)) if r["kind"] == "infer"]
start = min([e[0] for e in events] + [t for t, _ in infer])
kinds = ["context", "first-run", "capture", "recapture", "grow-device", "grow-host"]
bins = collections.defaultdict(lambda: collections.defaultdict(lambda: [0, 0.0]))
for t, model, kind, ms, _ in events:
    cell = bins[int((t - start) // window)][kind]; cell[0] += 1; cell[1] += ms
rows = collections.Counter()
for t, n in infer:
    rows[int((t - start) // window)] += n
cpu = collections.defaultdict(list)
if len(sys.argv) > 3:
    offset = time.time() - time.clock_gettime(time.CLOCK_MONOTONIC)  # the trace uses the steady clock, the sampler the wall clock
    for r in csv.DictReader(open(sys.argv[3])):
        cpu[int((float(r["time"]) - offset - start) // window)].append(float(r["launch_cpu"]))
print("window   fps  cpu%  setup% " + " ".join(f"{k:>16}" for k in kinds) + "   (events / ms)")
for b in range(max(list(bins) + list(rows)) + 1):
    total = sum(v[1] for v in bins[b].values())
    c = sum(cpu[b]) / len(cpu[b]) * 100 if cpu[b] else float("nan")
    print(f"{int(b * window):5d}  {rows[b] / window:5.1f} {c:5.0f} {total / window / 10:6.1f}  " + " ".join(f"{bins[b][k][0]:6d} /{bins[b][k][1]:8.0f}" for k in kinds))
print("\nper model: kind, events, total ms, mean ms, distinct shapes")
per = collections.defaultdict(list)
for _, model, kind, ms, shape in events:
    per[(model, kind)].append((ms, shape))
for (model, kind), values in sorted(per.items()):
    print(f"{model:8} {kind:12} {len(values):5d} {sum(v for v, _ in values):9.0f} {sum(v for v, _ in values) / len(values):7.2f} {len({s for _, s in values}):4d}")
