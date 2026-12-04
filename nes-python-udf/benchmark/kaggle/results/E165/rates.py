# E165: frames/s and CPU seconds per frame from the samples of sample_udf_run.py, as in E164: 11,102 frames / time from the first result row
# (after the header of the file) to the last. Usage: rates.py NAME...
import csv, sys
for name in sys.argv[1:]:
    rows = list(csv.DictReader(open(f"/data-ssd/lukas/kaggle-nfl/m5/results/samples_{name}.csv")))
    size = [int(r["result_bytes"]) for r in rows]
    header = min(s for s in size if s > 0)
    first = next(i for i, s in enumerate(size) if s > header)
    last = size.index(max(size))
    cpu = [float(r["worker_cpu_s"]) + float(r["children_cpu_s"]) for r in rows]
    seconds = float(rows[last]["seconds"]) - float(rows[first]["seconds"])
    print(f"{name:24} {11102 / seconds:5.1f} frames/s  {(cpu[last] - cpu[first]) / seconds:5.1f} CPUs  {(cpu[last] - cpu[first]) / 11102:.3f} CPU s/frame")
