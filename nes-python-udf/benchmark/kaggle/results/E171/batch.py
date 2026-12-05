# E171: the batch runs (24 videos, 11,102 frames, as fast as possible). Startup is the time to the first result row: it contains the Codon compilation of the UDFs
# that are not in the cache. After it, the rate in frames/s comes from the bytes of the result (proportional to the frames) and CPUs from the CPU time of the
# worker and the UDF processes. Usage: batch.py RUN ...   (RUN as E171_b_original_r1)
import csv, re, sys
M5, M4, FRAMES = "/data-ssd/lukas/kaggle-nfl/m5/results", "/data-ssd/lukas/kaggle-nfl/m4", 11102
for run in sys.argv[1:]:
    rows = [{k: float(v) for k, v in r.items()} for r in csv.DictReader(open(f"{M5}/samples_{run}.csv"))]
    first = next(r for r in rows if r["result_bytes"] > 0); end = rows[-1]
    late = min((r for r in rows if r["result_bytes"] >= 0.1 * end["result_bytes"]), key=lambda r: r["seconds"])  # from 10 % of the result on
    cpu = lambda r: r["worker_cpu_s"] + r["children_cpu_s"]
    rate = FRAMES * (end["result_bytes"] - late["result_bytes"]) / end["result_bytes"] / (end["seconds"] - late["seconds"])
    cpus = (cpu(end) - cpu(late)) / (end["seconds"] - late["seconds"])
    log = open(f"{M4}/m5_{run}/stitched_all/systest.log").read()
    codon = sum(float(m) for m in re.findall(r"with Codon in ([0-9.]+) ms", log)) / 1000
    score = next((l.split()[2] for l in open(f"{M5}/runs.txt") if l.startswith(run + " ")), "?")
    print(f"{run:22} startup {first['seconds']:6.1f} s (Codon {codon:5.1f} s) | after 10 %: {rate:5.1f} frames/s, {cpus:5.1f} CPUs, "
          f"{cpus / rate * 1000:5.1f} CPU ms per frame | wall {end['seconds']:6.1f} s | score {score}")
