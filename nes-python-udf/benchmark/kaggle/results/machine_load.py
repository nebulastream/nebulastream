"""Writes every 5 s how many CPUs are busy on 0-63 and on 64-127 (the query runs on 64-127 only), the CPUs that processes outside the benchmark use, the three processes outside the benchmark that use the most CPU, and
the processes on the GPUs. With it, a run that another session disturbed can be found and repeated. Usage: machine_load.py OUT.csv"""
import os, subprocess, sys, time
TICK = os.sysconf("SC_CLK_TCK"); OWN = "python-udfs-perf-eval-c8fd23", "serve_video", "serve-video", "machine_load", "sample_udf", "nes-python-udf", "kaggle-"


def cpus():
    out = []
    for line in open("/proc/stat"):
        if line.startswith("cpu") and line[3].isdigit():
            v = [int(x) for x in line.split()[1:9]]; out.append(sum(v) - v[3] - v[4])
    return out


def processes():
    out = {}
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); command = open(f"/proc/{pid}/cmdline").read().replace("\0", " ").replace(",", " ")
            out[pid] = (int(f[11]) + int(f[12]), command)
        except (OSError, IndexError): pass
    return out


with open(sys.argv[1], "a", buffering=1) as out:
    a, p, t = cpus(), processes(), time.time()
    while True:
        time.sleep(5); b, q, u = cpus(), processes(), time.time(); d = [(y - x) / TICK / (u - t) for x, y in zip(a, b)]
        top = sorted(((n - p.get(i, (n,))[0]) / TICK / (u - t), c) for i, (n, c) in q.items() if c and not any(o in c for o in OWN))
        # Empty when nvidia-smi fails (e.g. "Driver/library version mismatch" after a driver update without reboot), not its word count.
        smi = subprocess.run(["nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader"], capture_output=True, text=True)
        gpus = str(len(set(smi.stdout.split()))) if smi.returncode == 0 else ""
        out.write(f"{time.strftime('%H:%M:%S')},{sum(d[:64]):.1f},{sum(d[64:]):.1f},{sum(x for x, _ in top):.1f},{' | '.join(f'{x:.1f} {c.split()[0][-70:]}' for x, c in reversed(top[-3:]) if x > .3)},{gpus}\n"); a, p, t = b, q, u
