"""Waits until CPUs FIRST-LAST (arguments, default 8 15) are less than 10 % busy on average for 60 s in a row (from
/proc/stat), then returns."""
import sys
import time

FIRST, LAST = (int(sys.argv[1]), int(sys.argv[2])) if len(sys.argv) > 2 else (8, 15)
CPUS = {f"cpu{i}" for i in range(FIRST, LAST + 1)}


def sample():
    busy = total = 0
    for line in open("/proc/stat"):
        fields = line.split()
        if fields[0] in CPUS:
            values = list(map(int, fields[1:]))
            idle = values[3] + values[4]
            busy += sum(values) - idle
            total += sum(values)
    return busy, total


quiet_since = None
previous = sample()
while True:
    time.sleep(5)
    current = sample()
    share = (current[0] - previous[0]) / max(1, current[1] - previous[1])
    previous = current
    now = time.time()
    if share < 0.10:
        quiet_since = quiet_since or now
        if now - quiet_since >= 60:
            print(f"quiet at {time.strftime('%H:%M:%S')}", flush=True)
            break
    else:
        quiet_since = None
