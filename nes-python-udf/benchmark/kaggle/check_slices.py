# /// script
# requires-python = "==3.12.*"
# dependencies = ["numpy==2.2.6", "scipy==1.15.3"]
# ///
"""E168: kaggle_slices.py against kaggle_m4.assign_window on recorded inputs (CPython). One slice that holds the whole window must give the same rows; with
short slices it prints the share of equal rows and the times. Usage: uv run check_slices.py [FIRST LAST]"""
import csv, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "udfs"))
import kaggle_m4 as km
import kaggle_slices as ks
if os.environ.get("M5_UDF_NUMPY") == "1": import kaggle_numpy  # noqa: F401  (the functions written for NumPy, as CPython runs them in the query)
import numpy as np

first, last = (int(x) for x in sys.argv[1:3]) if len(sys.argv) > 2 else (200, 349)
csv.field_size_limit(1 << 30)
frames = {}
with open("/data-ssd/lukas/kaggle-nfl/m4/inputs/57594_000923_Sideline_x4.csv") as source:
    reader = csv.reader(source); next(reader)
    for row in reader:
        if first <= int(row[0]) <= last: frames[int(row[0])] = [bytes.fromhex(x) for x in row[1:6]]


def window(begin, end):
    """As collect_window, with the recorded detector twice (an ensemble of two)."""
    order = [f for f in range(begin, end) if f in frames]; parts = [b"Sideline", np.array(order, dtype=np.int64).tobytes()]
    for f in order: parts += [km.pack_add(km.pack_one(x), x) for x in frames[f][:4]] + [frames[f][4]]
    return ks._pack(parts)


class Rows: pass
class State: pass
def combine(slices, begin, end):
    state = State(); state.rows = Rows(); state.rows.s_ts = [s for s, _ in slices]; state.rows.part = [p for _, p in slices]
    return ks.combine_slices(ks.collect_slices(state), begin + ks.AXIS, end + ks.AXIS)


clock = time.perf_counter; end = last + 1
t = clock(); reference = km.assign_window(window(first, end)); print(f"assign_window: {clock() - t:.1f} s, {reference.count(chr(10)) + 1} rows")
t = clock(); part = ks.register_slice(window(first, end), first + ks.AXIS); u = clock(); same = combine([(first, part)], first, end)
print(f"one slice: register {u - t:.1f} s, combine {clock() - u:.2f} s, {len(part) / 1e6:.1f} MB, equal: {same == reference}")
kept = {r for r in reference.split("\n") if int(r.split(",")[0]) >= first + 30}
for size, warm in ((30, 30), (30, 10), (15, 10)):
    slices, times = [], []
    for s in range(first + 30, end, size):
        t = clock(); slices.append((s, ks.register_slice(window(s - warm, min(s + size, end)), s + ks.AXIS))); times.append(clock() - t)
    t = clock(); rows = set(combine(slices, first + 30, end).split("\n"))
    print(f"slices {size}:{warm}: {len(rows)} rows, {len(rows & kept)} of {len(kept)} equal, register {np.mean(times):.1f} s per slice, combine {clock() - t:.2f} s")
