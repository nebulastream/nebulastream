# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Compares two experiments record by record: result states and checksums, time per row or throughput, and compile time.

    python3 compare_experiments.py OLD NEW [--threshold 0.05]

OLD and NEW are result files (names in ../results, without .jsonl, or paths); comma-separated names are read as one file, later
records override earlier ones. Prints each record that is worse or better than the threshold, the changed states, and the
geometric mean of the ratios (above 1: NEW is slower). Several records of the same thing (repetitions) count with their median.
"""

import argparse
import json
import math
import os
import re
import statistics

RESULTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../results")


def key(record):
    if "statement" in record:
        return f"{record['layout']['name']}: {record['statement'][:90]}"
    if "layout" in record:
        pool = next((value for value in record["environment"] if value.startswith("UDF_BENCH_POOL_NODE")), "")
        note = record["note"].split(",")[0] + " " + pool if record.get("unused_fields") == 0 and record["udf"] == "lcg" else record["note"]
        return f"{record['layout']['name']} {record['udf']}, {note}"
    if "shape" in record:
        return f"{record['case']} {record['shape']} {record['execution']} {record['level']}"
    if "stage" in record:
        return f"{record['case']} {record['stage']}"
    if "case" in record:
        parts = record["case"].split("/")
        return "/".join(parts[-2:]) if "cases" in parts or "ml" in parts or "repros" in parts else parts[-1]
    if "kernel" in record:
        return f"{record['kernel']} {record['numerics']}"
    return record.get("udf") or record.get("source")


def values(record):
    """(state, time per row, compile time) of a record; None for what it does not have."""
    run = record.get("codon") if isinstance(record.get("codon"), dict) else record.get("runner") or record
    state = record.get("status") or ("ok" if record.get("return_code", 0) == 0 and "error" not in run else "failed")
    if state != "ok" or record.get("status"):
        time = None
    elif record.get("trimmed_mrows_per_s"):
        time = 1e3 / record["trimmed_mrows_per_s"]
    elif record.get("mrows_per_s"):
        time = 1e3 / record["mrows_per_s"]
    elif record.get("seconds_per_row"):
        time = record["seconds_per_row"] * 1e9
    else:
        time = run.get("ns_per_row") or (run.get("median_ns_per_row") if "stage" in record else run.get("best_ns_per_row"))
    return state, time, run.get("compile_ms"), run.get("checksum")


def read(names):
    result = {}
    for name in names.split(","):
        path = name if os.path.exists(name) else os.path.join(RESULTS, name + ".jsonl")
        part = {}
        for line in open(path, encoding="utf-8"):
            record = json.loads(line)
            if "layout" in record or "statement" not in record and (key(record) is not None and "command" in record or "case" in record):
                part.setdefault(key(record), []).append(values(record))
        result.update(part)
    return result


def median(entries, index):
    numbers = [entry[index] for entry in entries if entry[index]]
    return statistics.median(numbers) if numbers else None


def report(title, old, new, index, common, threshold, unit):
    pairs = [(name, median(old[name], index), median(new[name], index)) for name in common]
    pairs = [(name, a, b) for name, a, b in pairs if a and b and a > 0 and b > 0]
    if not pairs:
        return
    ratios = [b / a for _, a, b in pairs]
    print(f"{title}: {len(pairs)} pairs, new/old geometric mean {math.exp(statistics.fmean(map(math.log, ratios))):.3f}, "
          f"median {statistics.median(ratios):.3f}, min {min(ratios):.3f}, max {max(ratios):.3f}")
    for name, a, b in sorted(pairs, key=lambda pair: -pair[2] / pair[1]):
        if abs(b / a - 1) > threshold:
            print(f"  {b / a:6.3f}  {a:14.1f} -> {b:14.1f} {unit}  {name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("old")
    parser.add_argument("new")
    parser.add_argument("--threshold", type=float, default=0.05)
    parser.add_argument("--compile-threshold", type=float, default=0.25)
    arguments = parser.parse_args()
    old, new = read(arguments.old), read(arguments.new)
    common = sorted(old.keys() & new.keys())
    print(f"{arguments.old} -> {arguments.new}: {len(common)} in both, {len(old.keys() - new.keys())} only old, {len(new.keys() - old.keys())} only new")
    for names, label in ((old.keys() - new.keys(), "only old"), (new.keys() - old.keys(), "only new")):
        for name in sorted(names):
            print(f"  {label}: {name}")
    for name in common:
        states = [sorted({entry[0] for entry in side[name]}) for side in (old, new)]
        if states[0] != states[1]:
            print(f"  STATE {states[0]} -> {states[1]}  {name}")
        checksums = [{entry[3] for entry in side[name] if entry[3] is not None} for side in (old, new)]
        if checksums[0] and checksums[1] and not checksums[0] & checksums[1]:
            print(f"  CHECKSUM differs  {name}")
    report("time per row", old, new, 1, common, arguments.threshold, "ns")
    report("compile", old, new, 2, common, arguments.compile_threshold, "ms")


if __name__ == "__main__":
    main()
