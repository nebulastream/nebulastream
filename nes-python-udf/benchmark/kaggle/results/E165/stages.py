# E165: mean time per kind of stage over the frames' chains of a run. Usage: stages.py REPORT_DIR...
import collections, json, sys


def kind(stage):
    for prefix, name in (("source", "video source"), ("model run", "model run"), ("model", "wait around models"),
                         ("UDF process run", "UDF run"), ("UDF process", "wait around UDF processes"), ("UDF calls", "UDF run"),
                         ("UDF interpreter", "wait for the interpreter"), ("exec", "worker: run"), ("dispatch", "worker: run"),
                         ("queue", "worker: queue"), ("enqueue", "worker: queue")):
        if stage.startswith(prefix):
            return name
    return "other"


for directory in sys.argv[1:]:
    data = json.load(open(directory + "/analysis.json"))
    data = data.get("data", data)
    stages = data["stages"]
    chains = [chain for chain in data["chains"] if not chain[3]]
    total = sorted(sum(segment[2] for segment in chain[5]) / 1000 for chain in chains)
    at = lambda q: total[min(len(total) - 1, int(q * len(total)))]
    print(f"{directory}: {len(chains)} chains, p50 {at(.5):.0f}, p90 {at(.9):.0f}, p99 {at(.99):.0f}, max {total[-1]:.0f} ms")
    kinds, single = collections.Counter(), collections.Counter()
    for chain in chains:
        for stage, _, microseconds in chain[5]:
            kinds[kind(stages[stage])] += microseconds / 1000 / len(chains)
            single[stages[stage]] += microseconds / 1000 / len(chains)
    print("  mean ms:", ", ".join(f"{name} {value:.1f}" for name, value in kinds.most_common()))
    for name, value in single.most_common(10):
        print(f"  {value:9.1f}  {name}")
