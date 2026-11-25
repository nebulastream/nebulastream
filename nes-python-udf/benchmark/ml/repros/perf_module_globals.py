# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2]]
# Per-call cost of read-only module globals (for bench timing): a UDF that reads one label of a module-level dict with
# 0 (no dict), 1000 entries or 10000 entries.
SMALL = {0: "a"}
LABELS = {i: "label number " + str(i) for i in range(1000)}
MANY = {i: "label number " + str(i) for i in range(10000)}


def f(op):
    if op == 0:
        return SMALL[0]
    if op == 1:
        return LABELS[7]
    return MANY[7]
