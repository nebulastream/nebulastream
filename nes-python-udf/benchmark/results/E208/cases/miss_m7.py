# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
from collections import defaultdict
def f(s):
    d = defaultdict(int)
    for ch in s:
        d[ch] += 1
    return ",".join(k + str(v) for k, v in sorted(d.items())) + "|" + str(d["zz"]) + "|" + str(len(d))
