# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
from typing import Dict
class C(Dict[str, int]):
    def __missing__(self, k: str) -> int:
        return 0
def f(s):
    c = C()
    for ch in s:
        c[ch] += 1
    return ",".join(k + str(v) for k, v in sorted(c.items())) + "|" + str(c["missing"]) + "|" + str(len(c))
