# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
from typing import Dict
class C(Dict[str, str]):
    def __missing__(self, k: str) -> str:
        return "M" + k
def f(s):
    c = C()
    c["a"] = "A"
    return str(c.get(s, "dflt")) + "|" + str(s in c) + "|" + c[s] + "|" + str(len(c))
