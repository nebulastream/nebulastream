# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"]]
# codon-fuzz-rows: 0
from typing import Dict
class C(Dict[str, str]):
    def __missing__(self, k: str) -> str:
        return "M" + k
    def probe(self):
        return hasattr(self, "__missing__")
def f(s):
    c = C()
    return str(hasattr(c, "__missing__")) + str(c.probe()) + str(hasattr({"a": "b"}, "__missing__")) + str(C.__getitem__(c, s))
