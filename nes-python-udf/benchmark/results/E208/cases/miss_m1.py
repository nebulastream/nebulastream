# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
from typing import Dict
class Q(Dict[int, str]):
    def __init__(self, safe: str):
        self.safe = safe
    def __missing__(self, b: int) -> str:
        res = chr(b) if chr(b) in self.safe else '%{:02X}'.format(b)
        self[b] = res
        return res
def f(s):
    q = Q("abc")
    out = "".join([q[ord(c)] for c in s])
    return out + "|" + str(len(q)) + "|" + str(ord("a") in q)
