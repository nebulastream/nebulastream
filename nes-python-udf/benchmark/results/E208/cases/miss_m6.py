# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
from typing import Dict
class Q(Dict[int, str]):
    def __missing__(self, b: int) -> str:
        res = '%{:02X}'.format(b)
        self[b] = res
        return res
def f(s):
    g = Q().__getitem__
    return "".join(map(g, s.encode()))
