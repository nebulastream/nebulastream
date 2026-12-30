# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
from typing import Dict, List
class Q(Dict[int, str]):
    def __init__(self, safe: int):
        super().__init__()
        self.safe = safe
def f(s):
    q = Q(3)
    q[1] = "x"
    q[2] = "y"
    d = {"a": "b"}
    return str(len(d)) + str(len(q)) + q[1] + str(q.safe) + str(1 in q)
