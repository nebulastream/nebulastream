# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
from typing import Dict, List
class Q(Dict[int, str]):
    def __init__(self, safe: int):
        self.safe = safe
def f(s):
    q = Q(3)
    return str(isinstance(q, dict))
