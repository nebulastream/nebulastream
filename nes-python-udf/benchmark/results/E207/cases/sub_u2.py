# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
class Q(dict):
    def __init__(self, safe):
        self.safe = safe
    def __missing__(self, b):
        res = chr(b)
        self[b] = res
        return res
def f(s):
    q = Q(3)
    return str(isinstance(q, dict))
