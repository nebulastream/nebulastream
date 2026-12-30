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
    q[1] = "x"
    q[2] = "y"
    d = {"a": "b"}
    return str(len(d)) + str(len(q)) + q[1] + str(q.safe) + str(1 in q)
